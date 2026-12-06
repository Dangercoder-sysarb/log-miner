using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The statement every sample of the log runs (<see cref="LogHolds.QueryAsync"/>) against the lab, and what a sample makes of the rows it returns (those
/// without SQL Server).
/// </summary>
public sealed class LogHoldsTests(ITestOutputHelper output)
{
    private static async Task<List<LogStats>> QueryAsync()
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        return await LogHolds.QueryAsync(conn, CancellationToken.None);
    }

    /// <summary>
    /// A database snapshot is online and has no log of its own: sys.dm_db_log_stats gives it no sizes. One snapshot anywhere on the instance (a DBA's step
    /// before a deployment) made the statement throw for every database, so there was no sample and no hold check while it existed. It is left out now.
    /// </summary>
    [Fact]
    public async Task A_database_snapshot_does_not_fail_the_statement()
    {
        var db = await TestServer.CreateDatabaseAsync(Scenario.Ddl, "t");
        var snapshot = db + "_snap";
        try
        {
            var data = (string)(await ThrowawayLab.ScalarAsync("SELECT name FROM sys.database_files WHERE type = 0", db))!;
            var path = (string)(await ThrowawayLab.ScalarAsync("SELECT CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath'))"))!;
            await TestServer.ExecAsync($"CREATE DATABASE [{snapshot}] ON (NAME = N'{data}', FILENAME = N'{path}{snapshot}.ss') AS SNAPSHOT OF [{db}];");
            output.WriteLine($"the snapshot in sys.databases: is_cdc_enabled {await ThrowawayLab.ScalarAsync($"SELECT is_cdc_enabled FROM sys.databases WHERE name = N'{snapshot}'")}, " +
                             $"state {await ThrowawayLab.ScalarAsync($"SELECT state_desc FROM sys.databases WHERE name = N'{snapshot}'")}");
            var rows = await QueryAsync();
            Assert.Contains(rows, r => r.Name == db);
            Assert.DoesNotContain(rows, r => r.Name == snapshot);
            var sample = new LogHolds(64, n => n == db || n == snapshot).Sample(rows, DateTimeOffset.UtcNow);
            Assert.Equal(1, sample.Databases);
        }
        finally
        {
            await TestServer.ExecAsync($"IF DB_ID(N'{snapshot}') IS NOT NULL DROP DATABASE [{snapshot}];"); // at once: it is in every other sampler's way
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A database in FULL recovery that never had a backup is in auto-truncate mode: SQL Server truncates its log at checkpoints, and a log backup is not
    /// possible (measured: log_backup_time 1900-01-01, log_reuse_wait NOTHING after writes and a checkpoint). Such a database has no backup age, so a tenant
    /// created after the night's full backup does not look like log backups that stopped. Its first full backup gives it one, and a rename after it (which
    /// sets create_date, measured) does not take it away.
    /// </summary>
    [Fact]
    public async Task A_FULL_database_without_a_backup_has_no_backup_age()
    {
        var db = "lm_it_" + Guid.NewGuid().ToString("N")[..12];
        var renamed = db + "_rn";
        try
        {
            await TestServer.ExecAsync($"CREATE DATABASE [{db}]; ALTER DATABASE [{db}] SET RECOVERY FULL;");
            await TestServer.ExecAsync(Scenario.Ddl, db);
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync("EXEC sys.sp_cdc_enable_db; EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N't', @role_name = NULL;", db));
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync("IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture') EXEC sys.sp_cdc_drop_job @job_type = N'capture';", db));
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync("IF EXISTS (SELECT 1 FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'cleanup') EXEC sys.sp_cdc_drop_job @job_type = N'cleanup';", db));
            var holds = new LogHolds(64, n => n == db || n == renamed);
            var before = holds.Sample(await QueryAsync(), DateTimeOffset.UtcNow);
            output.WriteLine($"without a backup: the oldest log backup {before.OldestBackupDb ?? "-"} ({before.OldestBackupSeconds} s)");
            Assert.Equal(1, before.Databases);
            Assert.Null(before.OldestBackupDb);

            await TestServer.ExecAsync($"BACKUP DATABASE [{db}] TO DISK = 'NUL';");
            var after = holds.Sample(await QueryAsync(), DateTimeOffset.UtcNow);
            output.WriteLine($"after a full backup: the oldest log backup {after.OldestBackupDb ?? "-"} ({after.OldestBackupSeconds} s)");
            Assert.Equal(db, after.OldestBackupDb);
            Assert.InRange(after.OldestBackupSeconds, 0, 60);

            await Task.Delay(1500);
            await TestServer.ExecAsync($"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; ALTER DATABASE [{db}] MODIFY NAME = [{renamed}]; ALTER DATABASE [{renamed}] SET MULTI_USER;");
            var later = holds.Sample(await QueryAsync(), DateTimeOffset.UtcNow);
            output.WriteLine($"renamed after it: the oldest log backup {later.OldestBackupDb ?? "-"} ({later.OldestBackupSeconds} s)");
            Assert.Equal(renamed, later.OldestBackupDb);
            Assert.InRange(later.OldestBackupSeconds, after.OldestBackupSeconds + 1, 60);
        }
        finally
        {
            await TestServer.DropDatabaseAsync(db);
            await TestServer.DropDatabaseAsync(renamed);
        }
    }

    private static readonly DateTimeOffset T0 = new(2026, 12, 6, 12, 0, 0, TimeSpan.Zero);

    private static LogStats Row(string name, int wait, double activeMb) => new(1, name, wait, true, "FULL", activeMb, 1000, 60, null);

    /// <summary>
    /// SQL Server names one wait reason only, and the reason of a held log can change from one sample to the next (measured: REPLICATION, then LOG_BACKUP,
    /// while log backups failed). One or two samples that do not see a database held over the limit do not start its age over; three do.
    /// </summary>
    [Fact]
    public void One_or_two_samples_that_miss_do_not_start_the_age_over()
    {
        var holds = new LogHolds(64, null);
        LogHoldSample At(int minute, params LogStats[] rows) => holds.Sample(rows, T0.AddMinutes(minute));
        At(0, Row("a", 6, 100));
        At(1, Row("a", 6, 100));
        Assert.Equal(TimeSpan.FromMinutes(2), At(2, Row("a", 2, 100)).HeldLongest); // LOG_BACKUP for one sample
        Assert.Equal(TimeSpan.FromMinutes(3), At(3, Row("a", 6, 100)).HeldLongest);
        At(4, Row("a", 6, 10));                                                        // below the limit, twice
        At(5, Row("a", 2, 100));
        Assert.Equal(TimeSpan.FromMinutes(6), At(6, Row("a", 6, 100)).HeldLongest);
        At(7);                                                                          // not there three times: released
        Assert.Equal(1, At(8).HeldOverLimit);                                           // (counted as the age counts it)
        var released = At(9);
        Assert.Equal((TimeSpan.Zero, 0), (released.HeldLongest, released.HeldOverLimit));
        Assert.Equal(TimeSpan.Zero, At(10, Row("a", 6, 100)).HeldLongest);              // starts over
        Assert.Equal("a", At(11, Row("a", 6, 100)).HeldLongestDb);
    }

    /// <summary>
    /// The age is the process's: when both pods are new (a rollout, a crash loop) it starts over at 0, however long SQL Server has held the log. The number of
    /// databases held over the limit is there from a new process's first sample, so a rule can take the hour from Prometheus' history instead.
    /// </summary>
    [Fact]
    public void A_new_process_counts_what_is_held_from_its_first_sample()
    {
        var old = new LogHolds(64, null);
        old.Sample([Row("a", 6, 100), Row("b", 6, 10)], T0);
        Assert.Equal((TimeSpan.FromMinutes(30), 1), Of(old.Sample([Row("a", 6, 100), Row("b", 6, 10)], T0.AddMinutes(30))));
        var fresh = new LogHolds(64, null).Sample([Row("a", 6, 100), Row("b", 6, 10)], T0.AddMinutes(31));
        Assert.Equal((TimeSpan.Zero, 1), Of(fresh));
        static (TimeSpan, int) Of(LogHoldSample s) => (s.HeldLongest, s.HeldOverLimit);
    }
}
