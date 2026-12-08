using System.Globalization;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

// THE INVARIANT, checked in every backup and restore scenario (here and in WholeServerRestoreTests.cs):
//   1. No committed change of a captured table goes missing without a recorded gap (logminer.dbo.gaps / IGapLog). Engine-level tests check it with
//      the journal of every change and the replica built from the events (CaptureHarness: JournalDiff, DiffAsync); end-to-end tests with the real
//      service, NATS, a consumer that follows docs/nats.md ("Writing a consumer") and logminer-verify.
//   2. No position or message id is ever published for two different changes of one stream (server, database, incarnation).
// A scenario that loses or hides an event is a finding: its test stays and fails until it is fixed, never relaxed.

/// <summary>What the engine-level scenarios share.</summary>
internal static class Backups
{
    public const string Ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL); CREATE TABLE dbo.noise (id int IDENTITY PRIMARY KEY, pad char(4000) NOT NULL);";

    /// <summary>A durable checkpoint and sp_repldone behind it, nothing else (no log backup).</summary>
    public static Task ReleaseAsync(CaptureHarness h) =>
        CheckpointCoordinator.FlushAsync([h.Capture], h.Store, h.Releaser, TimeSpan.Zero, (_, ex) => throw ex, CancellationToken.None);

    public static Task InsertAsync(CaptureHarness h, int id) => h.DmlAsync("c", id, $"INSERT dbo.t (id, v) VALUES ({id}, {id});");
    public static Task UpdateAsync(CaptureHarness h, int id) => h.DmlAsync("u", id, $"UPDATE dbo.t SET v = v + 1000 WHERE id = {id};");
    public static Task DeleteAsync(CaptureHarness h, int id) => h.DmlAsync("d", id, $"DELETE dbo.t WHERE id = {id};");

    /// <summary>About 6 MB of log on a table that is not captured.</summary>
    public static Task NoiseAsync(CaptureHarness h) =>
        h.SqlAsync("INSERT dbo.noise (pad) SELECT TOP (1500) 'x' FROM sys.all_objects a CROSS JOIN sys.all_objects b; TRUNCATE TABLE dbo.noise; CHECKPOINT;");

    /// <summary>Deletes backup files of the default backup directory whose names start with <paramref name="prefix"/>.</summary>
    public static async Task DeleteBackupFilesAsync(string prefix)
    {
        foreach (var ext in new[] { "bak", "trn", "bkm" })
        {
            try { await TestServer.ExecAsync($"DECLARE @p nvarchar(500) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultBackupPath')) + N'/{prefix}*.{ext}'; EXEC master.sys.xp_delete_files @p;"); }
            catch (SqlException) { }
        }
    }
}

/// <summary>
/// Scenario 3. Backups that truncate the log - Veeam's "truncate logs" (a log backup to NUL, or SIMPLE, CHECKPOINT, FULL), its periodic log backups,
/// native ones, full backups copy-only or not, BULK_LOGGED - while the miner runs, lags and is down. SQL Server must keep every replicated record the
/// miner has not released (log_reuse_wait REPLICATION), whatever the backup, and nothing may be missing or reported missing.
/// </summary>
public sealed class LogTruncationTests(ITestOutputHelper output)
{
    public static TheoryData<string> Kinds => new() { "log to NUL", "log to a file", "copy-only full", "full", "simple, checkpoint, full", "bulk-logged" };

    private static async Task BackupAsync(CaptureHarness h, string kind, string file)
    {
        switch (kind)
        {
            case "log to NUL": await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = 'NUL';"); break;
            case "log to a file": await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = N'{file}.trn' WITH INIT;"); break;
            case "copy-only full": await TestServer.ExecAsync($"BACKUP DATABASE [{h.Db}] TO DISK = N'{file}.bak' WITH INIT, COPY_ONLY;"); break;
            case "full": await TestServer.ExecAsync($"BACKUP DATABASE [{h.Db}] TO DISK = N'{file}.bak' WITH INIT;"); break;
            case "simple, checkpoint, full":
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY SIMPLE;");
                await h.SqlAsync("CHECKPOINT;");
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY FULL;");
                break;
            case "bulk-logged":
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY BULK_LOGGED;");
                await h.SqlAsync("INSERT dbo.noise WITH (TABLOCK) (pad) SELECT TOP (800) 'b' FROM sys.all_objects;"); // minimally logged where it can be
                await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = N'{file}.trn' WITH INIT;");
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY FULL;");
                break;
            default: throw new ArgumentOutOfRangeException(nameof(kind));
        }
    }

    [Theory]
    [MemberData(nameof(Kinds))]
    public async Task A_backup_never_takes_log_the_miner_has_not_released(string kind)
    {
        ThrowawayLab.Require();
        await using var h = await CaptureHarness.CreateAsync(Backups.Ddl, ["t"]);
        var file = $"lm_it_trunc_{Guid.NewGuid():N}";
        try
        {
            // running: everything read, saved and released but the bookmark
            for (var i = 1; i <= 3; i++) { await Backups.InsertAsync(h, i); await h.PumpAllAsync(); await Backups.ReleaseAsync(h); }
            var bookmark = h.Capture.Durable!;
            await Backups.NoiseAsync(h);
            await BackupAsync(h, kind, file);
            var running = await ThrowawayLab.LogAsync(h.Db);
            Assert.True(running.Min <= bookmark.LastBeginLsn, $"{kind}: the log begins at {running.Min}, beyond the bookmark {bookmark.LastBeginLsn}");

            // lagging: changes the miner has not read, then the backup
            await Backups.InsertAsync(h, 10);
            await Backups.UpdateAsync(h, 1);
            await Backups.DeleteAsync(h, 2);
            if (kind == "bulk-logged")
            {
                // a bulk insert into the captured table: CDC logs its rows whatever the recovery model
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY BULK_LOGGED;");
                await h.SqlAsync("INSERT dbo.t WITH (TABLOCK) (id, v) SELECT 1000 + n, n FROM (SELECT TOP (40) ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS n FROM sys.all_objects) x ORDER BY n;");
                var rows = await h.TableAsync("t");
                for (var n = 1; n <= 40; n++) h.Journal.Add(new CaptureHarness.Expected("t", "c", (1000 + n).ToString(CultureInfo.InvariantCulture), null, rows[(1000 + n).ToString(CultureInfo.InvariantCulture)]));
                await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY FULL;");
            }
            var unread = await ThrowawayLab.OldestUnreleasedAsync(h.Db);
            for (var i = 0; i < 2; i++) { await Backups.NoiseAsync(h); await BackupAsync(h, kind, file); }
            var lagging = await ThrowawayLab.LogAsync(h.Db);
            Assert.NotNull(unread);
            Assert.True(lagging.Min <= unread, $"{kind}: the log begins at {lagging.Min}, beyond SQL Server's oldest unreleased transaction {unread}");
            await h.PumpAllAsync();
            Assert.Empty(h.JournalDiff());
            Assert.Empty(h.Gaps);
            await Backups.ReleaseAsync(h);

            // down: changes and backups while it is not there; it starts again from its saved position
            await Backups.InsertAsync(h, 11);
            await Backups.UpdateAsync(h, 3);
            var downFrom = await ThrowawayLab.OldestUnreleasedAsync(h.Db);
            for (var i = 0; i < 2; i++) { await Backups.NoiseAsync(h); await BackupAsync(h, kind, file); }
            var down = await ThrowawayLab.LogAsync(h.Db);
            Assert.True(down.Min <= downFrom, $"{kind}, miner down: the log begins at {down.Min}, beyond SQL Server's oldest unreleased transaction {downFrom}");
            await h.RestartAsync();
            await Backups.InsertAsync(h, 12);
            await h.PumpAllAsync();
            Assert.Empty(h.JournalDiff());
            Assert.Empty(h.Gaps);
            Assert.Empty(await h.DiffAsync("t"));
            output.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"{kind}: running: log from {running.Min} (bookmark {bookmark.LastBeginLsn}), wait {running.Wait}; lagging: log from {lagging.Min}, oldest unreleased {unread}, wait {lagging.Wait}, {lagging.ActiveMb:F1} MB active; down: log from {down.Min}, oldest unreleased {downFrom}, wait {down.Wait}"));
        }
        finally { await Backups.DeleteBackupFilesAsync(file); }
    }
}

/// <summary>
/// Scenario 4. The log is full (error 9002) because nothing was released: the miner (or NATS) was down while the writers went on, and the log cannot grow.
/// When the miner is back it reads, publishes and releases on the full log (sp_repldone needs no room in it, experiments/42), and the next log backup
/// (in SIMPLE: the next checkpoint) frees the space. Nothing is lost and nothing is a gap.
/// </summary>
public sealed class LogFullTests(ITestOutputHelper output)
{
    private const string Ddl = Backups.Ddl + " CREATE TABLE dbo.w (id int NOT NULL PRIMARY KEY, pad char(2000) NOT NULL);";

    private static Task FreeAsync(CaptureHarness h, string recovery) =>
        recovery == "SIMPLE" ? h.SqlAsync("CHECKPOINT;") : TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = 'NUL';");

    [Theory]
    [InlineData("FULL")]
    [InlineData("SIMPLE")]
    public async Task A_log_full_because_nothing_was_released_is_freed_by_the_release_and_nothing_is_lost(string recovery)
    {
        ThrowawayLab.Require();
        await using var h = await CaptureHarness.CreateAsync(Ddl, ["t", "w"], maxRows: 400);
        if (recovery == "SIMPLE") await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] SET RECOVERY SIMPLE;");
        for (var i = 1; i <= 3; i++) { await Backups.InsertAsync(h, i); await h.PumpAllAsync(); await Backups.ReleaseAsync(h); }
        await FreeAsync(h, recovery);
        // a small log that cannot grow
        var logFile = (string)(await ThrowawayLab.ScalarAsync("SELECT name FROM sys.database_files WHERE type = 1", h.Db))!;
        await h.SqlAsync($"DBCC SHRINKFILE (N'{logFile}', 2) WITH NO_INFOMSGS;");
        var mb = Convert.ToInt32(await ThrowawayLab.ScalarAsync("SELECT (size * 8 + 1023) / 1024 FROM sys.database_files WHERE type = 1", h.Db), CultureInfo.InvariantCulture);
        await TestServer.ExecAsync($"ALTER DATABASE [{h.Db}] MODIFY FILE (NAME = N'{logFile}', FILEGROWTH = 0);");

        // the miner is down: writers until the log is full, with the log backups (checkpoints) that would free it if anything was released
        var free = recovery == "SIMPLE" ? "CHECKPOINT;" : $"BACKUP LOG [{h.Db}] TO DISK = ''NUL'';";
        var filled = (await ThrowawayLab.RowsAsync($"""
            DECLARE @i int = 1, @err int = 0, @msg nvarchar(400);
            WHILE @err = 0 AND @i < 100000
            BEGIN
                BEGIN TRY
                    INSERT dbo.w VALUES (@i, REPLICATE('w', 2000));
                    IF @i % 25 = 0 EXEC (N'{free}');
                END TRY
                BEGIN CATCH SELECT @err = ERROR_NUMBER(), @msg = ERROR_MESSAGE(); END CATCH
                SET @i += 1;
            END
            SELECT @i - 2, @err, @msg;
            """, h.Db)).Single();
        var rows = Convert.ToInt32(filled[0], CultureInfo.InvariantCulture);
        // what frees a log before the release: a log backup goes through (and frees nothing); a checkpoint cannot even write its own record (5901, 9002)
        var freeBefore = await Record.ExceptionAsync(() => FreeAsync(h, recovery));
        var full = await ThrowawayLab.LogAsync(h.Db);
        Assert.Equal(9002, Convert.ToInt32(filled[1], CultureInfo.InvariantCulture));
        Assert.Equal("REPLICATION", full.Wait);
        var refused = await Record.ExceptionAsync(() => h.SqlAsync("INSERT dbo.t (id, v) VALUES (100, 100);"));
        Assert.Equal(9002, Assert.IsType<SqlException>(refused).Number);

        // the miner is back: it reads and publishes all of it, and releases on the full log
        Exception? releaseError = null;
        while (await h.PumpOnceAsync()) releaseError ??= await Record.ExceptionAsync(() => Backups.ReleaseAsync(h));
        releaseError ??= await Record.ExceptionAsync(() => Backups.ReleaseAsync(h));
        var released = h.Capture.ReleasedThrough;
        var beforeFree = await ThrowawayLab.LogAsync(h.Db);
        await FreeAsync(h, recovery);
        var after = await ThrowawayLab.LogAsync(h.Db);
        output.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{recovery}: a {mb} MB log was full after {rows} rows ({(string)filled[2]!}); wait {full.Wait}, {full.UsedPercent:F0} % used; a {(recovery == "SIMPLE" ? "checkpoint" : "log backup")} then: {(freeBefore is SqlException fe ? $"error {fe.Number}" : "went through")}. The miner released through {released} on the full log ({releaseError?.Message ?? "no error"}); before the {(recovery == "SIMPLE" ? "checkpoint" : "log backup")} {beforeFree.UsedPercent:F0} % used, after it {after.UsedPercent:F0} % ({after.ActiveMb:F2} MB active), wait {after.Wait}"));
        Assert.Null(releaseError);
        Assert.True(after.UsedPercent < 50, $"the log is still {after.UsedPercent:F0} % used after the release and the {(recovery == "SIMPLE" ? "checkpoint" : "log backup")}");

        // writes go on, and everything is there once
        await Backups.InsertAsync(h, 101);
        await h.SqlAsync("INSERT dbo.w VALUES (-1, 'after');");
        await h.PumpAllAsync();
        Assert.Empty(h.Gaps);
        Assert.Empty(await h.DiffAsync("t"));
        Assert.Empty(await h.DiffAsync("w"));
        Assert.Equal(3 + rows + 2, h.Events().Count());
    }
}

/// <summary>
/// Scenario 5. Log backups that fail for a long time (a path that cannot be written): the log grows, the wait reason becomes LOG_BACKUP. The miner
/// goes on releasing and must not let go of its bookmark (the full release is for log held by REPLICATION alone), and nothing is a gap.
/// </summary>
public sealed class FailingLogBackupTests(ITestOutputHelper output)
{
    private sealed class Recorder(List<CaptureGap> gaps) : IGapLog
    {
        public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct) { lock (gaps) gaps.Add(gap); return Task.CompletedTask; }
    }

    [Fact]
    public async Task Log_backups_that_keep_failing_neither_stop_the_releases_nor_take_the_bookmark()
    {
        ThrowawayLab.Require();
        await using var h = await CaptureHarness.CreateAsync(Backups.Ddl, ["t"]);
        var sink = new MemorySink();
        var store = new MemoryCheckpointStore();
        var gaps = new List<CaptureGap>();
        CaptureEngine NewEngine() => new(new CaptureOptions
        {
            ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == h.Db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
            ReleaseInterval = TimeSpan.Zero, MaxHeldLogMb = 1, HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new Recorder(gaps),
            Settings = new CaptureSettings { StartPosition = StartPosition.Auto },
        }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(20)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
        var engine = NewEngine();
        try
        {
            await engine.StartAsync(CancellationToken.None);
            var waits = new List<string>();
            var errors = new HashSet<int>();
            var fullReleases = 0;
            var rows = 0;
            for (var round = 0; round < 6; round++)
            {
                for (var i = 0; i < 3; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({++rows}, {round});", h.Db);
                await Backups.NoiseAsync(h);
                try { await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = N'/nonexistent/lm_it_{h.Db}.trn';"); }
                catch (SqlException ex) { errors.Add(ex.Number); }
                var capture = engine.Captures.Single();
                for (var i = 0; i < 100 && (capture.EventsPublished < rows || capture.Durable?.LastCommitLsn != capture.AcknowledgedCommit || capture.ReleasedThrough.IsZero); i++) await Task.Delay(100);
                await Task.Delay(500); // what was acknowledged is saved and released
                var log = await ThrowawayLab.LogAsync(h.Db);
                waits.Add(string.Create(CultureInfo.InvariantCulture, $"{log.Wait} ({log.ActiveMb:F1} MB active, the log from {log.Min}, the bookmark at {capture.Durable?.LastBeginLsn})"));
                await engine.CheckHoldsAsync(CancellationToken.None);
                await Task.Delay(500);
                if (await ThrowawayLab.OldestUnreleasedAsync(h.Db) is null) fullReleases++; // the bookmark was released, too
            }
            var released = engine.Captures.Single().ReleasedThrough;
            output.WriteLine($"failed log backups: errors {string.Join(", ", errors)}; wait reasons seen: {string.Join("; ", waits)}; full releases: {fullReleases}; released through {released}");
            Assert.NotEmpty(errors); // the premise: the log backups failed
            Assert.False(released.IsZero, "the miner stopped releasing while log backups failed");
            Assert.Equal(0, fullReleases);

            // the backups work again: the log is truncated behind the bookmark, nothing is missing and nothing is reported missing
            await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = 'NUL';");
            await engine.DisposeAsync();
            await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({++rows}, 99);", h.Db);
            await Backups.NoiseAsync(h);
            await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = 'NUL';");
            engine = NewEngine();
            await engine.StartAsync(CancellationToken.None);
            for (var i = 0; i < 100 && sink.Snapshot().Select(m => m.MessageId).Distinct().Count() < rows; i++) await Task.Delay(100);
            Assert.Equal(rows, sink.Snapshot().Select(m => m.MessageId).Distinct().Count());
            Assert.Empty(gaps);
        }
        finally { await engine.DisposeAsync(); }
    }

    /// <summary>The other side of the hold check: log backups work, tables that are not captured are busy, and the bookmark alone holds a large log. It
    /// is still released (MaxHeldLogMb bounds what a bookmark holds).</summary>
    [Fact]
    public async Task A_bookmark_that_alone_holds_a_large_log_is_released()
    {
        ThrowawayLab.Require();
        await using var h = await CaptureHarness.CreateAsync(Backups.Ddl, ["t"]);
        await using var engine = new CaptureEngine(new CaptureOptions
        {
            ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == h.Db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
            ReleaseInterval = TimeSpan.Zero, MaxHeldLogMb = 1, HoldCheckInterval = TimeSpan.FromHours(1), Settings = new CaptureSettings { StartPosition = StartPosition.Auto },
        }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(20)), new EventEncoder(new EncoderOptions { ServerName = "it" }), new MemorySink(), new MemoryCheckpointStore());
        await engine.StartAsync(CancellationToken.None);
        var capture = engine.Captures.Single();
        for (var i = 1; i <= 3; i++) { await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", h.Db); await Task.Delay(300); }
        for (var i = 0; i < 100 && (capture.EventsPublished < 3 || capture.Durable is not { Held: true } || capture.ReleasedThrough.IsZero); i++) await Task.Delay(100);
        for (var i = 0; i < 2; i++) { await Backups.NoiseAsync(h); await TestServer.ExecAsync($"BACKUP LOG [{h.Db}] TO DISK = 'NUL';"); }
        await Task.Delay(500); // the noise is read: the stream is caught up
        var log = await ThrowawayLab.LogAsync(h.Db);
        var bookmark = capture.Durable!.LastBeginLsn;
        await engine.CheckHoldsAsync(CancellationToken.None);
        Lsn? oldest = bookmark;
        for (var i = 0; i < 50 && (oldest = await ThrowawayLab.OldestUnreleasedAsync(h.Db)) is not null; i++) await Task.Delay(100);
        output.WriteLine(string.Create(CultureInfo.InvariantCulture, $"wait {log.Wait}, {log.ActiveMb:F1} MB active, the log from {log.Min}, the bookmark at {bookmark}; afterwards SQL Server's oldest unreleased transaction: {oldest?.ToString() ?? "none"}"));
        Assert.Equal("REPLICATION", log.Wait); // the premise
        Assert.Null(oldest);
    }
}

/// <summary>The guard of these scenario tests: without a lab connection string they refuse, before they touch anything. It clears LOGMINER_IT_CS
/// for a moment, so it runs alone (<see cref="RunsAlone"/>): a test running beside it would meanwhile find no instance.</summary>
[Collection(RunsAlone.Name)]
public sealed class ThrowawayLabTests
{
    [Fact]
    public void No_test_finds_an_instance_by_default()
    {
        Assert.Contains("refusing to run", Assert.Throws<InvalidOperationException>(() => TestServer.ConnectionString(null, "master")).Message, StringComparison.Ordinal);
        Assert.Contains("refusing to run", Assert.Throws<InvalidOperationException>(() => TestServer.ConnectionString(" ", "master")).Message, StringComparison.Ordinal);
        Assert.Contains("Data Source=127.0.0.1,14334", TestServer.ConnectionString("Data Source=127.0.0.1,14334;User ID=sa;Password=x", "lm_it_x"), StringComparison.Ordinal);
    }

    [Fact]
    public void The_scenarios_refuse_to_run_without_a_lab_connection_string()
    {
        var lab = Environment.GetEnvironmentVariable("LOGMINER_IT_CS");
        try
        {
            Environment.SetEnvironmentVariable("LOGMINER_IT_CS", null);
            var refused = Record.Exception(ThrowawayLab.Require);
            Assert.Contains("refusing to run", refused?.Message ?? "", StringComparison.Ordinal);
            Assert.Contains("refusing to run", Record.Exception(() => ThrowawayLab.RequireNats())?.Message ?? "", StringComparison.Ordinal);
            Assert.Contains("refusing to run", Record.Exception(() => LabContainer.Require())?.Message ?? "", StringComparison.Ordinal);
            Assert.Contains("refusing to run", Record.Exception(() => TestServer.ConnectionString())?.Message ?? "", StringComparison.Ordinal);
        }
        finally { Environment.SetEnvironmentVariable("LOGMINER_IT_CS", lab); }
    }
}

/// <summary>Tests that change the process's environment run alone, not beside any other test.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RunsAlone
{
    public const string Name = "changes the environment";
}
