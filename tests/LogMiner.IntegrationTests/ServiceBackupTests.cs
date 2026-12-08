using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using LogMiner.Verify;
using Microsoft.Data.SqlClient;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

// THE INVARIANT, checked in every backup and restore scenario (here, in BackupRestoreTests.cs and in WholeServerRestoreTests.cs):
//   1. No committed change of a captured table goes missing without a recorded gap (logminer.dbo.gaps): a consumer that follows docs/nats.md
//      ("Writing a consumer") ends with exactly the table, or a gap is recorded (and the load it requests makes the consumer's copy the table again).
//   2. No position or message id is ever published for two different changes of one stream (server, database, incarnation).
// A scenario that loses or hides an event is a finding: its test stays and fails until it is fixed, never relaxed.

/// <summary>The real service, its NATS server, and the invariant at the end of a scenario.</summary>
internal static class Scenario
{
    public const string Ddl = WholeServerRestoreTests.Ddl + " CREATE TABLE dbo.noise (id int IDENTITY PRIMARY KEY, pad char(4000) NOT NULL);";

    public static Task InsertAsync(string db, int id, string v = "x") => TestServer.ExecAsync($"INSERT dbo.t (id, v, n) VALUES ({id}, N'{v}', {id});", db);
    public static Task UpdateAsync(string db, int id) => TestServer.ExecAsync($"UPDATE dbo.t SET n = n + 1000, v = N'u' WHERE id = {id};", db);
    public static Task DeleteAsync(string db, int id) => TestServer.ExecAsync($"DELETE dbo.t WHERE id = {id};", db);

    public static bool Has(List<StreamMessage> messages, string db, params int[] ids)
    {
        var got = messages.Select(m => m.Json()).Where(e => e.GetProperty("op").GetString() is "c" or "u" or "r" && e.GetProperty("source").GetProperty("db").GetString() == db && e.GetProperty("source").GetProperty("table").GetString() == "t")
            .Select(e => e.GetProperty("after").GetProperty("id").GetInt32()).ToHashSet();
        return ids.All(got.Contains);
    }

    public sealed record Outcome(List<StreamMessage> Messages, DocsConsumer Consumer, Dictionary<string, List<string>> Diffs, List<string> Reused, Dictionary<string, List<string>> Gaps,
                                 List<(long Id, string Status, string? Error)> Loads)
    {
        /// <summary>Changes of dbo.t (a clustered key) in an order SQL Server does not log (<see cref="StreamChecks.ClusteredOrder"/>).</summary>
        public List<string> Disorder { get; } = StreamChecks.ClusteredOrder(Messages);
        public bool Converged => Diffs.Values.All(d => d.Count == 0) && Reused.Count == 0 && Disorder.Count == 0;
        public string Text => string.Join("\n", Diffs.Select(d => $"{d.Key}: consumer's copy differs in {d.Value.Count} places {string.Join("; ", d.Value.Take(4))}; gaps: {string.Join(" | ", Gaps[d.Key])}"))
            + $"\nids or positions used for two changes: {Reused.Count} {string.Join("\n", Reused.Take(2))}; loads: {string.Join(", ", Loads.Select(l => $"{l.Id} {l.Status} {l.Error}"))}; passed over: {Consumer.PassedOver.Count}"
            + $"\nchanges of the clustered key out of SQL Server's order: {Disorder.Count} {string.Join("\n", Disorder.Take(2))}";
    }

    /// <summary>Until the service has saved positions past everything the databases committed and no load is waiting; then the consumer against the tables.</summary>
    public static async Task<Outcome> OutcomeAsync(ServiceRig rig, params string[] dbs)
    {
        foreach (var db in dbs) await WholeServerRestoreTests.CaughtUpAsync(rig, db);
        var loads = await rig.UntilLoadsDoneAsync(180);
        foreach (var db in dbs) await WholeServerRestoreTests.CaughtUpAsync(rig, db);
        await Task.Delay(1000);
        var messages = await rig.MessagesAsync();
        var consumer = new DocsConsumer();
        consumer.Apply(messages);
        var diffs = new Dictionary<string, List<string>>();
        var gaps = new Dictionary<string, List<string>>();
        foreach (var db in dbs)
        {
            diffs[db] = TableOracle.Diff(consumer.Rows(db, "dbo.t"), await TableOracle.RowsAsync(db, "dbo.t"));
            gaps[db] = await rig.GapsAsync(db);
        }
        return new Outcome(messages, consumer, diffs, StreamChecks.ReusedIdentities(messages), gaps, loads);
    }

    public static VerificationReport Verify(IEnumerable<StreamMessage> messages)
    {
        var v = new StreamVerifier();
        foreach (var m in messages) v.Add(m.Subject, m.Data, m.Id, m.Seq);
        return v.Report();
    }

    public static async Task<string> ForkAsync(string db) =>
        (string)(await ThrowawayLab.ScalarAsync($"SELECT CONVERT(char(32), CONVERT(binary(16), recovery_fork_guid), 2) FROM sys.database_recovery_status WHERE database_id = DB_ID(N'{db}')"))!;

    /// <summary>NATS and the service, and a first row in every database once it is captured.</summary>
    public static async Task StartedAsync(ServiceRig rig, params string[] dbs)
    {
        rig.StartNats();
        rig.StartService();
        var id = 900_000;
        foreach (var db in dbs) await InsertAsync(db, ++id, "start");
        await rig.UntilStoredAsync(m => dbs.Select((db, i) => Has(m, db, 900_001 + i)).All(x => x), "the first rows");
    }
}

/// <summary>
/// Scenario 2. What an application-aware snapshot (VSS) does to SQL Server: it freezes the writes of the databases (all of them, the state database
/// included, for a VM; or one) for a few seconds, or longer than the state store's command timeout (30 s), and records a full backup
/// (<c>BACKUP ... WITH METADATA_ONLY</c>, SQL Server 2022's snapshot backup) or thaws without one. Writers and the real service run all along.
/// </summary>
public sealed class SnapshotFreezeTests(ITestOutputHelper output)
{
    /// <summary>When each insert returned to the writer and how long it took, on this machine's clock (the server's runs seconds apart).</summary>
    private sealed record Written(string Db, int Id, DateTime Returned, double Milliseconds);

    private static async Task WriteAsync(string db, System.Collections.Concurrent.ConcurrentBag<Written> written, CancellationToken stop)
    {
        var id = 0;
        await using var conn = new SqlConnection(TestServer.ConnectionString(db) + ";Pooling=false");
        await conn.OpenAsync(CancellationToken.None);
        while (!stop.IsCancellationRequested)
        {
            id++;
            // no timeout, and not cancelled: the statement waits out the freeze, as an application would retry it
            await using var cmd = new SqlCommand($"INSERT dbo.t (id, v, n) VALUES ({id}, N'w', {id}); UPDATE dbo.t SET n = n + 1 WHERE id = {Math.Max(1, id / 2)};", conn) { CommandTimeout = 0 };
            var sw = Stopwatch.StartNew();
            await cmd.ExecuteNonQueryAsync(CancellationToken.None);
            written.Add(new Written(db, id, DateTime.UtcNow, sw.Elapsed.TotalMilliseconds));
            await Task.Delay(50, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("database", 5, false)]
    [InlineData("database", 40, true)]
    [InlineData("server", 5, true)]
    [InlineData("server", 40, false)]
    public async Task A_snapshot_freeze_loses_nothing(string scope, int seconds, bool backup)
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "fz");
        var file = $"lm_it_fz_{rig.Tag}";
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            var b = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            await Scenario.StartedAsync(rig, a, b);
            using var stop = new CancellationTokenSource();
            var written = new System.Collections.Concurrent.ConcurrentBag<Written>();
            var writers = new[] { a, b }.Select(db => Task.Run(() => WriteAsync(db, written, stop.Token))).ToArray();
            await Task.Delay(3000);

            await using var freezer = new SqlConnection(TestServer.ConnectionString() + ";Pooling=false");
            await freezer.OpenAsync();
            async Task ExecAsync(string sql) { await using var cmd = new SqlCommand(sql, freezer) { CommandTimeout = 120 }; await cmd.ExecuteNonQueryAsync(); }
            var off = scope == "server" ? "ALTER SERVER CONFIGURATION SET SUSPEND_FOR_SNAPSHOT_BACKUP = OFF;" : $"ALTER DATABASE [{a}] SET SUSPEND_FOR_SNAPSHOT_BACKUP = OFF;";
            var serverFrozen = (DateTime)(await ThrowawayLab.ScalarAsync("SELECT SYSDATETIME()"))!;
            await ExecAsync(scope == "server" ? "ALTER SERVER CONFIGURATION SET SUSPEND_FOR_SNAPSHOT_BACKUP = ON;" : $"ALTER DATABASE [{a}] SET SUSPEND_FOR_SNAPSHOT_BACKUP = ON;");
            var frozen = DateTime.UtcNow;
            var logBefore = rig.Output.Length;
            string? thawError = null;
            try { await Task.Delay(TimeSpan.FromSeconds(seconds)); }
            finally
            {
                try
                {
                    await ExecAsync(!backup ? off
                        : scope == "server" ? $"BACKUP SERVER TO DISK = N'{file}.bkm' WITH METADATA_ONLY, INIT;" : $"BACKUP DATABASE [{a}] TO DISK = N'{file}.bkm' WITH METADATA_ONLY, INIT;");
                }
                catch (SqlException ex) { thawError = ex.Message; await ExecAsync(off); }
            }
            var thawed = DateTime.UtcNow;
            await Task.Delay(5000);
            await stop.CancelAsync();
            await Task.WhenAll(writers);
            foreach (var db in new[] { a, b }) await WholeServerRestoreTests.ReleasedAsync(rig, db, "after the thaw");
            var outcome = await Scenario.OutcomeAsync(rig, a, b);

            // how late changes arrived: when logminer encoded an insert, against when it returned to the writer (both on this machine's clock)
            var encoded = outcome.Messages.Select(m => m.Json()).Where(e => e.GetProperty("op").GetString() == "c" && e.GetProperty("source").GetProperty("table").GetString() == "t")
                .GroupBy(e => (e.GetProperty("source").GetProperty("db").GetString()!, e.GetProperty("after").GetProperty("id").GetInt32()))
                .ToDictionary(g => g.Key, g => DateTimeOffset.FromUnixTimeMilliseconds(g.Min(e => e.GetProperty("ts_ms").GetInt64())).UtcDateTime);
            string Stats(IEnumerable<double> ms) { var l = ms.Order().ToList(); return l.Count == 0 ? "-" : string.Create(CultureInfo.InvariantCulture, $"p50 {l[l.Count / 2]:F0} ms, max {l[^1]:F0} ms ({l.Count})"); }
            string Latency(Func<Written, bool> which) => Stats(written.Where(w => which(w) && encoded.ContainsKey((w.Db, w.Id))).Select(w => (encoded[(w.Db, w.Id)] - w.Returned).TotalMilliseconds));
            var before = Latency(w => w.Returned < frozen);
            var stalled = written.Where(w => w.Returned > frozen && w.Returned < thawed.AddSeconds(2)).GroupBy(w => w.Db).Select(g => string.Create(CultureInfo.InvariantCulture, $"{g.Key}: {g.Max(w => w.Milliseconds):F0} ms")).ToList();
            var after = Latency(w => w.Returned >= thawed.AddSeconds(-1) && w.Returned < thawed.AddSeconds(5));
            var recorded = await ThrowawayLab.RowsAsync($"SELECT database_name, type, is_copy_only, is_snapshot FROM msdb.dbo.backupset WHERE database_name IN (N'{a}', N'{b}', N'{rig.State}') AND backup_start_date >= DATEADD(second, -5, CONVERT(datetime, '{serverFrozen:yyyy-MM-ddTHH:mm:ss}'))");
            output.WriteLine($"{scope} frozen {seconds} s, then {(backup ? "a METADATA_ONLY backup" : "thawed")}{(thawError is null ? "" : $" (the backup failed: {thawError}; thawed)")}");
            output.WriteLine($"the longest insert around the freeze: {string.Join(", ", stalled)}; published after the insert returned: before the freeze {before}, in the 5 s after the thaw {after}");
            output.WriteLine($"backups recorded: {string.Join("; ", recorded.Select(r => $"{r[0]} type {r[1]} copy_only {r[2]} snapshot {r[3]}"))}");
            output.WriteLine(outcome.Text);
            foreach (var line in ServiceRig.Entries(rig.Output[logBefore..]).Where(e => e.Level is "warn" or "fail" or "crit").Select(e => $"{e.Level}: {e.Message}").Distinct().Take(30))
                output.WriteLine("service: " + line);
            Assert.True(outcome.Converged, outcome.Text);
            Assert.All(outcome.Gaps.Values, g => Assert.Empty(g));
            Assert.Null(thawError);
        }
        finally { await Backups.DeleteBackupFilesAsync(file); }
    }
}

/// <summary>
/// Scenario 6. One database restored while the service runs (Veeam Explorer for SQL, also to a point in time from its log backups; or a database
/// snapshot reverted): a recorded gap, a load, and a docs/nats.md consumer that converges. A copy restored under another name is another stream.
/// </summary>
public sealed class DatabaseRestoreTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData("point in time, KEEP_CDC")]
    [InlineData("point in time")]
    [InlineData("snapshot revert")]
    public async Task A_restored_database_is_a_gap_and_a_load_and_the_consumer_converges(string kind)
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "rs");
        var file = $"lm_it_rs_{rig.Tag}";
        var snapshot = $"lm_it_rssnap_{rig.Tag}";
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            await Scenario.StartedAsync(rig, a);
            for (var i = 1; i <= 20; i++) await Scenario.InsertAsync(a, i);
            var forkBefore = await Scenario.ForkAsync(a);
            string restore;
            if (kind == "snapshot revert")
            {
                var data = (string)(await ThrowawayLab.ScalarAsync("SELECT name FROM sys.database_files WHERE type = 0", a))!;
                var path = (string)(await ThrowawayLab.ScalarAsync("SELECT CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath'))"))!;
                await TestServer.ExecAsync($"CREATE DATABASE [{snapshot}] ON (NAME = N'{data}', FILENAME = N'{path}{snapshot}.ss') AS SNAPSHOT OF [{a}];");
                for (var i = 21; i <= 40; i++) await Scenario.InsertAsync(a, i);
                for (var i = 1; i <= 5; i++) await Scenario.UpdateAsync(a, i);
                for (var i = 6; i <= 8; i++) await Scenario.DeleteAsync(a, i);
                restore = $"ALTER DATABASE [{a}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; RESTORE DATABASE [{a}] FROM DATABASE_SNAPSHOT = N'{snapshot}'; ALTER DATABASE [{a}] SET MULTI_USER; DROP DATABASE [{snapshot}];";
            }
            else
            {
                await TestServer.ExecAsync($"BACKUP DATABASE [{a}] TO DISK = N'{file}.bak' WITH INIT;");
                for (var i = 21; i <= 40; i++) await Scenario.InsertAsync(a, i);
                for (var i = 1; i <= 5; i++) await Scenario.UpdateAsync(a, i);
                await TestServer.ExecAsync($"BACKUP LOG [{a}] TO DISK = N'{file}_1.trn' WITH INIT;");
                for (var i = 41; i <= 50; i++) await Scenario.InsertAsync(a, i);
                await Task.Delay(1500);
                var stopAt = (string)(await ThrowawayLab.ScalarAsync("SELECT CONVERT(varchar(23), SYSDATETIME(), 126)"))!;
                await Task.Delay(1500);
                for (var i = 51; i <= 60; i++) await Scenario.InsertAsync(a, i);
                for (var i = 6; i <= 8; i++) await Scenario.DeleteAsync(a, i);
                await TestServer.ExecAsync($"BACKUP LOG [{a}] TO DISK = N'{file}_2.trn' WITH INIT;");
                restore = $"ALTER DATABASE [{a}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; RESTORE DATABASE [{a}] FROM DISK = N'{file}.bak' WITH NORECOVERY, REPLACE; " +
                          $"RESTORE LOG [{a}] FROM DISK = N'{file}_1.trn' WITH NORECOVERY; RESTORE LOG [{a}] FROM DISK = N'{file}_2.trn' WITH STOPAT = '{stopAt}', RECOVERY{(kind.Contains("KEEP_CDC", StringComparison.Ordinal) ? ", KEEP_CDC" : "")}; ALTER DATABASE [{a}] SET MULTI_USER;";
            }
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, 40), "the changes before the restore");
            await TestServer.ExecAsync(restore);
            var cdc = Convert.ToBoolean(await ThrowawayLab.ScalarAsync($"SELECT is_cdc_enabled FROM sys.databases WHERE name = N'{a}'"), CultureInfo.InvariantCulture);
            var forkAfter = await Scenario.ForkAsync(a);
            var rowsAfter = Convert.ToInt32(await ThrowawayLab.ScalarAsync("SELECT COUNT(*) FROM dbo.t", a), CultureInfo.InvariantCulture);
            string? reported = null;
            if (!cdc)
            {
                // what the service says about a database that is not CDC-enabled any more, then the operator enables CDC again
                await Task.Delay(TimeSpan.FromSeconds(8));
                reported = string.Join(" | ", rig.Noteworthy("NOT captured", "CDC is not enabled", "cannot be captured").Distinct().Take(5));
                await TestServer.ExecAsync("EXEC sys.sp_cdc_enable_db; EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N't', @role_name = NULL; EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'tick', @role_name = NULL;", a);
                await TestServer.ExecAsync(TestServer.DropCdcJob("capture") + " " + TestServer.DropCdcJob("cleanup"), a);
            }
            for (var i = 101; i <= 120; i++) await Scenario.InsertAsync(a, i);
            await Scenario.UpdateAsync(a, 10);
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, 120), "the changes after the restore", 120);
            var outcome = await Scenario.OutcomeAsync(rig, a);
            // the gap's load is logminer-verify's baseline after the new incarnation; a second load is compared with what the stream built
            for (var i = 121; i <= 125; i++) await Scenario.InsertAsync(a, i);
            await rig.LoadAsync(a);
            var verify = Scenario.Verify(await rig.MessagesAsync());
            output.WriteLine($"{kind}: recovery fork {forkBefore} -> {forkAfter}; CDC enabled after the restore: {cdc}{(reported is null ? "" : $" (the service said: {reported})")}; {rowsAfter} rows after the restore");
            output.WriteLine(outcome.Text);
            output.WriteLine($"logminer-verify: {(verify.Clean ? "clean" : "DIFFERENCES")}, {verify.Count(Verdict.Verified)} table(s) verified\n{verify.ToText()}");
            Assert.NotEqual(forkBefore, forkAfter);
            Assert.NotEmpty(outcome.Gaps[a]);
            Assert.True(outcome.Converged, outcome.Text);
            Assert.True(verify.Clean, verify.ToText());
            Assert.True(verify.Count(Verdict.Verified) >= 1, verify.ToText());
        }
        finally
        {
            await TestServer.DropDatabaseAsync(snapshot);
            await Backups.DeleteBackupFilesAsync(file);
        }
    }

    [Fact]
    public async Task A_copy_restored_under_another_name_is_another_stream()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "cp");
        var file = $"lm_it_cp_{rig.Tag}";
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            await Scenario.StartedAsync(rig, a);
            for (var i = 1; i <= 20; i++) await Scenario.InsertAsync(a, i);
            await TestServer.ExecAsync($"BACKUP DATABASE [{a}] TO DISK = N'{file}.bak' WITH INIT, COPY_ONLY;");
            var copy = $"lm_it_cp_{rig.Tag}_9"; // the service's filter takes it, too
            var path = (string)(await ThrowawayLab.ScalarAsync("SELECT CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath'))"))!;
            var files = await ThrowawayLab.RowsAsync("SELECT name, type FROM sys.database_files", a);
            var moves = string.Join(", ", files.Select(f => $"MOVE N'{f[0]}' TO N'{path}{copy}_{f[0]}.{(Convert.ToInt32(f[1], CultureInfo.InvariantCulture) == 1 ? "ldf" : "mdf")}'"));
            await TestServer.ExecAsync($"RESTORE DATABASE [{copy}] FROM DISK = N'{file}.bak' WITH {moves}, KEEP_CDC;");
            rig.Databases.Add(copy);
            // without KEEP_CDC, under another name: is CDC still on? (outside the service's filter)
            var plain = $"lm_it_cpx_{rig.Tag}";
            rig.Databases.Add(plain);
            await TestServer.ExecAsync($"RESTORE DATABASE [{plain}] FROM DISK = N'{file}.bak' WITH {moves.Replace(copy, plain, StringComparison.Ordinal)};");
            var plainCdc = Convert.ToBoolean(await ThrowawayLab.ScalarAsync($"SELECT is_cdc_enabled FROM sys.databases WHERE name = N'{plain}'"), CultureInfo.InvariantCulture);
            output.WriteLine($"restored under another name without KEEP_CDC: CDC {(plainCdc ? "still enabled" : "disabled")}");
            // the same changes in both: their logs go on from the same backup, so the positions can be the same, and only the database and its
            // incarnation tell the two streams apart
            for (var i = 21; i <= 30; i++) { await Scenario.InsertAsync(a, i); await Scenario.InsertAsync(copy, i); }
            for (var i = 1001; i <= 1010; i++) await Scenario.InsertAsync(copy, i);
            await Scenario.DeleteAsync(copy, 1);
            await rig.UntilStoredAsync(m => Scenario.Has(m, copy, 1010) && Scenario.Has(m, copy, 30) && Scenario.Has(m, a, 30), "both databases' changes", 120);
            await rig.LoadAsync(copy); // its rows from before it was captured come with a load, as for any new database
            var outcome = await Scenario.OutcomeAsync(rig, a, copy);
            var mixed = outcome.Messages.Select(m => m.Json()).Count(e => e.GetProperty("source").GetProperty("db").GetString() == a && e.TryGetProperty("after", out var x) && x.ValueKind == System.Text.Json.JsonValueKind.Object
                && x.TryGetProperty("id", out var id) && id.GetInt32() is > 1000 and < 2000);
            output.WriteLine(outcome.Text);
            output.WriteLine($"changes of the copy published as {a}'s: {mixed}; incarnations: {string.Join(", ", outcome.Consumer.Incarnations)}");
            Assert.Equal(0, mixed);
            Assert.True(outcome.Converged, outcome.Text);
        }
        finally { await Backups.DeleteBackupFilesAsync(file); }
    }
}

/// <summary>
/// Scenario 7. The state database restored from an older backup (positions go back; the lease lives there): duplicates, or a recorded gap with a load,
/// never loss. Dropped: created again empty, and <c>StartPosition.Auto</c> resumes from SQL Server's oldest unreleased transaction.
/// </summary>
public sealed class StateDatabaseTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_state_database_restored_from_an_older_backup_loses_nothing(bool truncatedSince)
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "st");
        var file = $"lm_it_st_{rig.Tag}";
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            await Scenario.StartedAsync(rig, a);
            for (var i = 1; i <= 20; i++) await Scenario.InsertAsync(a, i);
            await WholeServerRestoreTests.CaughtUpAsync(rig, a);
            await WholeServerRestoreTests.ReleasedAsync(rig, a, "before the state backup");
            await TestServer.ExecAsync($"BACKUP DATABASE [{rig.State}] TO DISK = N'{file}.bak' WITH INIT, COPY_ONLY;");
            for (var i = 21; i <= 60; i++) await Scenario.InsertAsync(a, i);
            for (var i = 1; i <= 5; i++) await Scenario.UpdateAsync(a, i);
            await WholeServerRestoreTests.CaughtUpAsync(rig, a);
            await WholeServerRestoreTests.ReleasedAsync(rig, a, "after the state backup");
            if (truncatedSince)
                for (var i = 0; i < 3; i++)
                {
                    await TestServer.ExecAsync("INSERT dbo.noise (pad) SELECT TOP (1500) 'x' FROM sys.all_objects a CROSS JOIN sys.all_objects b; TRUNCATE TABLE dbo.noise; CHECKPOINT;", a);
                    await TestServer.ExecAsync($"BACKUP LOG [{a}] TO DISK = 'NUL';");
                }
            var logMin = (await ThrowawayLab.LogAsync(a)).Min;
            await TestServer.ExecAsync($"ALTER DATABASE [{rig.State}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; RESTORE DATABASE [{rig.State}] FROM DISK = N'{file}.bak' WITH REPLACE; ALTER DATABASE [{rig.State}] SET MULTI_USER;");
            var position = await ThrowawayLab.ScalarAsync($"SELECT commit_lsn FROM dbo.checkpoints WHERE database_name = N'{a}'", rig.State) as byte[];
            for (var i = 61; i <= 80; i++) await Scenario.InsertAsync(a, i);
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, 80), "the changes after the restore", 120);
            var outcome = await Scenario.OutcomeAsync(rig, a);
            output.WriteLine($"state database back at the position {(position is null ? "-" : Lsn.FromBinary(position))}; the log of {a} began at {logMin} by then");
            output.WriteLine(outcome.Text);
            foreach (var line in rig.Noteworthy("gap", "MISSING", "lost", "lease").Distinct().Take(20)) output.WriteLine("service: " + line);
            Assert.True(outcome.Converged, outcome.Text);
            // the log behind the old position is still there: it is read again (repetitions); it is gone: nothing proves that nothing is missing, so it is a gap
            if (truncatedSince) Assert.NotEmpty(outcome.Gaps[a]);
            else Assert.Empty(outcome.Gaps[a]);
        }
        finally { await Backups.DeleteBackupFilesAsync(file); }
    }

    [Fact]
    public async Task The_state_database_dropped_and_created_again_empty_loses_nothing()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "sd");
        await rig.CreateStateAsync();
        var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        rig.StartNats();
        rig.StartService(("StartPosition", "Auto"));
        await Scenario.InsertAsync(a, 900_001, "start");
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 900_001), "the first row");
        for (var i = 1; i <= 20; i++) await Scenario.InsertAsync(a, i);
        await WholeServerRestoreTests.CaughtUpAsync(rig, a);
        await WholeServerRestoreTests.ReleasedAsync(rig, a, "before the drop");
        await TestServer.ExecAsync($"ALTER DATABASE [{rig.State}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{rig.State}];");
        for (var i = 21; i <= 40; i++) await Scenario.InsertAsync(a, i);
        await Task.Delay(TimeSpan.FromSeconds(6));
        var meanwhile = string.Join(" | ", rig.Noteworthy("stopped").Distinct().Take(3));
        await rig.CreateStateAsync();
        for (var i = 41; i <= 60; i++) await Scenario.InsertAsync(a, i);
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 60), "the changes after the state database came back", 120);
        var outcome = await Scenario.OutcomeAsync(rig, a);
        output.WriteLine($"while the state database was gone the service said: {meanwhile}; it ended {rig.Restarts.Count} time(s)");
        output.WriteLine(outcome.Text);
        foreach (var line in rig.Noteworthy("oldest unreleased", "gap").Distinct().Take(10)) output.WriteLine("service: " + line);
        Assert.True(outcome.Converged, outcome.Text);
        Assert.Empty(outcome.Gaps[a]);
    }
}

/// <summary>
/// Scenario 8. A tail-log backup (<c>BACKUP LOG ... WITH NORECOVERY</c>) leaves the database RESTORING: the others go on, nothing hangs, and it comes back
/// after <c>RESTORE DATABASE ... WITH RECOVERY</c> with nothing lost.
/// </summary>
public sealed class TailLogBackupTests(ITestOutputHelper output)
{
    [Fact]
    public async Task A_tail_log_backup_stops_one_database_and_nothing_else()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "tl");
        var file = $"lm_it_tl_{rig.Tag}";
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            var b = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            await Scenario.StartedAsync(rig, a, b);
            for (var i = 1; i <= 20; i++) { await Scenario.InsertAsync(a, i); await Scenario.InsertAsync(b, i); }
            var forkBefore = await Scenario.ForkAsync(a);
            string? exclusive = null;
            SqlConnection.ClearAllPools(); // this test's own idle connections to the database would keep it from being taken, too
            try { await TestServer.ExecAsync($"BACKUP LOG [{a}] TO DISK = N'{file}.trn' WITH NORECOVERY, INIT;"); }
            catch (SqlException ex)
            {
                // the miner's reads keep the database open; as for a restore, the operator takes it first
                exclusive = $"{ex.Number}: {ex.Message}";
                await TestServer.ExecAsync($"ALTER DATABASE [{a}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; BACKUP LOG [{a}] TO DISK = N'{file}.trn' WITH NORECOVERY, INIT;");
            }
            var state = (string)(await ThrowawayLab.ScalarAsync($"SELECT state_desc FROM sys.databases WHERE name = N'{a}'"))!;
            var sw = Stopwatch.StartNew();
            for (var i = 21; i <= 40; i++) await Scenario.InsertAsync(b, i);
            await rig.UntilStoredAsync(m => Scenario.Has(m, b, Enumerable.Range(1, 40).ToArray()), "the other database's changes while one is RESTORING", 60);
            var others = sw.Elapsed;
            await Task.Delay(3000);
            var said = string.Join(" | ", rig.Noteworthy(a).Distinct().Take(4));
            await TestServer.ExecAsync($"RESTORE DATABASE [{a}] WITH RECOVERY; ALTER DATABASE [{a}] SET MULTI_USER;");
            var forkAfter = await Scenario.ForkAsync(a);
            for (var i = 21; i <= 40; i++) await Scenario.InsertAsync(a, i);
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, Enumerable.Range(1, 40).ToArray()), "its changes after RESTORE WITH RECOVERY", 120);
            var outcome = await Scenario.OutcomeAsync(rig, a, b);
            output.WriteLine($"after the tail-log backup{(exclusive is null ? "" : $" (refused at first: {exclusive}; taken in SINGLE_USER)")} {a} was {state}; {b}'s changes arrived {others.TotalSeconds:F1} s later; the service said: {said}");
            output.WriteLine($"recovery fork {forkBefore} -> {forkAfter} ({(forkBefore == forkAfter ? "the same incarnation" : "a new incarnation")})");
            output.WriteLine(outcome.Text);
            Assert.Equal("RESTORING", state);
            Assert.True(outcome.Converged, outcome.Text);
        }
        finally { await Backups.DeleteBackupFilesAsync(file); }
    }
}

/// <summary>
/// Scenario 9. The hot standby during backups: it takes over while a freeze holds every database (the state database too); and an active process that
/// is frozen itself (suspended) keeps its lease session, so the standby waits until SQL Server drops it.
/// </summary>
public sealed class StandbyDuringBackupTests(ITestOutputHelper output)
{
    [DllImport("ntdll.dll")] private static extern int NtSuspendProcess(IntPtr process);
    [DllImport("ntdll.dll")] private static extern int NtResumeProcess(IntPtr process);

    private static async Task<TimeSpan?> UntilActiveAsync(ServiceRig rig, TimeSpan within)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < within)
        {
            lock (rig.StandbyOutput) if (rig.StandbyOutput.ToString().Contains("lease acquired: this instance is active", StringComparison.Ordinal)) return sw.Elapsed;
            await Task.Delay(100);
        }
        return null;
    }

    [Fact]
    public async Task The_standby_takes_over_during_a_freeze_of_the_whole_server()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "sb");
        await rig.CreateStateAsync();
        var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        await Scenario.StartedAsync(rig, a);
        rig.StartStandby();
        for (var i = 1; i <= 10; i++) await Scenario.InsertAsync(a, i);
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 10), "before the freeze");
        await Task.Delay(3000);
        await using var freezer = new SqlConnection(TestServer.ConnectionString() + ";Pooling=false");
        await freezer.OpenAsync();
        await using (var cmd = new SqlCommand("ALTER SERVER CONFIGURATION SET SUSPEND_FOR_SNAPSHOT_BACKUP = ON;", freezer)) await cmd.ExecuteNonQueryAsync();
        TimeSpan? takeover;
        try
        {
            rig.StopService(); // the active instance dies while everything is frozen
            takeover = await UntilActiveAsync(rig, TimeSpan.FromSeconds(30));
            await Task.Delay(TimeSpan.FromSeconds(10)); // and the new one starts while it still is
        }
        finally { await using var thaw = new SqlCommand("ALTER SERVER CONFIGURATION SET SUSPEND_FOR_SNAPSHOT_BACKUP = OFF;", freezer); await thaw.ExecuteNonQueryAsync(); }
        takeover ??= await UntilActiveAsync(rig, TimeSpan.FromSeconds(60)) is { } late ? late + TimeSpan.FromSeconds(30) : null;
        for (var i = 11; i <= 20; i++) await Scenario.InsertAsync(a, i);
        var sw = Stopwatch.StartNew();
        while (!Scenario.Has(await rig.MessagesAsync(), a, Enumerable.Range(1, 20).ToArray()) && sw.Elapsed < TimeSpan.FromSeconds(90)) await Task.Delay(250);
        string standbyLog;
        lock (rig.StandbyOutput) standbyLog = rig.StandbyOutput.ToString();
        output.WriteLine($"the standby was active {(takeover is { } t ? $"{t.TotalSeconds:F1} s after the active instance died{(t < TimeSpan.FromSeconds(30) ? ", while every database was still frozen" : ", after the thaw")}" : "NOT within 90 s")}");
        foreach (var line in ServiceRig.Entries(standbyLog).Where(e => !e.Message.StartsWith("health:", StringComparison.Ordinal)).Select(e => $"{e.Level}: {e.Message}").Distinct().Take(25)) output.WriteLine("standby: " + line);
        Assert.NotNull(takeover);
        var outcome = await Scenario.OutcomeAsync(rig, a);
        output.WriteLine(outcome.Text);
        Assert.True(outcome.Converged, outcome.Text);
    }

    [Fact]
    public async Task An_active_process_that_is_suspended_keeps_the_lease_until_it_ends()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "sp");
        await rig.CreateStateAsync();
        var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        await Scenario.StartedAsync(rig, a);
        rig.StartStandby();
        for (var i = 1; i <= 10; i++) await Scenario.InsertAsync(a, i);
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 10), "before the suspension");
        var active = rig.Service!;
        Assert.Equal(0, NtSuspendProcess(active.Handle));
        TimeSpan? whileSuspended;
        try
        {
            for (var i = 11; i <= 15; i++) await Scenario.InsertAsync(a, i);
            whileSuspended = await UntilActiveAsync(rig, TimeSpan.FromSeconds(45));
        }
        finally { Assert.Equal(0, NtResumeProcess(active.Handle)); }
        // resumed, it still holds the lease and goes on
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 15), "what was written while it was suspended, after it was resumed", 60);
        var resumedActive = !rig.StandbyOutput.ToString().Contains("lease acquired: this instance is active", StringComparison.Ordinal);
        // suspended again and killed: SQL Server ends its session at once, and the standby takes over
        Assert.Equal(0, NtSuspendProcess(active.Handle));
        rig.StopService();
        var afterKill = await UntilActiveAsync(rig, TimeSpan.FromSeconds(60));
        for (var i = 16; i <= 20; i++) await Scenario.InsertAsync(a, i);
        var sw = Stopwatch.StartNew();
        while (!Scenario.Has(await rig.MessagesAsync(), a, Enumerable.Range(1, 20).ToArray()) && sw.Elapsed < TimeSpan.FromSeconds(90)) await Task.Delay(250);
        output.WriteLine($"suspended for 45 s: the standby {(whileSuspended is { } w ? $"took over after {w.TotalSeconds:F1} s" : "did NOT take over (the suspended process kept its lease session)")}; " +
                         $"resumed, the first process {(resumedActive ? "went on as the active one" : "had lost the lease")}; killed while suspended: the standby was active {(afterKill is { } k ? $"{k.TotalSeconds:F1} s later" : "NOT within 60 s")}");
        Assert.NotNull(afterKill);
        var outcome = await Scenario.OutcomeAsync(rig, a);
        output.WriteLine(outcome.Text);
        Assert.True(outcome.Converged, outcome.Text);
    }
}
