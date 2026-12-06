using System.Globalization;
using System.Text;
using LogMiner.Verify;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

// THE INVARIANT, checked in every backup and restore scenario (here and in BackupRestoreTests.cs):
//   1. No committed change of a captured table goes missing without a recorded gap (logminer.dbo.gaps / IGapLog): a consumer that follows
//      docs/nats.md ("Writing a consumer") ends with exactly the table, or a gap is recorded (and, with OnGap: Resync, the load that follows
//      makes the consumer's copy equal to the table again).
//   2. No position or message id is ever published for two different changes of one stream (server, database, incarnation).
// A scenario that loses or hides an event is a finding: its test stays and fails until it is fixed, never relaxed.

/// <summary>
/// A whole-VM restore, Instant Recovery, a snapshot of the disks put back: SQL Server comes back from older disks. Nothing is restored inside SQL Server,
/// so the recovery fork and the creation time stay what they were, and the state database goes back with everything else; NATS, elsewhere, keeps what was
/// published after that point. Simulated with docker: <c>docker commit</c> of the lab's container is the backup, <c>docker run</c> of that image the
/// restore (experiments/41).
/// </summary>
[Trait("Category", "Docker")]
public sealed class WholeServerRestoreTests(ITestOutputHelper output)
{
    internal const string Ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v nvarchar(40) NOT NULL, n int NOT NULL); CREATE TABLE dbo.tick (id int IDENTITY NOT NULL PRIMARY KEY, at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());";

    /// <param name="duplicateWindowSeconds">The stream's duplicate window. 600 is JetStream's default (10 minutes), the one logminer creates: a message id that comes
    /// again within it is dropped. 2: the change is stored, behind positions a consumer has passed.</param>
    [Theory]
    [InlineData(600)]
    [InlineData(2)]
    public Task A_whole_server_restore_loses_no_change_silently(int duplicateWindowSeconds) => RunAsync(rollBack: true, duplicateWindowSeconds);

    /// <summary>The control: the same steps, and the server comes back as it was. It shows that what the other test finds is the going back in time.</summary>
    [Fact]
    public Task A_server_that_restarts_without_going_back_loses_nothing() => RunAsync(rollBack: false, duplicateWindowSeconds: 600);

    private async Task RunAsync(bool rollBack, int duplicateWindowSeconds)
    {
        var lab = LabContainer.Require();
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "vm");
        var host = await lab.InspectAsync();
        var image = $"{lab.Name}-snapshot:{rig.Tag}";
        var notes = new StringBuilder();
        void Note(string line) { notes.AppendLine(line); output.WriteLine(line); }
        try
        {
            await rig.CreateStateAsync();
            var db = await rig.CreateDatabaseAsync(Ddl, "t", "tick");
            rig.StartNats();
            await rig.CreateStreamAsync(TimeSpan.FromSeconds(duplicateWindowSeconds));
            rig.StartService();

            var made = new List<StreamChecks.Made>();
            async Task WriteAsync(string op, int id, string? v, int n)
            {
                var sql = op switch
                {
                    "c" => $"INSERT dbo.t (id, v, n) VALUES ({id}, N'{v}', {n});",
                    "u" => $"UPDATE dbo.t SET v = N'{v}', n = {n} WHERE id = {id};",
                    _ => $"DELETE dbo.t WHERE id = {id};",
                };
                await TestServer.ExecAsync(sql, db);
                made.Add(new StreamChecks.Made(op, id, v, n));
            }

            // phase 0, then everything but the newest transaction released
            for (var i = 1; i <= 20; i++) await WriteAsync("c", i, $"p0-{i}", i);
            await CaughtUpAsync(rig, db);
            await ReleasedAsync(rig, db, "phase 0");

            // T0: the backup. The server is shut down (cleanly: a consistent image, as an application-aware snapshot is), its disks copied, and it is
            // started again
            var exit = await lab.ShutdownAsync();
            await lab.CommitAsync(image);
            await lab.StartAsync();
            await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
            Note($"T0: SQL Server shut down (container exit code {exit}), its disks copied to {image}");

            // T0 to T1: more than will be written after the restore, published, saved and released
            for (var i = 101; i <= 160; i++) await WriteAsync("c", i, $"p1-{i}", i);
            for (var i = 1; i <= 10; i++) await WriteAsync("u", i, $"p1u-{i}", i + 1000);
            for (var i = 11; i <= 15; i++) await WriteAsync("d", i, null, 0);
            await CaughtUpAsync(rig, db);
            var released = await ReleasedAsync(rig, db, "T0 to T1");
            var atT1 = await rig.MessagesAsync();
            var newest = atT1.Select(m => m.Json().GetProperty("source")).Where(s => s.TryGetProperty("commit_lsn", out _)).Select(s => s.GetProperty("commit_lsn").GetString()!).Max(StringComparer.Ordinal);
            Note($"T1: {atT1.Count} messages in the stream, the newest position {newest}; SQL Server's oldest unreleased transaction {released} (released behind it)");

            if (rollBack)
            {
                // the restore: the server comes back from the T0 copy of its disks. Whatever it did after T0 is gone, the state database included
                await lab.KillAsync();
                await lab.RunFromAsync(image, host);
            }
            else
            {
                await lab.ShutdownAsync();
                await lab.StartAsync();
            }
            await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
            var restoredRows = Convert.ToInt32(await ThrowawayLab.ScalarAsync("SELECT COUNT(*) FROM dbo.t", db), CultureInfo.InvariantCulture);
            Note($"{(rollBack ? "restored to T0" : "restarted as it was")}: dbo.t has {restoredRows} rows; the server's log ends at {(await ThrowawayLab.LogAsync(db)).End}");

            // after the restore: less than before it (at or below what was published), then more (beyond it). In between, after a restore, what an
            // operator who knows of it can do today (README): a load of every database (and consumers forget their positions, below). Not in the
            // control: a load there would cover what a restart lost
            var afterRestore = made.Count;
            for (var i = 201; i <= 210; i++) await WriteAsync("c", i, $"p2-{i}", i);
            await CaughtUpAsync(rig, db);
            if (rollBack) await rig.LoadAsync(db);
            var afterOperatorLoad = made.Count;
            for (var i = 211; i <= 230; i++) await WriteAsync("c", i, $"p2-{i}", i);
            for (var i = 16; i <= 18; i++) await WriteAsync("u", i, $"p2u-{i}", i + 2000);
            for (var i = 19; i <= 20; i++) await WriteAsync("d", i, null, 0);
            for (var i = 231; i <= 300; i++) await WriteAsync("c", i, $"p2-{i}", i);
            await CaughtUpAsync(rig, db);
            var loads = await rig.UntilLoadsDoneAsync(); // a gap with OnGap: Resync requests a load: the consumer's copy is compared after it
            await Task.Delay(1500);
            var oldest = await ThrowawayLab.OldestUnreleasedAsync(db);

            var messages = await rig.MessagesAsync();
            var consumer = new DocsConsumer();
            consumer.Apply(messages);
            var table = await TableOracle.RowsAsync(db, "dbo.t");
            var diffs = TableOracle.Diff(consumer.Rows(db, "dbo.t"), table);
            // the workaround: a consumer that forgot its positions at the restore, with the load the operator requested
            var forgetting = new DocsConsumer();
            forgetting.Apply(messages.Take(atT1.Count));
            forgetting.ForgetPositions();
            forgetting.Apply(messages.Skip(atT1.Count));
            var workaround = TableOracle.Diff(forgetting.Rows(db, "dbo.t"), table);
            var droppedAfterLoad = StreamChecks.NotStored(messages, db, made.Skip(afterOperatorLoad));
            var reused = StreamChecks.ReusedIdentities(messages);
            var notStored = StreamChecks.NotStored(messages, db, made.Skip(afterRestore));
            var gaps = await rig.GapsAsync(db);
            var before = Verify(messages);
            await rig.LoadAsync(db);
            var afterLoad = Verify(await rig.MessagesAsync());

            Note($"after the {(rollBack ? "restore" : "restart")}: {made.Count - afterRestore} changes made, {notStored.Count} of them in no stored message (e.g. {string.Join(", ", notStored.Take(3))})");
            Note($"stream: {messages.Count} messages; incarnations {string.Join(", ", consumer.Incarnations)}; ids or positions used for two changes: {reused.Count}");
            Note($"the docs/nats.md consumer passed over {consumer.PassedOver.Count} changes as repetitions (e.g. {string.Join("; ", consumer.PassedOver.Take(2))}); its copy differs from the table in {diffs.Count} places (e.g. {string.Join("; ", diffs.Take(3))})");
            Note($"gaps recorded: {gaps.Count} {string.Join(" | ", gaps)}; loads requested by them: {string.Join(", ", loads.Select(l => $"{l.Id} {l.Status}"))}");
            if (rollBack) Note($"the workaround (a load after 10 changes, consumers forget their positions): the copy differs from the table in {workaround.Count} places (e.g. {string.Join("; ", workaround.Take(3))}); {droppedAfterLoad.Count} of the {made.Count - afterOperatorLoad} changes made after that load are in no stored message");
            Note($"SQL Server's oldest unreleased transaction now {oldest?.ToString() ?? "(none)"}; the service ended {rig.Restarts.Count} time(s) on its own (exit codes {string.Join(", ", rig.Restarts)})");
            Note($"logminer-verify before a load: {(before.Clean ? "clean" : "DIFFERENCES")}; after a load: {(afterLoad.Clean ? "clean" : "DIFFERENCES")}\n{afterLoad.ToText()}");
            foreach (var line in rig.Noteworthy("gap", "restored", "earlier state", "MISSING", "NOT RELEASED", "lost").Take(40)) Note("service: " + line);
            if (reused.Count > 0) Note(string.Join("\n", reused.Take(3)));

            Assert.True(diffs.Count == 0 || gaps.Count > 0, $"changes went missing without a recorded gap:\n{notes}");
            Assert.True(diffs.Count == 0, $"the consumer's copy is not the table, also after the load a gap requested:\n{notes}");
            Assert.True(reused.Count == 0, $"ids or positions were published for two different changes:\n{notes}");
            // the control: a restart is never taken for a restore (no gap of one, the same identity); a restore is noticed (a gap, a new identity)
            var noticed = gaps.Count(g => g.Contains("put back to an earlier state", StringComparison.Ordinal));
            Assert.True(rollBack ? noticed == 1 && consumer.Incarnations.Count == 2 : noticed == 0 && consumer.Incarnations.Count == 1,
                $"{noticed} gap(s) of a restore and {consumer.Incarnations.Count} incarnation(s) in the stream after a {(rollBack ? "restore" : "restart")}:\n{notes}");
        }
        finally
        {
            await lab.EnsureRunningAsync(image, host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
            if (!rollBack) await lab.RemoveUnusedSnapshotsAsync();
        }
    }

    private sealed class Recorder(List<LogMiner.Capture.CaptureGap> gaps) : LogMiner.Capture.IGapLog
    {
        public Task RecordAsync(LogMiner.Capture.CaptureGap gap, bool resync, CancellationToken ct) { lock (gaps) gaps.Add(gap); return Task.CompletedTask; }
    }

    /// <summary>
    /// The same restore, but the position does not go back with the server: it is kept elsewhere (a store on another host: <c>State: File</c>), and the engine
    /// outlives the restore with it in memory. It is then beyond the server's log. Driven as the service drives it: the real engine, and when a run ends the
    /// next one starts (from the store, which kept the newer position). (Before the fix the capture was driven by hand, failures rewinding it and trying
    /// again, as the engine drove it then: its reads were refused (50004, then 9005) until the log had grown past the position, and then the changes at or
    /// below it were passed over: 30 of 60, no gap.)
    /// </summary>
    [Fact]
    public async Task A_position_that_did_not_go_back_with_the_server_loses_no_change_silently()
    {
        var lab = LabContainer.Require();
        var host = await lab.InspectAsync();
        var image = $"{lab.Name}-snapshot:{Guid.NewGuid().ToString("N")[..8]}";
        var db = await TestServer.CreateDatabaseAsync(Backups.Ddl, "t");
        var notes = new StringBuilder();
        void Note(string line) { notes.AppendLine(line); output.WriteLine(line); }
        var encoder = new LogMiner.Sinks.EventEncoder(new LogMiner.Sinks.EncoderOptions { ServerName = "it" });
        var sink = new LogMiner.Sinks.MemorySink();
        var store = new LogMiner.Pipeline.MemoryCheckpointStore();
        var gaps = new List<LogMiner.Capture.CaptureGap>();
        var ended = new List<string>();
        LogMiner.SqlServer.CaptureEngine? engine = null;
        try
        {
            async Task StartAsync()
            {
                for (var attempt = 1; ; attempt++)
                {
                    var next = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
                    {
                        ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
                        ReleaseInterval = TimeSpan.FromSeconds(1), SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new Recorder(gaps),
                        Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Earliest },
                    }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(20)), encoder, sink, store);
                    try { await next.StartAsync(CancellationToken.None); engine = next; return; }
                    catch (Exception ex) when (attempt < 90 && ex is Microsoft.Data.SqlClient.SqlException or InvalidOperationException)
                    {
                        await next.DisposeAsync();
                        await Task.Delay(1000);
                    }
                }
            }
            // the host's part: a run that ended is followed by the next one
            async Task UntilAsync(Func<Task<bool>> done, string what, int seconds = 180)
            {
                var sw = System.Diagnostics.Stopwatch.StartNew();
                while (!await done())
                {
                    if (engine is { Failure.IsFaulted: true } over)
                    {
                        ended.Add(over.Failure.Exception!.InnerException!.Message);
                        await over.DisposeAsync();
                        engine = null;
                        await StartAsync();
                    }
                    if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"{what}: not within {seconds} s\n{notes}");
                    await Task.Delay(250);
                }
            }
            async Task CaughtUpAsync(string what)
            {
                var newest = Lsn.Parse((string)(await ThrowawayLab.ScalarAsync("SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4", db))!);
                await UntilAsync(async () => (await store.LoadAsync(db, CancellationToken.None))?.LastCommitLsn >= newest, what);
            }
            HashSet<int> Stored() => sink.Snapshot().Select(m => System.Text.Json.JsonDocument.Parse(m.Payload).RootElement)
                .Where(e => e.GetProperty("op").GetString() == "c").Select(e => e.GetProperty("after").GetProperty("id").GetInt32()).ToHashSet();

            for (var i = 1; i <= 10; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await StartAsync();
            await CaughtUpAsync("before T0");
            await lab.ShutdownAsync();
            await lab.CommitAsync(image);
            await lab.StartAsync();
            await LabContainer.UntilUpAsync([db], TimeSpan.FromMinutes(3));
            for (var i = 11; i <= 40; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await CaughtUpAsync("T0 to T1");
            var position = (await store.LoadAsync(db, CancellationToken.None))!;
            Note($"T1: {sink.Count} messages, the position {position.LastCommitLsn} ({position.Incarnation}); the run ended {ended.Count} time(s)");
            var published = sink.Count;
            await lab.KillAsync();
            await lab.RunFromAsync(image, host);
            await LabContainer.UntilUpAsync([db], TimeSpan.FromMinutes(3));
            var restoredEnd = (await ThrowawayLab.LogAsync(db)).End;
            // the engine outlived the restore: its next read is refused, the run ends, and the next one compares before anything is sent
            await UntilAsync(() => Task.FromResult(gaps.Count > 0), "the restore is noticed");
            Note($"restored to T0: the log ends at {restoredEnd}; the run ended {ended.Count} time(s): {string.Join(" | ", ended)}");
            for (var i = 41; i <= 60; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await UntilAsync(() => Task.FromResult(Stored().IsSupersetOf(Enumerable.Range(41, 20))), "20 rows later");
            for (var i = 61; i <= 100; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await UntilAsync(() => Task.FromResult(Stored().IsSupersetOf(Enumerable.Range(41, 60))), "40 rows later");
            var now = (await store.LoadAsync(db, CancellationToken.None))!;

            var after = sink.Snapshot().Skip(published).ToList();
            var messages = sink.Snapshot().Select((m, i) => new StreamMessage((ulong)i + 1, m.Destination, m.MessageId, m.Payload.ToArray())).ToList();
            var consumer = new DocsConsumer();
            consumer.Apply(messages);
            var diffs = TableOracle.Diff(consumer.Rows(db, "dbo.t"), await TableOracle.RowsAsync(db, "dbo.t"));
            var reused = StreamChecks.ReusedIdentities(messages);
            var errorlog = await ThrowawayLab.ScalarAsync("CREATE TABLE #l (d datetime, p nvarchar(60), t nvarchar(max)); INSERT #l EXEC sys.xp_readerrorlog 0, 1; SELECT COUNT(*) FROM #l WHERE t LIKE N'%9003%' OR t LIKE N'%9004%' OR t LIKE N'%log scan number%'");
            Note($"published after the restore: {after.Count} messages for 60 rows written (all of them stored); the position now {now.LastCommitLsn} ({now.Incarnation}); incarnations {string.Join(", ", consumer.Incarnations)}");
            Note($"the consumer passed over {consumer.PassedOver.Count}; its copy differs from the table in {diffs.Count} places (e.g. {string.Join("; ", diffs.Take(3))}); ids or positions for two changes: {reused.Count}");
            Note($"gaps recorded: {gaps.Count} {string.Join(" | ", gaps.Select(g => $"{g.Continuity}: {g.Reason}"))}; errorlog lines about invalid log scans since the restore: {errorlog}");
            Assert.True(diffs.Count == 0 || gaps.Count > 0, $"changes went missing without a recorded gap:\n{notes}");
            Assert.True(reused.Count == 0, $"ids or positions were published for two different changes:\n{notes}\n{string.Join("\n", reused.Take(3))}");
            Assert.True(LogMiner.Capture.Incarnations.SameDatabase(now.Incarnation, position.Incarnation) && now.Incarnation != position.Incarnation, $"the stream goes on as {now.Incarnation}, it was {position.Incarnation}:\n{notes}");
        }
        finally
        {
            if (engine is not null) await engine.DisposeAsync();
            await lab.EnsureRunningAsync(image, host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>What a run of the service left after a restore: the changes made since <paramref name="since"/> that are in no stored message, ids or
    /// positions for two changes, a docs/nats.md consumer's copy against the table, the gaps of a restore, and the incarnations in the stream.</summary>
    private async Task<(int NotStored, int Reused, int Diffs, int Noticed, int Incarnations, int Gaps)> EvaluateAsync(ServiceRig rig, string db, List<StreamChecks.Made> made, int since, string what, StringBuilder notes)
    {
        void Note(string line) { notes.AppendLine(line); output.WriteLine(line); }
        var loads = await rig.UntilLoadsDoneAsync(240);
        await Task.Delay(1500);
        var messages = await rig.MessagesAsync();
        var consumer = new DocsConsumer();
        consumer.Apply(messages.Where(m => m.Json().GetProperty("op").GetString() != "h"));
        var diffs = TableOracle.Diff(consumer.Rows(db, "dbo.t"), await TableOracle.RowsAsync(db, "dbo.t"));
        var reused = StreamChecks.ReusedIdentities(messages);
        var notStored = StreamChecks.NotStored(messages, db, made.Skip(since));
        var gaps = await rig.GapsAsync(db);
        var noticed = gaps.Count(g => g.Contains("put back to an earlier state", StringComparison.Ordinal));
        Note($"[{what}] {made.Count - since} changes made since, {notStored.Count} of them in no stored message (e.g. {string.Join(", ", notStored.Take(3))})");
        Note($"[{what}] stream: {messages.Count} messages; incarnations {string.Join(", ", consumer.Incarnations)}; ids or positions used for two changes: {reused.Count}");
        Note($"[{what}] the docs/nats.md consumer passed over {consumer.PassedOver.Count}; its copy differs from the table in {diffs.Count} places (e.g. {string.Join("; ", diffs.Take(3))})");
        Note($"[{what}] gaps recorded: {gaps.Count} {string.Join(" | ", gaps)}; loads: {string.Join(", ", loads.Select(l => $"{l.Id} {l.Status}"))}; the service ended {rig.Restarts.Count} time(s) on its own");
        foreach (var line in rig.Noteworthy("gap", "restored", "earlier state", "WENT BACK", "NOT COMPARED", "started again", "MISSING", "NOT RELEASED", "lost").TakeLast(20)) Note("service: " + line);
        if (reused.Count > 0) Note(string.Join("\n", reused.Take(2)));
        return (notStored.Count, reused.Count, diffs.Count, noticed, consumer.Incarnations.Count, gaps.Count);
    }

    /// <summary>
    /// The same backup restored twice (a restore done again, Instant Recovery and then the restore itself), changes after each. The second time the state
    /// database is from before the generation the first restore made, and the stream's newest change of the database is of that generation: the
    /// destination says that it holds a later identity of the database after everything of the stored one. Found by a review (before the fix: after the
    /// second restore 42 of 45 changes were in no stored message, the consumer passed over 3, no gap; probe log rv/pA.log).
    /// </summary>
    [Fact]
    public async Task The_same_backup_restored_twice_loses_no_change_silently()
    {
        var lab = LabContainer.Require();
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "vm");
        var host = await lab.InspectAsync();
        var image = $"{lab.Name}-snapshot:{rig.Tag}";
        var notes = new StringBuilder();
        void Note(string line) { notes.AppendLine(line); output.WriteLine(line); }
        try
        {
            await rig.CreateStateAsync();
            var db = await rig.CreateDatabaseAsync(Ddl, "t", "tick");
            rig.StartNats();
            await rig.CreateStreamAsync(TimeSpan.FromSeconds(600));
            rig.StartService();
            var made = new List<StreamChecks.Made>();
            async Task WriteAsync(string op, int id, string? v, int n)
            {
                await TestServer.ExecAsync(op switch
                {
                    "c" => $"INSERT dbo.t (id, v, n) VALUES ({id}, N'{v}', {n});",
                    "u" => $"UPDATE dbo.t SET v = N'{v}', n = {n} WHERE id = {id};",
                    _ => $"DELETE dbo.t WHERE id = {id};",
                }, db);
                made.Add(new StreamChecks.Made(op, id, v, n));
            }
            for (var i = 1; i <= 20; i++) await WriteAsync("c", i, $"p0-{i}", i);
            await CaughtUpAsync(rig, db);
            await ReleasedAsync(rig, db, "phase 0");
            await lab.ShutdownAsync(); await lab.CommitAsync(image); await lab.StartAsync();
            await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
            Note($"T0: SQL Server's disks copied to {image}");
            for (var i = 101; i <= 160; i++) await WriteAsync("c", i, $"p1-{i}", i);
            await CaughtUpAsync(rig, db);
            await ReleasedAsync(rig, db, "T0 to T1");

            await lab.KillAsync(); await lab.RunFromAsync(image, host);
            await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
            var first = made.Count;
            for (var i = 201; i <= 230; i++) await WriteAsync("c", i, $"p2-{i}", i);
            await CaughtUpAsync(rig, db);
            var one = await EvaluateAsync(rig, db, made, first, "after the first restore", notes);

            await lab.KillAsync(); await lab.RunFromAsync(image, host);
            await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
            var second = made.Count;
            for (var i = 301; i <= 340; i++) await WriteAsync("c", i, $"p3-{i}", i);
            for (var i = 1; i <= 5; i++) await WriteAsync("u", i, $"p3u-{i}", i + 3000);
            await CaughtUpAsync(rig, db);
            var two = await EvaluateAsync(rig, db, made, second, "after the second restore", notes);

            Assert.True(one is { NotStored: 0, Reused: 0, Diffs: 0, Noticed: 1, Incarnations: 2 }, $"the first restore:\n{notes}");
            Assert.True(two.Diffs == 0 || two.Noticed > 0, $"SECOND RESTORE: changes went missing without a recorded gap:\n{notes}");
            // the gaps are in the state database, which went back, too: the second restore's is the one that is there
            Assert.True(two is { NotStored: 0, Reused: 0, Diffs: 0, Noticed: 1, Incarnations: 3 }, $"the second restore:\n{notes}");
        }
        finally
        {
            await lab.EnsureRunningAsync(image, host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
        }
    }

    /// <summary>
    /// The control of the comparison at every start, with what an ordinary crash leaves: SQL Server killed (no restore) twice under writes, with a transaction
    /// open that changed a captured table, uncaptured writes in flight and heartbeats on. Never taken for a server that went back: no gap, one incarnation,
    /// nothing missing. (The run ends when SQL Server started again, and the next one compares every database.)
    /// </summary>
    [Fact]
    public async Task A_server_that_crashes_under_writes_is_never_taken_for_a_restore()
    {
        var lab = LabContainer.Require();
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "vm");
        var host = await lab.InspectAsync();
        var notes = new StringBuilder();
        try
        {
            await rig.CreateStateAsync();
            var db = await rig.CreateDatabaseAsync(Ddl + " CREATE TABLE dbo.other (id int IDENTITY NOT NULL PRIMARY KEY, pad char(400) NOT NULL DEFAULT 'x');", "t", "tick");
            rig.StartNats();
            await rig.CreateStreamAsync(TimeSpan.FromSeconds(600));
            rig.StartService(("Heartbeat__IntervalSeconds", "1"));
            var made = new List<StreamChecks.Made>();
            async Task WriteAsync(int id, string v) { await TestServer.ExecAsync($"INSERT dbo.t (id, v, n) VALUES ({id}, N'{v}', {id});", db); made.Add(new StreamChecks.Made("c", id, v, id)); }
            for (var i = 1; i <= 20; i++) await WriteAsync(i, $"p0-{i}");
            await CaughtUpAsync(rig, db);
            for (var round = 0; round < 2; round++)
            {
                var open = new Microsoft.Data.SqlClient.SqlConnection(TestServer.ConnectionString(db) + ";Pooling=false");
                await open.OpenAsync();
                await using (var cmd = new Microsoft.Data.SqlClient.SqlCommand($"BEGIN TRAN; INSERT dbo.t (id, v, n) VALUES ({900 + round}, N'open', 1);", open)) await cmd.ExecuteNonQueryAsync();
                using var stop = new CancellationTokenSource();
                var noise = Task.Run(async () =>
                {
                    while (!stop.IsCancellationRequested)
                        try { await TestServer.ExecAsync("INSERT dbo.other DEFAULT VALUES; INSERT dbo.tick DEFAULT VALUES;", db); } catch (Exception) { await Task.Delay(50); }
                });
                for (var i = 1; i <= 15; i++) await WriteAsync(100 * (round + 1) + i, $"r{round}-{i}");
                await Task.Delay(300);
                await lab.KillAsync();
                stop.Cancel();
                await noise;
                try { open.Dispose(); } catch (Exception) { }
                Microsoft.Data.SqlClient.SqlConnection.ClearAllPools();
                await lab.StartAsync();
                await LabContainer.UntilUpAsync([db, rig.State], TimeSpan.FromMinutes(3));
                for (var i = 16; i <= 30; i++) await WriteAsync(100 * (round + 1) + i, $"r{round}-{i}");
                await CaughtUpAsync(rig, db);
            }
            var r = await EvaluateAsync(rig, db, made, 0, "after two crashes", notes);
            Assert.True(r is { Noticed: 0, Incarnations: 1 }, $"A CRASH WAS TAKEN FOR A RESTORE:\n{notes}");
            Assert.True(r is { NotStored: 0, Reused: 0, Diffs: 0, Gaps: 0 }, $"after crashes:\n{notes}");
        }
        finally
        {
            await lab.EnsureRunningAsync($"{lab.Name}-snapshot:none", host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
        }
    }

    /// <summary>
    /// The position is kept elsewhere (<c>State: File</c> on another host) and the service is stopped for the restore. The last transaction it acknowledged
    /// before the restore published nothing (a statement rolled back to a savepoint, then a commit), so the destination's newest change is older than the
    /// position, and the applications write past the position before the service starts. With the same work again (a job run again) the position is a
    /// record of the new log, with the same transaction id and begin; otherwise it is none. Found by a review (before the fix, probe log rv/pV4.log: the
    /// same work again, 10 rows written after the restore were never published and no gap; otherwise 70 were not, the stream faulted with 9003 for ever).
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_position_kept_elsewhere_whose_last_transaction_published_nothing_loses_no_change_silently(bool sameWorkAgain)
    {
        var lab = LabContainer.Require();
        var host = await lab.InspectAsync();
        var image = $"{lab.Name}-snapshot:{Guid.NewGuid().ToString("N")[..8]}";
        var db = await TestServer.CreateDatabaseAsync(Backups.Ddl, "t");
        var notes = new StringBuilder();
        void Note(string line) { notes.AppendLine(line); output.WriteLine(line); }
        var encoder = new LogMiner.Sinks.EventEncoder(new LogMiner.Sinks.EncoderOptions { ServerName = "it" });
        var sink = new LogMiner.Sinks.MemorySink(); // it tells what it holds (ISink.NewestChangesAsync)
        var store = new LogMiner.Pipeline.MemoryCheckpointStore();
        var gaps = new List<LogMiner.Capture.CaptureGap>();
        LogMiner.SqlServer.CaptureEngine? engine = null;
        var ended = new List<string>();
        try
        {
            async Task StartAsync()
            {
                for (var attempt = 1; ; attempt++)
                {
                    var next = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
                    {
                        ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
                        ReleaseInterval = TimeSpan.FromSeconds(1), SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new Recorder(gaps),
                        Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Earliest },
                    }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(20)), encoder, sink, store);
                    try { await next.StartAsync(CancellationToken.None); engine = next; return; }
                    catch (Exception ex) when (attempt < 90 && ex is Microsoft.Data.SqlClient.SqlException or InvalidOperationException) { await next.DisposeAsync(); await Task.Delay(1000); }
                }
            }
            async Task UntilAsync(Func<Task<bool>> done, string what, int seconds)
            {
                var sw = System.Diagnostics.Stopwatch.StartNew();
                while (!await done())
                {
                    if (engine is { Failure.IsFaulted: true } over) { ended.Add(over.Failure.Exception!.InnerException!.Message); await over.DisposeAsync(); engine = null; await StartAsync(); }
                    if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"{what}: not within {seconds} s\n{notes}\n{string.Join("\n", engine?.Captures.Select(c => $"capture {c.Name}: {c.State}, faults {c.ConsecutiveFaults}, {c.Fault}") ?? [])}");
                    await Task.Delay(250);
                }
            }
            async Task<Lsn> NewestAsync() => Lsn.Parse((string)(await ThrowawayLab.ScalarAsync("SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4", db))!);
            async Task CaughtUpAsync(string what) { var newest = await NewestAsync(); await UntilAsync(async () => (await store.LoadAsync(db, CancellationToken.None))?.LastCommitLsn >= newest, what, 120); }
            HashSet<int> Stored() => sink.Snapshot().Select(m => System.Text.Json.JsonDocument.Parse(m.Payload).RootElement)
                .Where(e => e.GetProperty("op").GetString() == "c").Select(e => e.GetProperty("after").GetProperty("id").GetInt32()).ToHashSet();

            for (var i = 1; i <= 10; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await StartAsync();
            await CaughtUpAsync("before T0");
            await lab.ShutdownAsync(); await lab.CommitAsync(image); await lab.StartAsync();
            await LabContainer.UntilUpAsync([db], TimeSpan.FromMinutes(3));
            for (var i = 11; i <= 20; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await CaughtUpAsync("T0 to T1, changes");
            var newestChange = (await store.LoadAsync(db, CancellationToken.None))!.LastCommitLsn;
            // a transaction that commits and publishes nothing: its only statement was rolled back to a savepoint
            await TestServer.ExecAsync("BEGIN TRAN; SAVE TRAN s; INSERT dbo.t (id, v) VALUES (999, 999); ROLLBACK TRAN s; COMMIT;", db);
            await UntilAsync(async () => (await store.LoadAsync(db, CancellationToken.None))!.LastCommitLsn > newestChange, "the position moves to the transaction that published nothing", 30);
            var position = (await store.LoadAsync(db, CancellationToken.None))!;
            Note($"T1: {sink.Count} messages; the newest change committed at {newestChange}; the position is {position.LastCommitLsn} (restart {position.RestartLsn}, held {position.Held}, {position.Incarnation})");
            await engine!.DisposeAsync(); engine = null; // the service is stopped for the restore
            await lab.KillAsync(); await lab.RunFromAsync(image, host);
            await LabContainer.UntilUpAsync([db], TimeSpan.FromMinutes(3));
            var restoredEnd = (await ThrowawayLab.LogAsync(db)).End;
            if (sameWorkAgain)
            {
                // the applications do after the restore what they did before it: the same records at the same positions
                for (var i = 41; i <= 50; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
                await TestServer.ExecAsync("BEGIN TRAN; SAVE TRAN s; INSERT dbo.t (id, v) VALUES (999, 999); ROLLBACK TRAN s; COMMIT;", db);
                for (var i = 51; i <= 100; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            }
            else
                for (var i = 41; i <= 100; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            var grown = (await ThrowawayLab.LogAsync(db)).End;
            Note($"restored to T0: the log ended at {restoredEnd}; 60 rows written, it ends at {grown} (the position {position.LastCommitLsn} is {(grown > position.LastCommitLsn ? "inside it again" : "still beyond it")})");
            await StartAsync();
            await UntilAsync(() => Task.FromResult(Stored().IsSupersetOf(Enumerable.Range(41, 60))), "the 60 rows written after the restore", 120);
            for (var i = 101; i <= 110; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            await UntilAsync(() => Task.FromResult(Stored().IsSupersetOf(Enumerable.Range(101, 10))), "10 rows later", 60);
            var now = (await store.LoadAsync(db, CancellationToken.None))!;
            var messages = sink.Snapshot().Select((m, i) => new StreamMessage((ulong)i + 1, m.Destination, m.MessageId, m.Payload.ToArray())).ToList();
            var consumer = new DocsConsumer();
            consumer.Apply(messages);
            var diffs = TableOracle.Diff(consumer.Rows(db, "dbo.t"), await TableOracle.RowsAsync(db, "dbo.t"));
            var reused = StreamChecks.ReusedIdentities(messages);
            Note($"the position now {now.LastCommitLsn} ({now.Incarnation}); the run ended {ended.Count} time(s): {string.Join(" | ", ended)}");
            Note($"the consumer passed over {consumer.PassedOver.Count}; its copy differs from the table in {diffs.Count} places (e.g. {string.Join("; ", diffs.Take(3))}); ids or positions for two changes: {reused.Count}");
            Note($"gaps recorded: {gaps.Count} {string.Join(" | ", gaps.Select(g => $"{g.Continuity}: {g.Reason}"))}");
            Assert.True(diffs.Count == 0 || gaps.Count > 0, $"changes went missing without a recorded gap:\n{notes}");
            Assert.True(reused.Count == 0, $"ids or positions were published for two different changes:\n{notes}\n{string.Join("\n", reused.Take(3))}");
            Assert.True(LogMiner.Capture.Incarnations.SameDatabase(now.Incarnation, position.Incarnation) && now.Incarnation != position.Incarnation, $"the stream goes on as {now.Incarnation}, it was {position.Incarnation}:\n{notes}");
        }
        finally
        {
            if (engine is not null) await engine.DisposeAsync();
            await lab.EnsureRunningAsync(image, host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A run that outlives SQL Server starting again (killed and started; a restore of the whole server starts it again, too) ends before it reads again, so
    /// that the next run compares every database with the destination before anything is read: SQL Server may have come back from older disks, and a capture
    /// that read on from its position would publish under its identity what the destination may hold of another history. Found with the restore model (a
    /// capture that outlived a restore read on from a position inside the restored log). Every read says when SQL Server started, since a connection the
    /// client opens again by itself (idle connection resiliency) is no new connection.
    /// </summary>
    [Fact]
    public async Task A_run_that_outlives_SQL_Server_starting_again_ends_before_it_reads_again()
    {
        var lab = LabContainer.Require();
        var host = await lab.InspectAsync();
        var db = await TestServer.CreateDatabaseAsync(Backups.Ddl, "t");
        var sink = new LogMiner.Sinks.MemorySink();
        LogMiner.SqlServer.CaptureEngine? engine = null;
        try
        {
            engine = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
            {
                ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
                ReleaseInterval = TimeSpan.FromSeconds(1), SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Earliest },
            }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(20)), new LogMiner.Sinks.EventEncoder(new LogMiner.Sinks.EncoderOptions { ServerName = "it" }),
                sink, new LogMiner.Pipeline.MemoryCheckpointStore());
            await engine.StartAsync(CancellationToken.None);
            HashSet<int> Stored() => sink.Snapshot().Select(m => System.Text.Json.JsonDocument.Parse(m.Payload).RootElement)
                .Where(e => e.GetProperty("op").GetString() == "c").Select(e => e.GetProperty("after").GetProperty("id").GetInt32()).ToHashSet();
            for (var i = 1; i <= 3; i++) await TestServer.ExecAsync($"INSERT dbo.t (id, v) VALUES ({i}, {i});", db);
            for (var i = 0; i < 600 && !Stored().IsSupersetOf([1, 2, 3]); i++) await Task.Delay(100);
            Assert.True(Stored().IsSupersetOf([1, 2, 3]), "the first rows were not published");
            var before = Marks((string)(await ThrowawayLab.ScalarAsync(StartMarksSql))!);
            await lab.KillAsync();
            await lab.StartAsync();
            // the first login SQL Server lets in says already that it started again; tempdb's creation time does not yet (logins and user databases come
            // before tempdb is created anew, and until then it says what master says: the time of the start before)
            var first = await FirstLoginAsync(lab);
            output.WriteLine($"at the first login: SQL Server started at {first.Started} (before: {before.Started}); tempdb created at {first.Tempdb} (before: {before.Tempdb})" +
                             (first.Tempdb == before.Tempdb ? ": still the old one" : ""));
            Assert.True(first.Started != before.Started, "at the first login after SQL Server started again its start time is the one from before: a run that outlived it would read on");
            await LabContainer.UntilUpAsync([db], TimeSpan.FromMinutes(3));
            await TestServer.ExecAsync("INSERT dbo.t (id, v) VALUES (4, 4);", db);
            var sw = System.Diagnostics.Stopwatch.StartNew();
            while (!engine.Failure.IsFaulted && !Stored().Contains(4) && sw.Elapsed < TimeSpan.FromSeconds(120)) await Task.Delay(100);
            var why = engine.Failure.IsFaulted ? engine.Failure.Exception!.InnerException!.Message : "the run goes on";
            output.WriteLine($"after {sw.Elapsed.TotalSeconds:0.0} s: {why}; row 4 published by the run that outlived it: {Stored().Contains(4)}");
            Assert.False(Stored().Contains(4), $"the run that outlived SQL Server starting again read on and published what was written after it ({why})");
            Assert.True(engine.Failure.IsFaulted && why.Contains("SQL Server started again", StringComparison.Ordinal), $"the run did not end: {why}");
        }
        finally
        {
            if (engine is not null) await engine.DisposeAsync();
            await lab.EnsureRunningAsync($"{lab.Name}-snapshot:none", host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
            await TestServer.DropDatabaseAsync(db);
        }
    }

    private readonly record struct StartMarks(string Started, string Tempdb);

    /// <summary>When SQL Server started, as the engine asks it (<see cref="LogMiner.SqlServer.EngineLogReader.ServerStartedSql"/>), and tempdb's creation time.</summary>
    private static readonly string StartMarksSql = $"SET NOCOUNT ON; SELECT CONVERT(varchar(23), {LogMiner.SqlServer.EngineLogReader.ServerStartedSql}, 121) + CHAR(124) + " +
                                                   "CONVERT(varchar(23), (SELECT create_date FROM sys.databases WHERE database_id = 2), 121);";

    private static StartMarks Marks(string line) => line.Trim().Split('|') is [var started, var tempdb] ? new(started, tempdb) : throw new InvalidOperationException($"not start marks: {line}");

    /// <summary>
    /// The start marks at the first login SQL Server lets in, asked inside the container as the sa of its MSSQL_SA_PASSWORD (the port forward to this host
    /// comes up later, after tempdb was created anew).
    /// </summary>
    private static async Task<StartMarks> FirstLoginAsync(LabContainer lab)
    {
        var script = "for i in $(seq 1 1500); do out=$(/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P \"$MSSQL_SA_PASSWORD\" -C -l 1 -b -h -1 -W -Q \"" + StartMarksSql +
                     "\" 2>/dev/null) && [ -n \"$out\" ] && { echo \"$out\"; exit 0; }; sleep 0.02; done; exit 1";
        var printed = await lab.DockerAsync("exec", lab.Name, "bash", "-c", $"echo {Convert.ToBase64String(Encoding.UTF8.GetBytes(script))} | base64 -d | bash");
        return Marks(printed.Split('\n')[^1]);
    }

    private static VerificationReport Verify(IReadOnlyList<StreamMessage> messages)
    {
        var v = new StreamVerifier();
        foreach (var m in messages) v.Add(m.Subject, m.Data, m.Id, m.Seq);
        return v.Report();
    }

    /// <summary>Until the service's saved position covers the newest replicated commit the database has.</summary>
    internal static async Task CaughtUpAsync(ServiceRig rig, string db, int seconds = 120)
    {
        var newest = await ThrowawayLab.ScalarAsync("SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4", db) as string;
        if (newest is null) return;
        var target = Lsn.Parse(newest);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (true)
        {
            rig.KeepRunning();
            byte[]? saved = null;
            try { saved = await ThrowawayLab.ScalarAsync($"SELECT commit_lsn FROM dbo.checkpoints WHERE server_name = N'{rig.ServerName}' AND database_name = N'{db}'", rig.State) as byte[]; }
            catch (Microsoft.Data.SqlClient.SqlException) { } // the table may not be there yet
            if (saved is not null && Lsn.FromBinary(saved) >= target) return;
            if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"the service did not save a position at or beyond {target} within {seconds} s (it is at {(saved is null ? "nothing" : Lsn.FromBinary(saved))})\n{rig.Tail()}");
            await Task.Delay(250);
        }
    }

    /// <summary>
    /// Until SQL Server's oldest unreleased transaction lies beyond everything the database has committed so far: the service released it all. A release
    /// names the transaction of the checkpoint before the newest one (the newest is the bookmark), so a few more transactions (in dbo.tick, captured
    /// too) carry the release past what was written.
    /// </summary>
    internal static async Task<Lsn?> ReleasedAsync(ServiceRig rig, string db, string what, int seconds = 60)
    {
        var newest = Lsn.Parse((string)(await ThrowawayLab.ScalarAsync("SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4", db))!);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        Lsn? oldest;
        while ((oldest = await ThrowawayLab.OldestUnreleasedAsync(db)) is { } o && o <= newest)
        {
            rig.KeepRunning();
            if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"{what}: not released within {seconds} s (oldest unreleased {o}, the newest commit {newest})\n{rig.Tail()}");
            await TestServer.ExecAsync("INSERT dbo.tick DEFAULT VALUES;", db);
            await Task.Delay(700);
        }
        return oldest;
    }
}
