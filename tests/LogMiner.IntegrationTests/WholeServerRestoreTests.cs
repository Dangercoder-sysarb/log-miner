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
            var beforeT1 = made.Count;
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

            // after the restore: less than before it (at or below what was published), then more (beyond it)
            var afterRestore = made.Count;
            for (var i = 201; i <= 230; i++) await WriteAsync("c", i, $"p2-{i}", i);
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
            var diffs = TableOracle.Diff(consumer.Rows(db, "dbo.t"), await TableOracle.RowsAsync(db, "dbo.t"));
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
            Note($"SQL Server's oldest unreleased transaction now {oldest?.ToString() ?? "(none)"}; the service ended {rig.Restarts.Count} time(s) on its own (exit codes {string.Join(", ", rig.Restarts)})");
            Note($"logminer-verify before a load: {(before.Clean ? "clean" : "DIFFERENCES")}; after a load: {(afterLoad.Clean ? "clean" : "DIFFERENCES")}\n{afterLoad.ToText()}");
            foreach (var line in rig.Noteworthy("gap", "restored", "earlier state", "MISSING", "NOT RELEASED", "lost").Take(40)) Note("service: " + line);
            if (reused.Count > 0) Note(string.Join("\n", reused.Take(3)));

            Assert.True(diffs.Count == 0 || gaps.Count > 0, $"changes went missing without a recorded gap:\n{notes}");
            Assert.True(diffs.Count == 0, $"the consumer's copy is not the table, also after the load a gap requested:\n{notes}");
            Assert.True(reused.Count == 0, $"ids or positions were published for two different changes:\n{notes}");
        }
        finally
        {
            await lab.EnsureRunningAsync(image, host);
            await LabContainer.UntilUpAsync(["master"], TimeSpan.FromMinutes(3));
            if (!rollBack) await lab.RemoveUnusedSnapshotsAsync();
        }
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
