using System.Text.Json;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>The heartbeat action query (CaptureEngine, Debezium's heartbeat.action.query) against the lab: what it leaves behind in the databases.</summary>
public sealed class HeartbeatActionQueryTests
{
    private const string Ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL); CREATE TABLE dbo.lm_heartbeat (id int NOT NULL PRIMARY KEY, n int NOT NULL); INSERT dbo.lm_heartbeat VALUES (1, 0);";

    /// <summary>
    /// The action query leaves nothing open for the next database. In one database it stops in the middle of its transaction (a table that is not there:
    /// error 208 ends the statement's scope, not its transaction), in another it takes longer than it may (the command timeout cancels it inside its
    /// transaction). The third database's runs commit all the same, every round, and publish their changes; nothing of logminer's holds the rows of the
    /// first two. Seen from sessions of their own: on logminer's connection an update inside a transaction that never ends looks done. Found by a review:
    /// the transaction stayed open on the reused connection, every later database's statement ran inside it, and nothing of theirs ever committed.
    /// </summary>
    [Fact]
    public async Task An_action_query_that_fails_or_times_out_leaves_nothing_open()
    {
        var fails = await TestServer.CreateDatabaseAsync(Ddl, "t", "lm_heartbeat"); // no dbo.lm_heartbeat_log
        var slow = await TestServer.CreateDatabaseAsync(Ddl + " CREATE TABLE dbo.lm_heartbeat_log (n int NOT NULL); INSERT dbo.lm_heartbeat_log VALUES (0); CREATE TABLE dbo.slow (x int NULL);", "t", "lm_heartbeat");
        var fine = await TestServer.CreateDatabaseAsync(Ddl + " CREATE TABLE dbo.lm_heartbeat_log (n int NOT NULL); INSERT dbo.lm_heartbeat_log VALUES (0);", "t", "lm_heartbeat");
        try
        {
            const string query = "BEGIN TRAN; UPDATE dbo.lm_heartbeat SET n = n + 1 WHERE id = 1; IF OBJECT_ID(N'dbo.slow') IS NOT NULL WAITFOR DELAY '00:00:03'; " +
                                 "UPDATE dbo.lm_heartbeat_log SET n = n + 1; COMMIT;";
            var sink = new MemorySink();
            var engine = new CaptureEngine(new CaptureOptions
            {
                ConnectionString = TestServer.ConnectionString(), DatabaseFilter = d => d == fails || d == slow || d == fine, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
                ReleaseLog = false, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                Settings = new CaptureSettings { StartPosition = StartPosition.Earliest },
                HeartbeatActionQuery = query, HeartbeatActionInterval = TimeSpan.FromSeconds(1), HeartbeatActionTimeout = TimeSpan.FromSeconds(1),
            }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, new MemoryCheckpointStore());
            await engine.StartAsync(CancellationToken.None);
            try
            {
                await Task.Delay(9000); // a few rounds: the slow one takes its timeout (1 s) in each
                // committed, read by a session of its own (that does not wait long for a lock: one held by a transaction that never ends would be an error)
                var committed = await ScalarAsync(fine, "SELECT n FROM dbo.lm_heartbeat_log;");
                Assert.True(committed >= 4, $"{committed} runs of the action query committed in {fine}");
                var published = sink.Snapshot().Count(m => m.Destination == $"cdc.it.{fine}.dbo.lm_heartbeat" && JsonDocument.Parse(m.Payload).RootElement.GetProperty("op").GetString() == "u");
                Assert.True(published >= 3, $"{published} updates of {fine}'s heartbeat table published");
                Assert.True(engine.HeartbeatActionFailures >= 4, $"{engine.HeartbeatActionFailures} failures counted ({engine.HeartbeatActionError})");
                // nothing of logminer's holds the rows of the two that failed: whatever their statements did was undone
                foreach (var db in new[] { fails, slow }) Assert.Equal(0, await ScalarAsync(db, "SELECT n FROM dbo.lm_heartbeat WHERE id = 1;"));
                Assert.Equal(0, await ScalarAsync(slow, "SELECT n FROM dbo.lm_heartbeat_log;"));
            }
            finally { await engine.DisposeAsync(); }
        }
        finally
        {
            foreach (var db in new[] { fails, slow, fine }) await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>Read committed, by a session of its own that waits for a lock 3 s at most (error 1222 after that).</summary>
    private static async Task<int> ScalarAsync(string db, string sql)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand("SET LOCK_TIMEOUT 3000; " + sql, conn);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }
}
