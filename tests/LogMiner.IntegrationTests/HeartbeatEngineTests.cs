using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using LogMiner.Capture;
using LogMiner.Nats;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// Heartbeats from the real engine into a real JetStream stream: every database sends them, quiet ones too, and what they say is true of the stream
/// they are in; a faulted database goes silent; the action query makes quiet databases change; the spool passes them on or refuses them. Skipped
/// (passes trivially) without a nats-server.
/// </summary>
#pragma warning disable CA1001
public sealed class HeartbeatEngineTests : IAsyncLifetime
{
    private static readonly string? Exe = Executables.NatsServer;
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "lm-hb-" + Guid.NewGuid().ToString("N"));
    private readonly int _port = FreePort();
    private readonly List<string> _databases = [];
    private Process? _server;

    private static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private string Url => $"nats://127.0.0.1:{_port}";

    public async Task InitializeAsync()
    {
        if (Exe is null) return;
        Directory.CreateDirectory(_dir);
        _server = Process.Start(new ProcessStartInfo(Exe, $"-a 127.0.0.1 -p {_port} -js -sd \"{_dir}\"") { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true })!;
        _server.BeginErrorReadLine(); _server.BeginOutputReadLine();
        for (var i = 0; i < 200; i++)
        {
            try { using var c = new TcpClient(); await c.ConnectAsync(IPAddress.Loopback, _port); return; }
            catch (SocketException) { await Task.Delay(25); }
        }
        throw new TimeoutException("nats-server did not start");
    }

    public async Task DisposeAsync()
    {
        if (_server is not null) { _server.Kill(); await _server.WaitForExitAsync(); _server.Dispose(); }
        foreach (var db in _databases) await TestServer.DropDatabaseAsync(db);
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private async Task<string> DatabaseAsync(string ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", params string[] tables)
    {
        var db = await TestServer.CreateDatabaseAsync(ddl, tables.Length == 0 ? ["t"] : tables);
        _databases.Add(db);
        return db;
    }

    private JetStreamSink Sink() => new(new JetStreamSinkOptions { Url = Url, StreamName = "HB", AckTimeout = TimeSpan.FromSeconds(5) });

    private static CaptureEngine Engine(ISet<string> databases, ISink sink, ICheckpointStore store, TimeSpan heartbeats, long maxBufferedBytes = 1L << 30, string? actionQuery = null) => new(new CaptureOptions
    {
        ConnectionString = TestServer.ConnectionString(), DatabaseFilter = databases.Contains, Workers = 2, CheckpointInterval = TimeSpan.FromMilliseconds(100), ReleaseInterval = TimeSpan.FromSeconds(1),
        // no sweep: a quiet database is read because its heartbeat is due
        SweepInterval = TimeSpan.FromHours(1), HoldCheckInterval = TimeSpan.FromHours(1),
        Settings = new CaptureSettings { StartPosition = StartPosition.Earliest, HeartbeatInterval = heartbeats, MaxBufferedBytes = maxBufferedBytes },
        HeartbeatActionQuery = actionQuery, HeartbeatActionInterval = heartbeats, HeartbeatActionTimeout = TimeSpan.FromSeconds(5),
    }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);

    private sealed record Stored(ulong Seq, string Subject, string Headers, JsonElement Body)
    {
        public string Op => Body.GetProperty("op").GetString()!;
        public string Db => Body.GetProperty("source").GetProperty("db").GetString()!;
        public Lsn Lsn => Lsn.Parse(Body.GetProperty("source").GetProperty(Op == "h" ? "lsn" : "commit_lsn").GetString()!);
    }

    /// <summary>Everything the stream holds, in its order.</summary>
    private async Task<List<Stored>> StoredAsync()
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 });
        var stream = await new NatsJSContext(nats).GetStreamAsync("HB");
        var list = new List<Stored>();
        for (var seq = stream.Info.State.FirstSeq; seq <= stream.Info.State.LastSeq && stream.Info.State.Messages > 0; seq++)
        {
            StreamMsgGetResponse got;
            try { got = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }); }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404) { continue; } // rolled up
            list.Add(new Stored(seq, got.Message.Subject, Encoding.UTF8.GetString(Convert.FromBase64String(got.Message.Hdrs!)), JsonDocument.Parse(got.Message.Data.ToArray()).RootElement.Clone()));
        }
        return list;
    }

    private static async Task UntilAsync(Func<Task<bool>> condition, string what, int seconds = 30)
    {
        var sw = Stopwatch.StartNew();
        while (!await condition())
        {
            if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"{what} (after {seconds} s)");
            await Task.Delay(100);
        }
    }

    /// <summary>
    /// Two databases, one written to and one quiet, with no sweep: both send heartbeats every interval, on their own subjects. Every heartbeat of a
    /// database comes after every change of it committed at or before its lsn, before every later one, and names the newest of those changes. The stream
    /// keeps every heartbeat here (it does not allow roll-ups).
    /// </summary>
    [Fact]
    public async Task Every_database_sends_heartbeats_and_what_they_say_is_true()
    {
        if (Exe is null) return;
        var (busy, quiet) = (await DatabaseAsync(), await DatabaseAsync());
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            await new NatsJSContext(nats).CreateStreamAsync(new StreamConfig("HB", ["cdc.>"]));
        var started = DateTimeOffset.UtcNow;
        await using var sink = Sink();
        var engine = Engine(new HashSet<string> { busy, quiet }, sink, new MemoryCheckpointStore(), TimeSpan.FromMilliseconds(400));
        await engine.StartAsync(CancellationToken.None);
        var completed = new List<DateTimeOffset>(); // when each transaction's commit had returned (the engine's clock: the same process)
        for (var i = 1; i <= 12; i++)
        {
            await TestServer.ExecAsync(i % 4 == 0 ? $"UPDATE dbo.t SET v = -v WHERE id = {i - 1}" : $"INSERT dbo.t VALUES ({i}, {i})", busy);
            completed.Add(DateTimeOffset.UtcNow);
            await Task.Delay(150);
        }
        await TestServer.ExecAsync("BEGIN TRAN; INSERT dbo.t VALUES (100, 1); INSERT dbo.t VALUES (101, 1); DELETE dbo.t WHERE id = 1; COMMIT;", busy);
        completed.Add(DateTimeOffset.UtcNow);
        // the last commit may stay the last record that is read: the heartbeat's lsn is then that commit's
        await UntilAsync(async () => (await StoredAsync()).Count(m => m.Op != "h" && m.Db == busy) == 15
            && (await StoredAsync()).Any(m => m.Op == "h" && m.Db == busy && m.Lsn >= engine.Captures.Single(c => c.Name == busy).AcknowledgedCommit), "a heartbeat after the last change");
        await Task.Delay(1500);
        await engine.DisposeAsync();

        var stored = await StoredAsync();
        foreach (var db in new[] { busy, quiet })
        {
            var of = stored.Where(m => m.Db == db).ToList();
            var beats = of.Where(m => m.Op == "h").ToList();
            var changes = of.Where(m => m.Op != "h").ToList();
            Assert.True(beats.Count >= 4, $"{db}: {beats.Count} heartbeats");
            Assert.Equal(db == busy ? 15 : 0, changes.Count); // 9 inserts, 3 updates, a transaction of 3
            Assert.Equal(beats.Count, engine.Captures.Single(c => c.Name == db).HeartbeatsSent);
            Assert.Equal(changes.Count, engine.Captures.Single(c => c.Name == db).EventsPublished);
            foreach (var h in beats)
            {
                Assert.Equal($"cdc.it.{db}._heartbeat", h.Subject);
                Assert.Contains($"lm-db: {db}\r\n", h.Headers, StringComparison.Ordinal);
                Assert.Contains("lm-op: h\r\n", h.Headers, StringComparison.Ordinal);
                Assert.DoesNotContain("lm-commit-lsn", h.Headers, StringComparison.Ordinal);
                Assert.DoesNotContain("Nats-Rollup", h.Headers, StringComparison.Ordinal);
                var through = h.Lsn;
                var before = changes.Where(c => c.Seq < h.Seq).ToList();
                Assert.All(changes.Where(c => c.Lsn <= through), c => Assert.True(c.Seq < h.Seq, $"{db}: the change at {c.Lsn} comes after the heartbeat that says the log was read through {through}"));
                Assert.All(changes.Where(c => c.Seq > h.Seq), c => Assert.True(c.Lsn > through, $"{db}: the change at {c.Lsn} comes after the heartbeat at {through}"));
                var last = h.Body.GetProperty("heartbeat").GetProperty("last_commit_lsn");
                if (before.Count == 0) Assert.Equal(JsonValueKind.Null, last.ValueKind);
                else Assert.Equal(before.Max(c => c.Lsn).ToString(), last.GetString());
                Assert.Equal(400, h.Body.GetProperty("heartbeat").GetProperty("interval_ms").GetInt64());
                var readAt = DateTimeOffset.Parse(h.Body.GetProperty("heartbeat").GetProperty("read_at").GetString()!, System.Globalization.CultureInfo.InvariantCulture);
                Assert.InRange(readAt, started.AddSeconds(-1), DateTimeOffset.UtcNow);
                // a transaction whose commit had completed before read_at (truncated to the millisecond: earlier, if anything) is at or before the lsn
                if (db != busy) continue;
                for (var t = 0; t < completed.Count; t++)
                {
                    var commit = changes[Math.Min(t, 12)].Lsn; // twelve transactions of one change, then one of three
                    Assert.True(completed[t] >= readAt || through >= commit,
                        $"the commit {commit} had completed at {completed[t]:O}, before the read that began at {readAt:O}, but the heartbeat says it read through {through} only");
                }
            }
            // in order, one id each, and one per interval at most (measured by the stopwatch, stamped by the wall clock: a little of its resolution)
            var times = beats.Select(h => h.Body.GetProperty("ts_ms").GetInt64()).ToList();
            Assert.Equal(times.Order(), times);
            Assert.All(times.Zip(times.Skip(1)), p => Assert.True(p.Second - p.First >= 370, $"{db}: heartbeats {p.Second - p.First} ms apart"));
        }
    }

    /// <summary>A database whose stream faults (a transaction larger than it may buffer) sends no heartbeat any more, however often it is tried again; the
    /// other goes on.</summary>
    [Fact]
    public async Task A_faulted_database_goes_silent()
    {
        if (Exe is null) return;
        var (stuck, fine) = (await DatabaseAsync(), await DatabaseAsync());
        await using var sink = Sink();
        var engine = Engine(new HashSet<string> { stuck, fine }, sink, new MemoryCheckpointStore(), TimeSpan.FromMilliseconds(300), maxBufferedBytes: 4000);
        await engine.StartAsync(CancellationToken.None);
        DatabaseCapture Of(string db) => engine.Captures.Single(c => c.Name == db);
        await UntilAsync(() => Task.FromResult(Of(stuck).HeartbeatsSent > 0 && Of(fine).HeartbeatsSent > 0), "both send heartbeats");
        await TestServer.ExecAsync("INSERT dbo.t SELECT TOP (200) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 1 FROM sys.all_objects;", stuck);
        await UntilAsync(() => Task.FromResult(Of(stuck).State == CaptureState.Faulted), "the stream faults");
        var (sent, at) = (Of(stuck).HeartbeatsSent, Of(fine).HeartbeatsSent);
        for (var i = 0; i < 10; i++) { await TestServer.ExecAsync($"INSERT dbo.t VALUES ({i}, {i})", fine); await Task.Delay(300); }
        Assert.Equal(sent, Of(stuck).HeartbeatsSent);
        Assert.True(Of(fine).HeartbeatsSent >= at + 5, $"{Of(fine).HeartbeatsSent - at} heartbeats of the other database meanwhile");
        Assert.True(DateTimeOffset.UtcNow - Of(stuck).LastHeartbeatAt > TimeSpan.FromMilliseconds(3 * 300), "the faulted database's last heartbeat is old: stale");
        Assert.Contains("buffered", Of(stuck).Fault, StringComparison.Ordinal);
        Assert.Equal(0, Of(fine).HeartbeatFailures + Of(stuck).HeartbeatFailures);
        await engine.DisposeAsync();
        var beats = (await StoredAsync()).Where(m => m.Op == "h").ToList();
        Assert.Equal(new[] { $"cdc.it.{fine}._heartbeat", $"cdc.it.{stuck}._heartbeat" }.Order(), beats.Select(b => b.Subject).Order()); // rolled up: the newest of each
    }

    /// <summary>The action query writes a CDC-enabled table in every captured database once per interval, so quiet ones have changes, too; where it fails
    /// (no such table), that is counted and nothing else happens.</summary>
    [Fact]
    public async Task The_action_query_makes_quiet_databases_change()
    {
        if (Exe is null) return;
        const string ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL); CREATE TABLE dbo.lm_heartbeat (id int NOT NULL PRIMARY KEY, beat datetime2 NULL); INSERT dbo.lm_heartbeat VALUES (1, NULL);";
        var (a, b, without) = (await DatabaseAsync(ddl, "t", "lm_heartbeat"), await DatabaseAsync(ddl, "t", "lm_heartbeat"), await DatabaseAsync());
        await using var sink = Sink();
        var engine = Engine(new HashSet<string> { a, b, without }, sink, new MemoryCheckpointStore(), TimeSpan.FromSeconds(1), actionQuery: "UPDATE dbo.lm_heartbeat SET beat = SYSUTCDATETIME() WHERE id = 1;");
        await engine.StartAsync(CancellationToken.None);
        async Task<int> UpdatesAsync(string db) => (await StoredAsync()).Count(m => m.Db == db && m.Op == "u" && m.Subject == $"cdc.it.{db}.dbo.lm_heartbeat");
        await UntilAsync(async () => await UpdatesAsync(a) >= 3 && await UpdatesAsync(b) >= 3, "updates of the heartbeat table in both databases");
        Assert.True(engine.HeartbeatActionFailures > 0, "the database without the table");
        Assert.Contains(without, engine.HeartbeatActionError, StringComparison.Ordinal);
        Assert.Contains("lm_heartbeat", engine.HeartbeatActionError, StringComparison.Ordinal);
        Assert.True(engine.HeartbeatActionRuns >= 9, $"{engine.HeartbeatActionRuns} runs");
        Assert.All(engine.Captures, c => Assert.NotEqual(CaptureState.Faulted, c.State));
        Assert.False(engine.Failure.IsCompleted);
        await engine.DisposeAsync();
    }

    /// <summary>Behind a spool: with AckOn=Delivered heartbeats go to the destination directly (never into the spool); with AckOn=Spooled the spool refuses
    /// them (the service does not send them then), they are counted as failed, and the data goes on.</summary>
    [Theory]
    [InlineData(SpoolAck.Delivered)]
    [InlineData(SpoolAck.Spooled)]
    public async Task Behind_a_spool(SpoolAck ack)
    {
        if (Exe is null) return;
        var db = await DatabaseAsync();
        await using var spool = new SpoolSink(Sink(), new SpoolOptions { Directory = Path.Combine(_dir, "spool"), AckOn = ack });
        var engine = Engine(new HashSet<string> { db }, spool, new MemoryCheckpointStore(), TimeSpan.FromMilliseconds(300));
        await engine.StartAsync(CancellationToken.None);
        for (var i = 1; i <= 5; i++) { await TestServer.ExecAsync($"INSERT dbo.t VALUES ({i}, {i})", db); await Task.Delay(200); }
        var c = engine.Captures.Single();
        await UntilAsync(async () => (await StoredAsync()).Count(m => m.Op == "c") == 5 && (ack == SpoolAck.Spooled ? c.HeartbeatFailures >= 3 : c.HeartbeatsSent >= 3), "the changes, and heartbeats sent or refused");
        await engine.DisposeAsync();
        var stored = await StoredAsync();
        Assert.Equal(5, spool.LastSeq); // only the changes went into the spool
        if (ack == SpoolAck.Delivered)
        {
            Assert.Equal(0, c.HeartbeatFailures);
            Assert.Equal(1, stored.Count(m => m.Op == "h")); // rolled up
        }
        else
        {
            Assert.Equal(0, c.HeartbeatsSent);
            Assert.Contains("AckOn=Spooled", c.HeartbeatError, StringComparison.Ordinal);
            Assert.DoesNotContain(stored, m => m.Op == "h");
        }
    }
}
