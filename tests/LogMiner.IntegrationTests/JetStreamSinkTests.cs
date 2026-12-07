using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Hegel;
using Hegel.Xunit;
using LogMiner.Nats;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using LogMiner.Tests;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>The JetStream sink against a real server that is stopped, restarted, purged and lied about. Skipped (passes trivially) when no
/// nats-server is found (LOGMINER_NATS_SERVER, or ~/tools/nats-server).</summary>
#pragma warning disable CA1001
public sealed class JetStreamSinkTests(ITestOutputHelper output) : IDisposable
{
    private static readonly string? Exe = Executables.NatsServer;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "lm-nats-" + Guid.NewGuid().ToString("N"));
    private readonly int _port = FreePort();
    private readonly int _monitor = FreePort();
    private Process? _server;
    private string _login = ""; // user:password@ of the test's own connections, when the server has users

    private static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private string Url => $"nats://{_login}127.0.0.1:{_port}";

    /// <param name="settings">More of the server's configuration (users and their permissions), or null: none.</param>
    private async Task StartServerAsync(string? settings = null)
    {
        Directory.CreateDirectory(_dir);
        var arguments = $"-a 127.0.0.1 -p {_port} -m {_monitor} -js -sd \"{_dir}\"";
        if (settings is not null)
        {
            var conf = Path.Combine(_dir, "nats.conf");
            await File.WriteAllTextAsync(conf, $"listen: \"127.0.0.1:{_port}\"\nhttp: \"127.0.0.1:{_monitor}\"\njetstream {{ store_dir: \"{_dir.Replace('\\', '/')}\" }}\n{settings}\n");
            arguments = $"-c \"{conf}\"";
        }
        _server = Process.Start(new ProcessStartInfo(Exe!, arguments) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true })!;
        _server.BeginErrorReadLine(); _server.BeginOutputReadLine();
        for (var i = 0; i < 200; i++)
        {
            try { using var c = new TcpClient(); await c.ConnectAsync(IPAddress.Loopback, _port); return; }
            catch (SocketException) { await Task.Delay(25); }
        }
        throw new TimeoutException("nats-server did not start");
    }

    private void StopServer()
    {
        _server!.Kill();
        _server.WaitForExit();
        _server.Dispose();
        _server = null;
    }

    public void Dispose()
    {
        if (_server is not null) StopServer();
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private JetStreamSink Sink(double ackTimeout = 2, double duplicateWindow = 120, bool allowRollup = false) =>
        new(new JetStreamSinkOptions { Url = Url, StreamName = "T", AckTimeout = TimeSpan.FromSeconds(ackTimeout), DuplicateWindow = TimeSpan.FromSeconds(duplicateWindow), AllowRollup = allowRollup });

    private static SinkMessage Msg(string id, string key = "db", string? payload = null) => new() { Database = key, Destination = "cdc.s." + new string(key.Where(char.IsAsciiLetterOrDigit).ToArray()), Key = key, MessageId = id, Payload = Encoding.UTF8.GetBytes(payload ?? id) };

    /// <summary>A heartbeat of the database: on a subject of its own (a roll-up purges the rest of its subject).</summary>
    private static SinkMessage Beat(string id, string key = "db", string? destination = null) => new()
    {
        Database = key, Kind = SinkMessageKind.Heartbeat, Destination = destination ?? "cdc.s." + new string(key.Where(char.IsAsciiLetterOrDigit).ToArray()) + "._heartbeat", Key = key,
        MessageId = id, Payload = Encoding.UTF8.GetBytes(id),
    };

    private static async Task SendAsync(JetStreamSink sink, params SinkMessage[] messages) => await (await sink.SendAsync(messages, CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(20));

    /// <summary>Until it works, as the pipeline does: whatever failed is sent again, in order.</summary>
    private static async Task SendUntilAsync(JetStreamSink sink, params SinkMessage[] messages)
    {
        for (var i = 0; ; i++)
        {
            try { await SendAsync(sink, messages); return; }
            catch (Exception) when (i < 200) { await Task.Delay(50); }
        }
    }

    /// <summary>Connections of sinks the server has now.</summary>
    private async Task<int> SinkConnectionsAsync()
    {
        using var http = new HttpClient();
        using var doc = System.Text.Json.JsonDocument.Parse(await http.GetStringAsync(new Uri($"http://127.0.0.1:{_monitor}/connz")));
        return doc.RootElement.GetProperty("connections").EnumerateArray().Count(c => c.TryGetProperty("name", out var n) && n.GetString()!.StartsWith("logminer@", StringComparison.Ordinal));
    }

    private async Task<List<string>> HeadersAsync(string name)
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var stream = await new NatsJSContext(nats).GetStreamAsync("T");
        var list = new List<string>();
        for (var seq = stream.Info.State.FirstSeq; seq <= stream.Info.State.LastSeq; seq++)
        {
            var headers = Encoding.UTF8.GetString(Convert.FromBase64String((await stream.GetAsync(new StreamMsgGetRequest { Seq = seq })).Message.Hdrs!));
            list.Add(headers.Split("\r\n").First(h => h.StartsWith(name + ": ", StringComparison.Ordinal))[(name.Length + 2)..]);
        }
        return list;
    }

    private async Task<List<(string Id, string Data)>> StoredAsync() => (await StoredWithHeadersAsync()).Select(m => (m.Id, m.Data)).ToList();

    /// <summary>What the stream holds, in its order (what a roll-up or a delete removed is not there).</summary>
    private async Task<List<(string Id, string Data, string Headers)>> StoredWithHeadersAsync()
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 });
        var stream = await new NatsJSContext(nats).GetStreamAsync("T");
        var list = new List<(string, string, string)>();
        for (var seq = stream.Info.State.FirstSeq; seq <= stream.Info.State.LastSeq && stream.Info.State.Messages > 0; seq++)
        {
            StreamMsgGetResponse got;
            try { got = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }); }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404) { continue; }
            var headers = Encoding.UTF8.GetString(Convert.FromBase64String(got.Message.Hdrs!));
            list.Add((headers.Split("\r\n").First(h => h.StartsWith("Nats-Msg-Id: ", StringComparison.Ordinal))["Nats-Msg-Id: ".Length..], Encoding.UTF8.GetString(got.Message.Data.ToArray()), headers));
        }
        return list;
    }

    [Fact]
    public async Task Stores_in_order_once_and_audits()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, [.. Enumerable.Range(0, 50).Select(i => Msg($"m{i}", "db" + i % 3))]);
        await SendAsync(sink, [.. Enumerable.Range(40, 20).Select(i => Msg($"m{i}", "db" + i % 3))]);
        Assert.Equal(10, sink.Duplicates);
        var stored = await StoredAsync();
        for (var k = 0; k < 3; k++) Assert.Equal(Enumerable.Range(0, 60).Where(i => i % 3 == k).Select(i => "m" + i), stored.Where(s => int.Parse(s.Id[1..], System.Globalization.CultureInfo.InvariantCulture) % 3 == k).Select(s => s.Id));
        Assert.Empty(await sink.AuditAsync(["db0", "db1", "db2", "never seen"], CancellationToken.None));
    }

    /// <summary>The server goes away between two messages of a call. What was on its way must not turn up after it is back, behind newer
    /// messages and beyond the duplicate window.</summary>
    [Fact]
    public async Task What_was_not_acknowledged_in_time_is_not_sent_later()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 0.5, duplicateWindow: 1);
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"));
        StopServer();
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b", payload: "stale"), Msg("c")));
        for (var i = 0; i < 5; i++) await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b", payload: "stale")));
        await Task.Delay(1500); // the duplicate window passes
        await StartServerAsync();
        await SendUntilAsync(sink, Msg("b", payload: "fresh"), Msg("c", payload: "fresh"), Msg("d"));
        await Task.Delay(500);
        Assert.Equal([("a", "a"), ("b", "fresh"), ("c", "fresh"), ("d", "d")], await StoredAsync());
        Assert.True(sink.Health.Healthy);
        Assert.True(sink.Connections >= 2);
        await Task.Delay(3000); // a connection that was only left alone would have come back by itself, with whatever it still had to send
        Assert.Equal(1, await SinkConnectionsAsync());
    }

    /// <summary>Anything may answer on the reply subject: only the stream's own acknowledgement counts, and nothing else does harm.</summary>
    [Theory]
    [InlineData("{}")]
    [InlineData("{\"ok\":true}")]
    [InlineData("[]")]
    [InlineData("1")]
    [InlineData("\"x\"")]
    [InlineData("")]
    [InlineData("+ACK")]
    [InlineData("null")]
    [InlineData("{\"stream\":\"OTHER\",\"seq\":7}")]
    [InlineData("{\"stream\":\"T\",\"seq\":0}")]
    [InlineData("{\"stream\":\"T\"}")]
    [InlineData("{\"stream\":\"T\",\"seq\":\"7\",\"duplicate\":\"yes\"}")]
    public async Task Only_the_streams_acknowledgement_counts(string answer)
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 0.7);
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("first"));
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        await new NatsJSContext(nats).DeleteStreamAsync("T");
        using var stop = new CancellationTokenSource();
        var responder = Task.Run(async () =>
        {
            try { await foreach (var m in nats.SubscribeAsync<byte[]>("cdc.>", cancellationToken: stop.Token)) await m.ReplyAsync(Encoding.UTF8.GetBytes(answer)); }
            catch (OperationCanceledException) { }
        });
        await Task.Delay(200);
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("second")));
        await stop.CancelAsync();
        await responder;
        Assert.NotNull(await AuditOrErrorAsync(sink));
        try { await new NatsJSContext(nats).CreateStreamAsync(new StreamConfig("T", ["cdc.>"])); }
        catch (NatsJSApiException) { } // the sink was faster
        // another stream: this sink is done with, and the next one is told by the receipt
        for (var i = 0; i < 200 && !sink.Health.Failed; i++) await Task.Delay(50);
        Assert.Contains("deleted and created again", await AuditOrErrorAsync(sink), StringComparison.Ordinal);
        await using var next = Sink();
        await next.StartAsync(CancellationToken.None);
        Assert.Equal(ReceiptState.OtherDestination, (await next.VerifyAsync(new Dictionary<string, string> { ["db"] = sink.ReceiptOf("db")! }, CancellationToken.None))["db"]);
        await SendUntilAsync(next, Msg("second"), Msg("third"));
        Assert.Equal(["second", "third"], (await StoredAsync()).Select(s => s.Id));
    }

    /// <summary>A subscriber that answers, too (perhaps first), does not keep the stream's acknowledgement from counting.</summary>
    [Fact]
    public async Task Somebody_else_answering_does_no_harm()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 3);
        await sink.StartAsync(CancellationToken.None);
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        using var stop = new CancellationTokenSource();
        var responder = Task.Run(async () =>
        {
            try { await foreach (var m in nats.SubscribeAsync<byte[]>("cdc.>", cancellationToken: stop.Token)) await m.ReplyAsync("+ACK"u8.ToArray()); }
            catch (OperationCanceledException) { }
        });
        await Task.Delay(200);
        await SendAsync(sink, [.. Enumerable.Range(0, 30).Select(i => Msg("m" + i))]);
        await stop.CancelAsync();
        await responder;
        Assert.Equal(Enumerable.Range(0, 30).Select(i => "m" + i), (await StoredAsync()).Select(s => s.Id));
        Assert.Equal(1, sink.Connections);
    }

    private static async Task<string?> AuditOrErrorAsync(JetStreamSink sink)
    {
        try { return (await sink.AuditAsync(["db"], CancellationToken.None)).Values.FirstOrDefault(); }
        catch (NatsException ex) { return ex.Message; }
    }

    [Fact]
    public async Task An_audit_notices_what_the_stream_no_longer_has()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"), Msg("b"));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        await (await new NatsJSContext(nats).GetStreamAsync("T")).PurgeAsync(new StreamPurgeRequest());
        Assert.Contains("does not hold", (await sink.AuditAsync(["db", "other"], CancellationToken.None))["db"], StringComparison.Ordinal);
        await SendAsync(sink, Msg("c"));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>An audit while acknowledgements come in: what was acknowledged is taken before the stream is read, so one that comes in between is not taken
    /// for a message the stream lost. Found in the logs of service runs ("the stream ends at 20, but acknowledged 21"): a false CRITICAL that held back
    /// every release.</summary>
    [Fact]
    public async Task An_audit_while_acknowledgements_come_in_finds_nothing_missing()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        var databases = Enumerable.Range(0, 8).Select(i => $"db{i}").ToArray();
        using var stop = new CancellationTokenSource();
        var sending = databases.Select(db => Task.Run(async () =>
        {
            for (var i = 0; !stop.IsCancellationRequested; i++) await SendAsync(sink, Msg($"{db}-{i}", db));
        })).ToArray();
        var (problems, audits) = (new List<string>(), 0);
        for (var sw = Stopwatch.StartNew(); sw.Elapsed < TimeSpan.FromSeconds(5); audits++)
            foreach (var (db, why) in await sink.AuditAsync(databases, CancellationToken.None)) problems.Add($"{db}: {why}");
        await stop.CancelAsync();
        await Task.WhenAll(sending);
        output.WriteLine($"{audits} audits while {databases.Length} databases were sent to; {problems.Count} problem(s), e.g. {problems.FirstOrDefault()}");
        Assert.True(problems.Count == 0, $"{problems.Count} problem(s) in {audits} audits, e.g. {problems.FirstOrDefault()}");
    }

    /// <summary>A heartbeat is acknowledged like any message but is no message of its stream (ISink): the receipt, and what the audit looks for,
    /// stay with the newest change, so a heartbeat the stream does not keep is not missing.</summary>
    [Fact]
    public async Task A_heartbeat_is_no_receipt()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"), Msg("b"));
        var receipt = sink.ReceiptOf("db");
        Assert.EndsWith("|2|b", receipt, StringComparison.Ordinal);
        await SendAsync(sink, Beat("beat"));
        Assert.Equal(receipt, sink.ReceiptOf("db"));
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        await (await new NatsJSContext(nats).GetStreamAsync("T")).DeleteMessageAsync(new StreamMsgDeleteRequest { Seq = 3 });
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>Heartbeats of two databases interleaved with their data, on subjects of their own: a stream it creates with AllowRollup allows roll-ups, so
    /// it keeps the newest heartbeat of each subject and every data message; receipts are those of the newest changes, and the audit is clean.</summary>
    [Fact]
    public async Task Heartbeats_are_rolled_up_and_receipts_and_the_audit_stay_with_the_data()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(allowRollup: true);
        await sink.StartAsync(CancellationToken.None);
        Assert.Null(sink.HeartbeatRetention);
        for (var i = 0; i < 5; i++)
        {
            await SendAsync(sink, Msg($"a{i}", "db1"));
            await SendAsync(sink, Beat($"hb-a{i}", "db1"));
            await SendAsync(sink, Msg($"b{i}", "db2"), Msg($"b{i}x", "db2"));
            await SendAsync(sink, Beat($"hb-b{i}", "db2"));
        }
        var stored = await StoredWithHeadersAsync();
        Assert.Equal([.. Enumerable.Range(0, 4).SelectMany(i => new[] { $"a{i}", $"b{i}", $"b{i}x" }), "a4", "hb-a4", "b4", "b4x", "hb-b4"], stored.Select(s => s.Id));
        Assert.All(stored.Where(s => s.Id.StartsWith("hb-", StringComparison.Ordinal)), s => Assert.Contains("Nats-Rollup: sub\r\n", s.Headers, StringComparison.Ordinal));
        Assert.All(stored.Where(s => !s.Id.StartsWith("hb-", StringComparison.Ordinal)), s => Assert.DoesNotContain("Nats-Rollup", s.Headers, StringComparison.Ordinal));
        Assert.EndsWith("|a4", sink.ReceiptOf("db1"), StringComparison.Ordinal);
        Assert.EndsWith("|b4x", sink.ReceiptOf("db2"), StringComparison.Ordinal);
        Assert.Empty(await sink.AuditAsync(["db1", "db2"], CancellationToken.None));
        // and another process that is shown the receipts finds them
        await using var next = Sink(allowRollup: true);
        await next.StartAsync(CancellationToken.None);
        var states = await next.VerifyAsync(new Dictionary<string, string> { ["db1"] = sink.ReceiptOf("db1")!, ["db2"] = sink.ReceiptOf("db2")! }, CancellationToken.None);
        Assert.Equal([ReceiptState.Present, ReceiptState.Present], states.OrderBy(s => s.Key).Select(s => s.Value));
    }

    /// <summary>The power fails on the NATS host when the newest message it acknowledged is a heartbeat: that heartbeat is gone, nothing else. A new
    /// connection is checked against the newest change, which it has, so the sink goes on (were it checked against the heartbeat, it would fail for good
    /// and the run would start again for nothing).</summary>
    [Fact]
    public async Task A_heartbeat_that_a_power_failure_took_is_no_loss()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"));
        StopServer();
        var copy = _dir + "-copy";
        CopyDirectory(_dir, copy); // what NATS has on disk at its last sync
        await StartServerAsync();
        await SendUntilAsync(sink, Beat("beat"));
        StopServer();
        Directory.Delete(_dir, recursive: true);
        Directory.Move(copy, _dir);
        await StartServerAsync();
        await SendUntilAsync(sink, Msg("b"));
        Assert.False(sink.Health.Failed);
        Assert.Equal(["a", "b"], (await StoredAsync()).Select(s => s.Id));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>A heartbeat whose subject the stream does not capture (no responders) fails, alone in its lane: the data before and after it is stored,
    /// over the same connection, and the audit is clean.</summary>
    [Fact]
    public async Task A_heartbeat_the_stream_does_not_capture_costs_only_itself()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"));
        var refused = await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Beat("beat", destination: "hb.s.db")));
        Assert.Contains("no JetStream stream captures 'hb.s.db'", refused.Message, StringComparison.Ordinal);
        await SendAsync(sink, Msg("b"), Msg("c"));
        Assert.Equal(["a", "b", "c"], (await StoredAsync()).Select(s => s.Id));
        Assert.Equal(1, sink.Connections);
        Assert.True(sink.Health.Healthy);
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>
    /// A heartbeat nobody answers fails alone, at its deadline: the connection stays, and another database's changes go on over it meanwhile, as fast as
    /// before (a heartbeat sent late says nothing untrue, and it is no custody). Nobody answers when the account may not publish to its subject (the server
    /// tells only the connection), or when the stream does not capture it while somebody listens on it (then there is no "no responders"). The same when
    /// its key is that database's changes' key (two databases named so): a heartbeat's lane is never a change's. Found by a review: the connection was
    /// given up with every database's changes in it, at every heartbeat.
    /// </summary>
    [Theory]
    [InlineData("not permitted", "db1")]
    [InlineData("not captured, listened to", "db1")]
    [InlineData("not permitted", "db2")]
    public async Task A_heartbeat_nobody_answers_fails_alone(string why, string key)
    {
        if (Exe is null) return;
        const string subject = "cdc.s.db1._heartbeat";
        var permitted = why != "not permitted";
        await StartServerAsync(permitted ? null : """
            authorization { users: [
              { user: admin, password: pw }
              { user: lm, password: pw, permissions: { publish: { allow: ["cdc.s.*", "$JS.API.>"] }, subscribe: { allow: ["_INBOX.>"] } } }
            ] }
            """);
        var connection = $"nats://{(permitted ? "" : "lm:pw@")}127.0.0.1:{_port}";
        if (!permitted) _login = "admin:pw@";
        await using var admin = new NatsConnection(new NatsOpts { Url = Url });
        if (permitted) await new NatsJSContext(admin).CreateStreamAsync(new StreamConfig("T", ["cdc.s.*"])); // the heartbeat's subject is not in it
        await using var listener = await admin.SubscribeCoreAsync<byte[]>("cdc.s.*._heartbeat"); // a dead man's switch on plain NATS
        await using var sink = new JetStreamSink(new JetStreamSinkOptions { Url = connection, StreamName = "T", AckTimeout = TimeSpan.FromSeconds(2) });
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("warm", "db2"));

        var clock = Stopwatch.StartNew();
        var beat = await sink.SendAsync([Beat("beat", key, subject)], CancellationToken.None); // handed over, not waited for
        var times = new List<double>();
        var (failed, first) = (0, (string?)null);
        for (var i = 0; clock.Elapsed < TimeSpan.FromSeconds(4); i++)
        {
            var sent = Stopwatch.StartNew();
            try { await SendAsync(sink, Msg($"d{i}", "db2")); times.Add(sent.Elapsed.TotalMilliseconds); await Task.Delay(5); }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
            {
                failed++;
                first ??= $"at {clock.Elapsed.TotalSeconds:F2} s: {ex.GetType().Name}: {ex.Message}";
                await Task.Delay(5);
            }
        }
        var outcome = await Record.ExceptionAsync(() => beat.WaitAsync(TimeSpan.FromSeconds(20)));
        output.WriteLine($"{why}, key {key}: {times.Count} changes of db2 acknowledged in 4 s, {failed} failed (first {first}); round trip ms: median {Median(times):F2}, max {(times.Count > 0 ? times.Max() : 0):F2}; " +
                         $"connections opened {sink.Connections}; the heartbeat: {outcome?.GetType().Name}: {outcome?.Message}");
        Assert.True(failed == 0 && sink.Connections == 1, $"{failed} change(s) of db2 failed ({first}), connections opened: {sink.Connections}");
        Assert.True(times.Max() < 1000, $"a change of db2 took {times.Max():F0} ms");
        Assert.Contains("no JetStream acknowledgement", outcome?.Message, StringComparison.Ordinal);
        Assert.True(sink.Health.Healthy);
        Assert.Equal(["warm", .. Enumerable.Range(0, times.Count).Select(i => $"d{i}")], (await StoredAsync()).Select(s => s.Id));
        Assert.Empty(await sink.AuditAsync(["db1", "db2"], CancellationToken.None));
    }

    private static double Median(List<double> values) => values.Count == 0 ? 0 : values.Order().ElementAt(values.Count / 2);

    /// <summary>
    /// Whether a stream allows roll-ups is not fixed per connection. One edited to refuse them rejects the next heartbeat's roll-up: that heartbeat fails,
    /// alone, the data goes on, the sink reads the stream again at once, and the next heartbeat goes without a roll-up, over the same connection. Edited
    /// back, the next audit reads it, and heartbeats are rolled up again. Found by a review: after such an edit every heartbeat of every database was
    /// rejected until the connection happened to be replaced, and the documented fix did nothing until then either.
    /// </summary>
    [Fact]
    public async Task An_edit_of_the_stream_changes_what_the_next_heartbeats_do()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var js = new NatsJSContext(nats);
        await js.CreateStreamAsync(new StreamConfig("T", ["cdc.>"]) { AllowRollupHdrs = true });
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        Assert.Null(sink.HeartbeatRetention);
        await SendAsync(sink, Msg("a"));
        await SendAsync(sink, Beat("beat1"));
        var config = (await js.GetStreamAsync("T")).Info.Config;
        await js.UpdateStreamAsync(config with { AllowRollupHdrs = false });
        var rejected = await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Beat("beat2")));
        Assert.Contains("rollup not permitted", rejected.Message, StringComparison.Ordinal);
        await SendAsync(sink, Msg("b"));
        for (var i = 0; i < 100 && sink.HeartbeatRetention is null; i++) await Task.Delay(20); // read again at once, in the background
        Assert.Contains("nats stream edit T --allow-rollup", sink.HeartbeatRetention, StringComparison.Ordinal);
        await SendAsync(sink, Beat("beat3"));
        Assert.Equal(1, sink.Connections);
        var stored = await StoredWithHeadersAsync();
        Assert.Equal(["a", "beat1", "b", "beat3"], stored.Select(s => s.Id));
        Assert.DoesNotContain("Nats-Rollup", stored[^1].Headers, StringComparison.Ordinal);
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        // and back again: the next audit reads it
        await js.UpdateStreamAsync(config with { AllowRollupHdrs = true });
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        Assert.Null(sink.HeartbeatRetention);
        await SendAsync(sink, Beat("beat4"));
        Assert.Equal(["a", "b", "beat4"], (await StoredAsync()).Select(s => s.Id)); // what it rolls up: the heartbeats before it on its subject
        Assert.Equal(1, sink.Connections);
    }

    /// <summary>
    /// A stream it creates allows roll-ups only when asked (AllowRollup): one that allows them lets anybody who may publish to it purge a subject, a table's
    /// too, with one message. By default heartbeats go without a roll-up, the stream keeps every one and the sink says so, and a roll-up of a table's subject
    /// is refused. Found by a review: every stream it created allowed them, with heartbeats off as well. Measured besides: what a heartbeat takes in a stream.
    /// </summary>
    [Fact]
    public async Task A_stream_it_creates_allows_roll_ups_only_when_asked()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 });
        var js = new NatsJSContext(nats);
        await using (var sink = Sink())
        {
            await sink.StartAsync(CancellationToken.None);
            Assert.False((await js.GetStreamAsync("T")).Info.Config.AllowRollupHdrs);
            Assert.Contains("nats stream edit T --allow-rollup", sink.HeartbeatRetention, StringComparison.Ordinal);
            await SendAsync(sink, Msg("a"));
            // what one takes: as the engine makes it, of a database with a name of a usual length
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "sql01" });
            var before = (await js.GetStreamAsync("T")).Info.State.Bytes;
            for (var i = 0; i < 100; i++)
                await SendAsync(sink, encoder.EncodeHeartbeat("tenant_0042", "942A93C48466E6D7A2FDBE2C93EAEC2B-2026-12-0610:00:00.000", new Lsn(0x3D, 0x5A0, 3), DateTimeOffset.UtcNow, new Lsn(0x3D, 0x558, 0x46), TimeSpan.FromSeconds(60), 1796552100250 + i));
            var bytes = ((await js.GetStreamAsync("T")).Info.State.Bytes - before) / 100.0;
            output.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"one heartbeat takes {bytes:F0} bytes in the stream (file storage, as nats-server counts it)"));
            var stored = await StoredWithHeadersAsync();
            Assert.Equal(101, stored.Count); // every one kept
            Assert.All(stored, s => Assert.DoesNotContain("Nats-Rollup", s.Headers, StringComparison.Ordinal));
            // and nobody purges a table's subject with one message
            var ack = await js.PublishAsync("cdc.s.db", "purge"u8.ToArray(), headers: new NatsHeaders { ["Nats-Rollup"] = "sub" });
            Assert.ThrowsAny<NatsJSException>(() => ack.EnsureSuccess());
            Assert.Equal(101, (await StoredAsync()).Count);
        }
        await js.DeleteStreamAsync("T");
        await using (var sink = Sink(allowRollup: true))
        {
            await sink.StartAsync(CancellationToken.None);
            Assert.True((await js.GetStreamAsync("T")).Info.Config.AllowRollupHdrs);
            Assert.Null(sink.HeartbeatRetention);
            await SendAsync(sink, Msg("a"));
            await SendAsync(sink, Beat("beat1"));
            await SendAsync(sink, Beat("beat2"));
            Assert.Equal(["a", "beat2"], (await StoredAsync()).Select(s => s.Id));
        }
    }

    /// <summary>A stream that exists is not changed: one that does not allow roll-ups keeps every heartbeat, and the sink says so and how to change it; one
    /// that denies purges cannot allow them (nats-server 2.15 refuses both together, and an edit cannot cancel deny_purge).</summary>
    [Fact]
    public async Task Whether_a_stream_keeps_every_heartbeat_is_told()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var js = new NatsJSContext(nats);
        await js.CreateStreamAsync(new StreamConfig("T", ["cdc.>"]));
        await using (var sink = Sink())
        {
            await sink.StartAsync(CancellationToken.None);
            Assert.Equal("the stream T does not allow roll-ups, so it keeps every heartbeat for as long as its limits let it (it has no MaxAge); to keep only the newest of each database: nats stream edit T --allow-rollup " +
                         "(AllowRollup for a stream logminer creates), which lets anybody who may publish to it purge it", sink.HeartbeatRetention);
            await SendAsync(sink, Beat("beat1"));
            await SendAsync(sink, Beat("beat2"));
            Assert.Equal(["beat1", "beat2"], (await StoredAsync()).Select(s => s.Id));
            Assert.False((await js.GetStreamAsync("T")).Info.Config.AllowRollupHdrs);
        }
        await js.CreateStreamAsync(new StreamConfig("P", ["purge.>"]) { DenyPurge = true, MaxAge = TimeSpan.FromDays(3) });
        await using var denies = new JetStreamSink(new JetStreamSinkOptions { Url = Url, StreamName = "P", StreamSubjects = ["purge.>"] });
        await denies.StartAsync(CancellationToken.None);
        Assert.Equal("the stream P denies purges, which roll-ups need, and that cannot be changed: it keeps every heartbeat for 3 days (its MaxAge)", denies.HeartbeatRetention);
        var refused = await Assert.ThrowsAnyAsync<NatsJSApiException>(() => js.CreateStreamAsync(new StreamConfig("Q", ["q.>"]) { DenyPurge = true, AllowRollupHdrs = true }).AsTask());
        Assert.Equal(10052, refused.Error.ErrCode);
    }

    /// <summary>What has expired is not missing, and what is wrong with one database does not concern the others.</summary>
    [Fact]
    public async Task An_audit_does_not_miss_what_has_expired()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = new JetStreamSink(new JetStreamSinkOptions { Url = Url, StreamName = "T", MaxAge = TimeSpan.FromSeconds(2), DuplicateWindow = TimeSpan.FromSeconds(1) });
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("quiet", "quiet"));
        await Task.Delay(1500);
        await SendAsync(sink, Msg("busy", "busy"));
        Assert.Empty(await sink.AuditAsync(["quiet", "busy"], CancellationToken.None));
        await Task.Delay(1000);
        Assert.Empty(await sink.AuditAsync(["quiet", "busy"], CancellationToken.None)); // expired
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        await (await new NatsJSContext(nats).GetStreamAsync("T")).PurgeAsync(new StreamPurgeRequest());
        Assert.Equal(["busy"], (await sink.AuditAsync(["quiet", "busy"], CancellationToken.None)).Keys);
    }

    /// <summary>The receipt of the newest message, shown to the stream by another process later.</summary>
    [Fact]
    public async Task A_receipt_says_whether_the_stream_went_back()
    {
        if (Exe is null) return;
        await StartServerAsync();
        string a, b;
        await using (var sink = Sink())
        {
            await sink.StartAsync(CancellationToken.None);
            Assert.Null(sink.ReceiptOf("db"));
            await SendAsync(sink, Msg("a"));
            a = sink.ReceiptOf("db")!;
        }
        StopServer();
        var copy = _dir + "-copy";
        CopyDirectory(_dir, copy);
        await StartServerAsync();
        async Task<ReceiptState> StateAsync(string receipt, string stream = "T")
        {
            await using var sink = new JetStreamSink(new JetStreamSinkOptions { Url = Url, StreamName = stream, StreamSubjects = [stream == "T" ? "cdc.>" : "other.>"] });
            await sink.StartAsync(CancellationToken.None);
            return (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None))["db"];
        }
        await using (var sink = Sink())
        {
            await sink.StartAsync(CancellationToken.None);
            await SendAsync(sink, Msg("b|with a separator and a %"));
            b = sink.ReceiptOf("db")!;
        }
        Assert.Equal((ReceiptState.Present, ReceiptState.Present), (await StateAsync(a), await StateAsync(b)));
        Assert.Equal(ReceiptState.OtherDestination, await StateAsync(a, "OTHER"));
        // another kind of sink's receipt: another destination (a recorded gap and a load); one of this kind that cannot be read: it cannot tell
        Assert.Equal(ReceiptState.OtherDestination, await StateAsync("pg|lm|1|2|x"));
        Assert.Equal(ReceiptState.OtherDestination, await StateAsync("something else"));
        Assert.Equal(ReceiptState.Unknown, await StateAsync("js|T|not a time|2|x"));
        StopServer();
        Directory.Delete(_dir, recursive: true);
        Directory.Move(copy, _dir);
        await StartServerAsync();
        Assert.Equal((ReceiptState.Present, ReceiptState.Lost), (await StateAsync(a), await StateAsync(b)));
        await using (var sink = Sink())
        {
            await sink.StartAsync(CancellationToken.None);
            await SendAsync(sink, Msg("c")); // takes b's sequence number
        }
        Assert.Equal((ReceiptState.Present, ReceiptState.Lost), (await StateAsync(a), await StateAsync(b)));
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var js = new NatsJSContext(nats);
        await (await js.GetStreamAsync("T")).PurgeAsync(new StreamPurgeRequest());
        Assert.Equal(ReceiptState.Unknown, await StateAsync(a));
        await js.DeleteStreamAsync("T");
        Assert.Equal(ReceiptState.OtherDestination, await StateAsync(a));
    }

    /// <summary>
    /// The stream loses its tail (power), and the sequence of an acknowledged change goes to a heartbeat of another database, which the next one of that
    /// database rolls up: the receipt's sequence is inside the stream's range, and nothing is there. That is lost, not gone for an ordinary reason (expired
    /// or purged, which takes everything before it, too). Found by a review: taken for gone, a database verified more than one heartbeat interval after the
    /// others had started (recovering, single-user, its look further back failed) went on from its position, and what the stream had lost of it was never
    /// published again, with no gap.
    /// </summary>
    [Fact]
    public async Task A_receipt_whose_sequence_went_to_a_heartbeat_that_was_rolled_up_is_lost()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using (var sink = Sink(allowRollup: true))
        {
            await sink.StartAsync(CancellationToken.None);
            await SendAsync(sink, Msg("a"));
        }
        StopServer();
        var copy = _dir + "-copy";
        CopyDirectory(_dir, copy); // what NATS has on disk at its last sync
        await StartServerAsync();
        string b;
        await using (var sink = Sink(allowRollup: true))
        {
            await sink.StartAsync(CancellationToken.None);
            await SendAsync(sink, Msg("b"));
            b = sink.ReceiptOf("db")!;
        }
        StopServer();
        Directory.Delete(_dir, recursive: true);
        Directory.Move(copy, _dir);
        await StartServerAsync();
        // the other databases go on: a heartbeat of db2 takes b's sequence, and its next one rolls it up
        await using (var sink = Sink(allowRollup: true))
        {
            await sink.StartAsync(CancellationToken.None);
            Assert.Null(sink.HeartbeatRetention);
            await SendAsync(sink, Beat("hb1", "db2"));
            await SendAsync(sink, Beat("hb2", "db2"));
        }
        var seq = ulong.Parse(b.Split('|')[3], System.Globalization.CultureInfo.InvariantCulture);
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
        {
            // what the case is: inside the stream's range, and nothing there
            var stream = await new NatsJSContext(nats).GetStreamAsync("T");
            Assert.True(stream.Info.State.FirstSeq < seq && seq < stream.Info.State.LastSeq, $"{seq} in {stream.Info.State.FirstSeq}..{stream.Info.State.LastSeq}");
            var missing = await Assert.ThrowsAsync<NatsJSApiException>(async () => await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }));
            Assert.Equal(404, missing.Error.Code);
        }
        await using var verifier = Sink(allowRollup: true);
        await verifier.StartAsync(CancellationToken.None);
        Assert.Equal(ReceiptState.Lost, (await verifier.VerifyAsync(new Dictionary<string, string> { ["db"] = b }, CancellationToken.None))["db"]);
        // the same with the stream purged before it: gone for an ordinary reason
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            await (await new NatsJSContext(nats).GetStreamAsync("T")).PurgeAsync(new StreamPurgeRequest { Keep = 1 });
        Assert.Equal(ReceiptState.Unknown, (await verifier.VerifyAsync(new Dictionary<string, string> { ["db"] = b }, CancellationToken.None))["db"]);
    }

    /// <summary>
    /// A receipt whose message is not there inside the stream's range: lost on a stream that keeps messages by its limits (a delete is no ordinary reason), not
    /// checked on one managed elsewhere that removes messages by itself (work-queue retention: what its consumers acknowledged; a limit per subject), which
    /// cannot tell. Found by a review: every receipt a consumer had taken was a loss there, a gap and a load per database at every start. Found by the review
    /// of that: answered as one gone for an ordinary reason (Unknown), it was not compared without a word, and nothing said that such a stream is not
    /// supported; now the answer says so (the source reports NOT COMPARED), and so does the sink from its connect (the source logs it; the sink's last error says it after the connect).
    /// </summary>
    [Theory]
    [InlineData("limits", ReceiptState.Lost)]
    [InlineData("workqueue", ReceiptState.NotChecked)]
    [InlineData("per subject", ReceiptState.NotChecked)]
    public async Task A_receipt_removed_from_the_middle_is_lost_only_on_a_stream_that_keeps_messages_by_its_limits(string kind, ReceiptState expected)
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            await new NatsJSContext(nats).CreateStreamAsync(new StreamConfig("T", ["cdc.>"])
            {
                Storage = StreamConfigStorage.File, DuplicateWindow = TimeSpan.FromSeconds(120),
                Retention = kind == "workqueue" ? StreamConfigRetention.Workqueue : StreamConfigRetention.Limits, MaxMsgsPerSubject = kind == "per subject" ? 10 : -1,
            });
        string b;
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        if (kind == "limits") Assert.Null(sink.UnsupportedRetention);
        else
        {
            Assert.StartsWith("the stream T removes messages by itself (" + (kind == "workqueue" ? "work-queue retention: what a consumer acknowledged" : "a limit of 10 message(s) per subject") + "), which logminer does not support",
                sink.UnsupportedRetention, StringComparison.Ordinal);
            Assert.Contains("removes messages by itself", sink.Health.LastError, StringComparison.Ordinal);
        }
        await SendAsync(sink, Msg("a"));
        await SendAsync(sink, Msg("b"));
        b = sink.ReceiptOf("db")!;
        await SendAsync(sink, Msg("c"));
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            await (await new NatsJSContext(nats).GetStreamAsync("T")).DeleteMessageAsync(new StreamMsgDeleteRequest { Seq = ulong.Parse(b.Split('|')[3], System.Globalization.CultureInfo.InvariantCulture) });
        Assert.Equal(expected, (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = b }, CancellationToken.None))["db"]);
    }

    /// <summary>
    /// logminer's own stream, edited to remove messages by itself (a limit per subject added), is said to be one at the next check of receipts, which reads it,
    /// and a receipt whose message is not there is not checked from then on. Found by a review: nothing looked at how a stream keeps messages but the check of
    /// receipts, and that said nothing.
    /// </summary>
    [Fact]
    public async Task A_stream_edited_to_remove_messages_by_itself_is_said_to_be_one_at_the_next_check()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        Assert.Null(sink.UnsupportedRetention);
        await SendAsync(sink, Msg("a"));
        await SendAsync(sink, Msg("b"));
        var b = sink.ReceiptOf("db")!;
        await SendAsync(sink, Msg("c"));
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
        {
            var js = new NatsJSContext(nats);
            await js.UpdateStreamAsync((await js.GetStreamAsync("T")).Info.Config with { MaxMsgsPerSubject = 100 });
            await (await js.GetStreamAsync("T")).DeleteMessageAsync(new StreamMsgDeleteRequest { Seq = ulong.Parse(b.Split('|')[3], System.Globalization.CultureInfo.InvariantCulture) });
        }
        Assert.Equal(ReceiptState.NotChecked, (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = b }, CancellationToken.None))["db"]);
        Assert.StartsWith("the stream T removes messages by itself (a limit of 100 message(s) per subject), which logminer does not support", sink.UnsupportedRetention, StringComparison.Ordinal);
        Assert.Contains("removes messages by itself", sink.Health.LastError, StringComparison.Ordinal);
    }

    /// <summary>A receipt of an earlier process that was verified: from then on every new connection is checked against it, too.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stream_that_goes_back_behind_a_verified_receipt_is_noticed(bool goesBack)
    {
        if (Exe is null) return;
        await StartServerAsync();
        async Task<string> SendAndCloseAsync(string id)
        {
            await using var s = Sink();
            await s.StartAsync(CancellationToken.None);
            await SendAsync(s, Msg(id));
            return s.ReceiptOf("db")!;
        }
        await SendAndCloseAsync("a");
        StopServer();
        var before = _dir + "-before";
        CopyDirectory(_dir, before);
        await StartServerAsync();
        var receipt = await SendAndCloseAsync("b");
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        Assert.Equal(ReceiptState.Present, (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None))["db"]);
        StopServer();
        if (goesBack)
        {
            Directory.Delete(_dir, recursive: true);
            Directory.Move(before, _dir);
        }
        await StartServerAsync();
        for (var i = 0; i < 200 && !sink.Health.Failed && !sink.Health.Healthy; i++) await Task.Delay(50);
        Assert.Equal(goesBack, sink.Health.Failed);
        if (!goesBack) await SendUntilAsync(sink, Msg("c"));
        Assert.Equal(goesBack ? ["a"] : ["a", "b", "c"], (await StoredAsync()).Select(m => m.Id));
    }

    /// <summary>The power fails on the NATS host and unsynced messages are gone.</summary>
    [Fact]
    public async Task An_audit_notices_a_stream_that_went_back()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"));
        StopServer();
        var copy = _dir + "-copy";
        CopyDirectory(_dir, copy);
        await StartServerAsync();
        await SendUntilAsync(sink, Msg("b"), Msg("c"));
        StopServer();
        Directory.Delete(_dir, recursive: true);
        Directory.Move(copy, _dir);
        await StartServerAsync();
        // nothing is sent over the new connection: it would take the place of what was lost
        for (var i = 0; i < 200 && !sink.Health.Failed; i++)
        {
            await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("d")));
            await Task.Delay(50);
        }
        Assert.True(sink.Health.Failed);
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("d")));
        Assert.Contains("lost what it had acknowledged", (await sink.AuditAsync(["db"], CancellationToken.None))["db"], StringComparison.Ordinal);
        Assert.Equal([("a", "a")], await StoredAsync());
    }

    /// <summary>SQL Server, NATS (one replica) and the miner on one host; the power fails between two syncs of NATS. The position (durable at once) is
    /// behind rows 4 and 5, the stream (durable at the next sync) is not. Found by a review: they were lost, and nothing said so. With heartbeats
    /// between the changes (every database's, rolled up), too: they are no receipts, so the loss is noticed the same way.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_the_stream_lost_in_a_power_failure_is_published_again(bool heartbeats)
    {
        if (Exe is null) return;
        await StartServerAsync();
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        var copy = _dir + "-copy";
        try
        {
            var store = new MemoryCheckpointStore();
            async Task<(CaptureEngine Engine, JetStreamSink Sink)> RunAsync()
            {
                var sink = Sink(allowRollup: heartbeats);
                var engine = new CaptureEngine(new CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(2),
                    Settings = new CaptureSettings { StartPosition = StartPosition.Latest, HeartbeatInterval = heartbeats ? TimeSpan.FromMilliseconds(300) : TimeSpan.Zero },
                    SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                for (var i = 0; i < 400 && engine.Captures.Any(c => !c.Live || c.HoldingForBaseline); i++) await Task.Delay(20);
                return (engine, sink);
            }
            async Task<List<int>> IdsAsync() => (await StoredAsync()).DistinctBy(m => m.Id).Select(m => System.Text.Json.JsonDocument.Parse(m.Data).RootElement)
                .Where(m => m.GetProperty("op").GetString() != "h").Select(m => m.GetProperty("after").GetProperty("id").GetInt32()).ToList();
            async Task<int> BeatsAsync() => (await StoredAsync()).Count(m => System.Text.Json.JsonDocument.Parse(m.Data).RootElement.GetProperty("op").GetString() == "h");
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await IdsAsync()).Contains(id); i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            for (var id = 1; id <= 3; id++) { await InsertAsync(id); await Task.Delay(2500); } // several looks: there is a safe position, and log was released behind it
            var safe = (await store.LoadAsync(db, CancellationToken.None))!.Safe;
            Assert.NotNull(safe);
            Assert.True(engine.Captures.Single().ReleasedThrough < safe.CommitLsn && !engine.Captures.Single().ReleasedThrough.IsZero);
            StopServer(); CopyDirectory(_dir, copy); await StartServerAsync(); // what NATS has on disk at its last sync
            await InsertAsync(4);
            await InsertAsync(5);
            for (var i = 0; i < 200 && (await store.LoadAsync(db, CancellationToken.None))!.LastCommitLsn < engine.Captures.Single().AcknowledgedCommit; i++) await Task.Delay(20);
            Assert.Equal([1, 2, 3, 4, 5], await IdsAsync());
            var durable = (await store.LoadAsync(db, CancellationToken.None))!; // at this moment the power fails
            await engine.DisposeAsync();
            await sink.DisposeAsync();
            store = new MemoryCheckpointStore();
            await store.SaveAsync([durable], CancellationToken.None);
            StopServer(); Directory.Delete(_dir, recursive: true); Directory.Move(copy, _dir); await StartServerAsync();
            Assert.Equal([1, 2, 3], await IdsAsync());
            (engine, sink) = await RunAsync();
            await InsertAsync(6);
            Assert.Equal([1, 2, 3, 4, 5, 6], await IdsAsync());
            await Task.Delay(5000); // and the log behind it is released again
            await InsertAsync(7);
            Assert.Equal([1, 2, 3, 4, 5, 6, 7], await IdsAsync());
            Assert.Null(engine.AuditProblem);
            Assert.Empty(engine.ForeignReleases);
            // one heartbeat of the database is kept (rolled up), and it came after the newest change
            Assert.Equal(heartbeats ? 1 : 0, await BeatsAsync());
            if (heartbeats) Assert.True(engine.Captures.Single().HeartbeatsSent > 5 && engine.Captures.Single().HeartbeatFailures == 0, $"{engine.Captures.Single().HeartbeatsSent} sent, {engine.Captures.Single().HeartbeatFailures} failed");
            await engine.DisposeAsync();
            await sink.DisposeAsync();
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }

    /// <summary>The power fails right after a load was reported as done, before NATS has its end on disk, and everything comes back two hours later. No
    /// position says so (rows of a load do not move it), only the receipt. Found by a review: the rows were lost, and the request stayed "done".</summary>
    [Fact]
    public async Task The_end_of_a_load_that_was_lost_in_a_power_failure_is_loaded_again()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL); INSERT dbo.t SELECT TOP (20) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0 FROM sys.all_objects;", "t");
        var state = "lm_state_" + Guid.NewGuid().ToString("N")[..10];
        await TestServer.ExecAsync($"CREATE DATABASE [{state}];");
        var copy = _dir + "-copy";
        try
        {
            async Task<(CaptureEngine Engine, SqlStateStore Store, JetStreamSink Sink)> RunAsync()
            {
                var store = new SqlStateStore(TestServer.ConnectionString(state), "srv");
                await store.EnsureSchemaAsync(CancellationToken.None);
                await store.AcquireLeaseAsync(null, CancellationToken.None);
                var sink = Sink();
                var engine = new CaptureEngine(new CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(1),
                    Settings = new CaptureSettings { StartPosition = StartPosition.Latest }, HoldCheckInterval = TimeSpan.FromHours(1), SnapshotRequests = new SnapshotRequests(TestServer.ConnectionString(state), "srv"),
                }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                for (var i = 0; i < 400 && engine.Captures.Any(c => !c.Live || c.HoldingForBaseline); i++) await Task.Delay(20);
                return (engine, store, sink);
            }
            async Task<List<string>> OpsAsync() => (await StoredAsync()).DistinctBy(m => m.Id).Select(m =>
            {
                using var doc = System.Text.Json.JsonDocument.Parse(m.Data);
                var op = doc.RootElement.GetProperty("op").GetString()!;
                return op == "l" ? "l " + doc.RootElement.GetProperty("load").GetProperty("phase").GetString() : $"{op} {doc.RootElement.GetProperty("after").GetProperty("id").GetInt32()}";
            }).ToList();
            async Task<string> StatusAsync()
            {
                await using var conn = new Microsoft.Data.SqlClient.SqlConnection(TestServer.ConnectionString(state));
                await conn.OpenAsync();
                await using var cmd = new Microsoft.Data.SqlClient.SqlCommand("SELECT status FROM dbo.snapshot_requests", conn);
                return (string)(await cmd.ExecuteScalarAsync())!;
            }
            async Task DoneAsync()
            {
                for (var i = 0; i < 300 && await StatusAsync() != "done"; i++) await Task.Delay(50);
                Assert.Equal("done", await StatusAsync());
            }

            var (engine, store, sink) = await RunAsync();
            await TestServer.ExecAsync("INSERT dbo.t VALUES (100, 1);", db);
            for (var i = 0; i < 400 && !(await OpsAsync()).Contains("c 100"); i++) await Task.Delay(20);
            await Task.Delay(3500); // several looks
            StopServer(); CopyDirectory(_dir, copy); await StartServerAsync(); // what NATS has on disk at its last sync
            for (var i = 0; i < 400 && !sink.Health.Healthy; i++) await Task.Delay(20);
            await TestServer.ExecAsync($"INSERT dbo.snapshot_requests (server_name, database_name, table_name, chunk_size) VALUES ('srv', '{db}', NULL, 7);", state);
            await DoneAsync();
            // at this moment the power fails
            await engine.DisposeAsync(); await store.DisposeAsync(); await sink.DisposeAsync();
            Assert.Contains("l end", await OpsAsync());
            StopServer(); Directory.Delete(_dir, recursive: true); Directory.Move(copy, _dir); await StartServerAsync();
            Assert.Equal(["c 100"], await OpsAsync());
            await TestServer.ExecAsync("UPDATE dbo.checkpoints SET updated_at = DATEADD(hour, -2, updated_at); UPDATE dbo.snapshot_requests SET completed_at = DATEADD(hour, -2, completed_at);", state);
            (engine, store, sink) = await RunAsync();
            for (var i = 0; i < 200 && !(await OpsAsync()).Contains("l end"); i++) await Task.Delay(100);
            await DoneAsync();
            var ops = await OpsAsync();
            Assert.Equal("l begin", ops.First(o => o != "c 100"));
            Assert.Equal("l end", ops[^1]);
            Assert.Equal(Enumerable.Range(1, 20).Append(100).Select(i => $"r {i}").Order(), ops.Where(o => o[0] == 'r').Distinct().Order());
            await engine.DisposeAsync(); await store.DisposeAsync(); await sink.DisposeAsync();
        }
        finally
        {
            await TestServer.DropDatabaseAsync(db);
            await TestServer.DropDatabaseAsync(state);
        }
    }

    /// <summary>
    /// The stream comes back from a copy made before the safe position, and a load had ended after the copy, long (more than a minute and two release
    /// intervals) before the last position was saved: the stream goes back to the newest change it still holds, which the log still reaches, and the load
    /// that ended after that change is requested again (the log has no rows of loads). Found by a review (before, only loads that had ended shortly before
    /// the last position was saved were requested again, and this one's rows were gone with no gap and no load).
    /// </summary>
    [Fact]
    public async Task A_load_that_a_stream_restored_from_before_the_safe_position_lost_is_requested_again()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        var state = "lm_state_" + Guid.NewGuid().ToString("N")[..10];
        await TestServer.ExecAsync($"CREATE DATABASE [{state}];");
        var copy = _dir + "-copy";
        var gaps = new List<CaptureGap>();
        try
        {
            async Task<(CaptureEngine Engine, SqlStateStore Store, JetStreamSink Sink)> RunAsync()
            {
                var store = new SqlStateStore(TestServer.ConnectionString(state), "srv");
                await store.EnsureSchemaAsync(CancellationToken.None);
                await store.AcquireLeaseAsync(null, CancellationToken.None);
                var sink = Sink();
                var engine = new CaptureEngine(new CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(1),
                    Settings = new CaptureSettings { StartPosition = StartPosition.Earliest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new GapList(gaps),
                    SnapshotRequests = new SnapshotRequests(TestServer.ConnectionString(state), "srv"),
                }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                return (engine, store, sink);
            }
            async Task<List<string>> OpsAsync() => (await StoredAsync()).DistinctBy(m => m.Id).Select(m =>
            {
                using var doc = System.Text.Json.JsonDocument.Parse(m.Data);
                var op = doc.RootElement.GetProperty("op").GetString()!;
                return op == "l" ? "l " + doc.RootElement.GetProperty("load").GetProperty("phase").GetString() : $"{op} {doc.RootElement.GetProperty("after").GetProperty("id").GetInt32()}";
            }).ToList();
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await OpsAsync()).Contains($"c {id}"); i++) await Task.Delay(20);
            }
            async Task<string?> StatusAsync() => await ThrowawayLab.ScalarAsync("SELECT TOP (1) status FROM dbo.snapshot_requests", state) as string;

            var (engine, store, sink) = await RunAsync();
            await InsertAsync(1);
            await InsertAsync(2);
            await Task.Delay(3500); // several looks: 1 and 2 are behind the safe position
            StopServer(); CopyDirectory(_dir, copy); await StartServerAsync(); // the copy: changes 1 and 2
            for (var i = 0; i < 400 && !sink.Health.Healthy; i++) await Task.Delay(20);
            await TestServer.ExecAsync($"INSERT dbo.snapshot_requests (server_name, database_name, table_name, chunk_size) VALUES ('srv', '{db}', NULL, 7);", state);
            for (var i = 0; i < 300 && await StatusAsync() != "done"; i++) await Task.Delay(50);
            Assert.Equal("done", await StatusAsync());
            for (var id = 3; id <= 6; id++) { await InsertAsync(id); await Task.Delay(2200); } // several looks: the safe position moves on, the log behind it is released
            await engine.DisposeAsync(); await store.DisposeAsync(); await sink.DisposeAsync();
            Assert.Contains("l end", await OpsAsync());
            StopServer(); Directory.Delete(_dir, recursive: true); Directory.Move(copy, _dir); await StartServerAsync();
            Assert.Equal(["c 1", "c 2"], await OpsAsync());
            // positions were saved for an hour more after the load ended (it ended long before the last one)
            await TestServer.ExecAsync("UPDATE dbo.checkpoints SET updated_at = DATEADD(hour, 1, updated_at);", state);
            (engine, store, sink) = await RunAsync();
            for (var i = 0; i < 300 && !(await OpsAsync()).Contains("l end"); i++) await Task.Delay(100);
            var ops = await OpsAsync();
            await engine.DisposeAsync(); await store.DisposeAsync(); await sink.DisposeAsync();
            Assert.Equal(["c 1", "c 2", "c 3", "c 4", "c 5", "c 6"], ops.Where(o => o[0] == 'c'));
            Assert.Empty(gaps); // the log still reaches back: published again
            Assert.True(ops.Contains("l end") && ops.Where(o => o[0] == 'r').Distinct().Count() >= 2, $"the load was not requested again: {string.Join(", ", ops)}");
        }
        finally
        {
            await TestServer.DropDatabaseAsync(db);
            await TestServer.DropDatabaseAsync(state);
            try { Directory.Delete(copy, recursive: true); } catch (DirectoryNotFoundException) { }
        }
    }

    private static void CopyDirectory(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var d in Directory.GetDirectories(from, "*", SearchOption.AllDirectories)) Directory.CreateDirectory(d.Replace(from, to, StringComparison.Ordinal));
        foreach (var f in Directory.GetFiles(from, "*", SearchOption.AllDirectories)) File.Copy(f, f.Replace(from, to, StringComparison.Ordinal), overwrite: true);
    }

    [Fact]
    public async Task A_stream_that_exists_is_not_changed()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var js = new NatsJSContext(nats);
        await js.CreateStreamAsync(new StreamConfig("T", ["cdc.>", "other.>"]) { MaxAge = TimeSpan.FromDays(365), DuplicateWindow = TimeSpan.FromMinutes(1) });
        await using var sink = Sink(duplicateWindow: 600);
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Msg("a"));
        var config = (await js.GetStreamAsync("T")).Info.Config;
        Assert.Equal((TimeSpan.FromDays(365), TimeSpan.FromMinutes(1), 2), (config.MaxAge, config.DuplicateWindow, config.Subjects!.Count));
        Assert.Contains("de-duplicates over", sink.Health.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task One_message_that_cannot_be_sent_does_not_hold_up_other_databases()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 5);
        await sink.StartAsync(CancellationToken.None);
        Assert.InRange(sink.MaxPayloadBytes, 1024, 1024 * 1024); // the server's default is 1 MB
        var big = new SinkMessage { Database = "big", Destination = "cdc.s.big", Key = "big", MessageId = "big", Payload = new byte[3_000_000] };
        var bad = new SinkMessage { Database = "bad", Destination = "cdc.s.bad", Key = "bad", MessageId = "bad", Payload = new byte[1], Headers = [new("h", "line\r\nbreak")] };
        var failed = await sink.SendAsync([big, bad, Msg("ok", "good"), Msg("ok2", "good")], CancellationToken.None);
        await Assert.ThrowsAnyAsync<Exception>(() => failed.WaitAsync(TimeSpan.FromSeconds(20)));
        await SendUntilAsync(sink, Msg("ok", "good"), Msg("ok2", "good"), Msg("ok3", "good"));
        Assert.Equal(["ok", "ok2", "ok3"], (await StoredAsync()).Select(s => s.Id).Distinct());
    }

    [Fact]
    public async Task Names_and_ids_arrive_as_they_are()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "sørver" });
        foreach (var db in new[] { "kund_å", "kund_ä", " kund", "kund", "kund\nx" })
        {
            var layout = new LogMiner.Schema.TableLayout(5, db, 1, "dbo", "t", 1, LogMiner.Schema.DataCompression.None, []);
            await SendAsync(sink, encoder.Encode(new LogMiner.Events.ChangeEvent { Table = layout, Op = LogMiner.Events.ChangeOp.Create, Lsn = new Lsn(1, 1, 1), CommitLsn = new Lsn(1, 1, 1), Sequence = 0 }));
        }
        Assert.Equal(5, (await StoredAsync()).Count);
        Assert.Equal(0, sink.Duplicates);
        Assert.Equal(["kund_å", "kund_ä", "%20kund", "kund", "kund%0Ax"], await HeadersAsync("lm-db"));
    }

    [Fact]
    public async Task Sending_fails_at_once_while_there_is_no_connection_and_disposing_does_not_wait()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var sink = Sink(ackTimeout: 30);
        await sink.StartAsync(CancellationToken.None);
        StopServer();
        var sw = Stopwatch.StartNew();
        for (var i = 0; i < 20; i++) await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("x" + i)));
        Assert.False(sink.Health.Healthy);
        await sink.DisposeAsync();
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(15), $"{sw.Elapsed}");
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await sink.SendAsync([Msg("y")], CancellationToken.None));
    }

    /// <summary>A change as the encoder makes it (its headers say the database and the operation, and only a change has a commit position), or a row or
    /// a marker of a load (op r or l); its id begins with its database and identity, as the encoder's do.</summary>
    private static SinkMessage Change(string id, string db, string table, string op = "c", string identity = "1") => new()
    {
        Database = db, Stream = op is "r" or "l" ? null : $"{db}#{identity}", Position = op is "r" or "l" ? null : StreamPosition.FromBytes(Encoding.UTF8.GetBytes(id)),
        Destination = $"cdc.s.{EventEncoder.Token(db)}.dbo.{table}", Key = db, MessageId = $"{db}:{identity}:{id}", Payload = Encoding.UTF8.GetBytes(id),
        Headers = op is "r" or "l" ? [new("lm-db", EventEncoder.HeaderValue(db)), new("lm-table", "dbo." + table), new("lm-op", op)]
            : [new("lm-db", EventEncoder.HeaderValue(db)), new("lm-table", "dbo." + table), new("lm-op", op), new("lm-commit-lsn", "0000002A:00000010:0001")],
    };

    private static string Destinations(string db) => new EventEncoder(new EncoderOptions { ServerName = "s" }).DestinationsOf(db);

    /// <summary>What is asked about a database's stream of an identity (as <see cref="EventEncoder.QueryOf"/> asks).</summary>
    private static StreamQuery Ask(string db, string identity = "1", string? receipt = null) => new(Destinations(db), $"{db}#{identity}", $"{db}:{identity}:", receipt);

    /// <summary>
    /// The newest change of each database the stream holds: across its tables, past its heartbeats (a subject of another number of parts), past rows and
    /// markers of loads (looked for further back than the first two windows: 5,000 rows), and none for a database of which it holds no change. Each with
    /// the receipt ReceiptOf would give for it, which the stream has.
    /// </summary>
    [Fact]
    public async Task The_newest_change_of_each_database_is_found()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        foreach (var m in new[] { Change("a1", "a", "t1"), Change("b1", "b", "t1"), Change("a2", "a", "t2", "u"), Change("b2", "b", "t2", "d") }) await SendAsync(sink, m);
        await SendAsync(sink, Beat("hb", "a"));
        await SendAsync(sink, [Change("a-begin", "a", "t1", "l"), .. Enumerable.Range(0, 5000).Select(i => Change($"a-r{i}", "a", i % 2 == 0 ? "t1" : "t2", "r")), Change("a-end", "a", "t1", "l")]);
        await SendAsync(sink, Beat("hb2", "a"));
        await SendAsync(sink, Change("c-r", "c", "t1", "r"));
        var held = await sink.NewestChangesAsync(new[] { "a", "b", "c", "d" }.ToDictionary(d => d, d => Ask(d)), CancellationToken.None);
        var a = held["a"].Newest!;
        Assert.Equal(("a:1:a2", "a2", "u"), (a.MessageId, Encoding.UTF8.GetString(a.Payload.Span), a.Headers.Single(h => h.Key == "lm-op").Value));
        Assert.Equal("b:1:b2", held["b"].Newest!.MessageId);
        Assert.True(held["c"] is { Newest: null, Later: null, Failure: null }, "of c the stream holds a row of a load only");
        Assert.True(held["d"] is { Newest: null, Later: null, Failure: null }, "of d it holds nothing");
        Assert.All(held.Values, h => Assert.True(h.Later is null && h.Failure is null));
        Assert.Equal(sink.ReceiptOf("b"), held["b"].Newest!.Receipt); // b2 is the newest message acknowledged of b
        var states = await sink.VerifyAsync(new Dictionary<string, string> { ["a"] = a.Receipt!, ["b"] = held["b"].Newest!.Receipt! }, CancellationToken.None);
        Assert.Equal((ReceiptState.Present, ReceiptState.Present), (states["a"], states["b"]));
    }

    /// <summary>
    /// A database whose stream has another identity after this one (the source made a new generation, and a state from before it came back): asked for the
    /// identity that is older, the stream says that it holds a message of another identity after everything of this one (Later), with or without the
    /// receipt of this one (which says it in one more request: without it the stream is read back to this identity's newest change, also past a load of
    /// the other). Asked for the newer identity: its newest change, nothing later. Asked for one it holds nothing of: nothing. (Found by a review: only
    /// the newest change of the database was asked for, and one of another identity said nothing.)
    /// </summary>
    [Fact]
    public async Task A_message_of_another_identity_stored_after_this_one_is_told()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Change("c1", "a", "t1"));
        await SendAsync(sink, Change("c2", "a", "t2", "u"));
        var receipt = sink.ReceiptOf("a")!; // of c2, the newest message of identity 1
        await SendAsync(sink, Change("c1", "a", "t1", identity: "2"));
        await SendAsync(sink, Change("c2", "a", "t1", "d", identity: "2"));
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a") }, CancellationToken.None);
        Assert.Equal(("a:1:c2", "a:2:c2"), (held["a"].Newest?.MessageId, held["a"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a", receipt: receipt) }, CancellationToken.None);
        Assert.Equal(("a:1:c2", "a:2:c2"), (held["a"].Newest?.MessageId, held["a"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a", "2") }, CancellationToken.None);
        Assert.Equal(("a:2:c2", null), (held["a"].Newest?.MessageId, held["a"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a", "3") }, CancellationToken.None);
        Assert.True(held["a"] is { Newest: null, Later: null, Failure: null }, $"{held["a"]}");
        // a load of the newer identity behind its changes: the older identity is still older than all of it, the newer one's newest change is before the load
        await SendAsync(sink, [Change("begin", "a", "t1", "l", "2"), .. Enumerable.Range(0, 300).Select(i => Change($"r{i}", "a", "t1", "r", "2")), Change("end", "a", "t1", "l", "2")]);
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a") }, CancellationToken.None);
        Assert.Equal(("a:1:c2", "a:2:end"), (held["a"].Newest?.MessageId, held["a"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a", "2") }, CancellationToken.None);
        Assert.Equal(("a:2:c2", null), (held["a"].Newest?.MessageId, held["a"].Later?.MessageId));
    }

    /// <summary>
    /// Heartbeats as the encoder makes them since the heartbeat review: the key <c>&lt;db&gt;/_heartbeat</c>, an id of the stream's own identity (the
    /// prefix its changes have), a subject of another number of parts, and, on a stream that allows roll-ups, <c>Nats-Rollup: sub</c>. The newest change is
    /// found past them, and they are no message of another identity (Later). Asked with a filter that does take in the heartbeats' subject too (no
    /// template renders one, but a heartbeat must not pass for anything there either): passed over like rows of loads. Written when heartbeats and the
    /// reconciliation were merged (the reconciliation's own tests sent heartbeats as they were before that review).
    /// </summary>
    [Fact]
    public async Task Heartbeats_as_the_encoder_makes_them_are_no_change_and_no_other_identity()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(allowRollup: true);
        await sink.StartAsync(CancellationToken.None);
        Assert.Null(sink.HeartbeatRetention); // it rolls them up
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
        var query = encoder.QueryOf("a", "inc1", null, default);
        SinkMessage Changed(string id, string op) => new()
        {
            Database = "a", Stream = query.Stream, Position = StreamPosition.FromBytes(Encoding.UTF8.GetBytes(id)), Destination = "cdc.s.a.dbo.t1", Key = "a",
            MessageId = query.IdPrefix + id, Payload = Encoding.UTF8.GetBytes(id),
            Headers = [new("lm-db", "a"), new("lm-table", "dbo.t1"), new("lm-op", op), new("lm-commit-lsn", "0000002A:00000010:0001")],
        };
        SinkMessage Beat(long sentAt) => encoder.EncodeHeartbeat("a", "inc1", new Lsn(0x2A, 0x10, 1), DateTimeOffset.UtcNow, new Lsn(0x2A, 0x10, 1), TimeSpan.FromSeconds(60), sentAt);
        var beat = Beat(1);
        Assert.Equal(("a/_heartbeat", "cdc.s.a._heartbeat"), (beat.Key, beat.Destination));
        Assert.StartsWith(query.IdPrefix, beat.MessageId, StringComparison.Ordinal);
        await SendAsync(sink, Changed("c1", "c"));
        await SendAsync(sink, Changed("c2", "u"));
        await SendAsync(sink, beat);
        await SendAsync(sink, Beat(2));
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = query }, CancellationToken.None);
        Assert.True(held["a"] is { Newest.MessageId: var newest, Later: null, Failure: null } && newest == query.IdPrefix + "c2", $"{held["a"]}");
        Assert.Equal(sink.ReceiptOf("a"), held["a"].Newest!.Receipt); // a heartbeat is no receipt
        var wide = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = query with { Destinations = "cdc.s.a.>" } }, CancellationToken.None);
        Assert.True(wide["a"] is { Newest.MessageId: var past, Later: null, Failure: null } && past == query.IdPrefix + "c2", $"{wide["a"]}");
        // the stream kept one heartbeat (rolled up), and it is the newest message on the database's subjects
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var stream = await new NatsJSContext(nats).GetStreamAsync("T");
        var last = await stream.GetAsync(new StreamMsgGetRequest { LastBySubj = "cdc.s.a.>" });
        Assert.Equal("cdc.s.a._heartbeat", last.Message?.Subject);
    }

    /// <summary>A change as the encoder makes it, with the id and the commit position of a real one (the stream keeps the position in the id only).</summary>
    private static SinkMessage Committed(string db, uint block, string identity = "1")
    {
        var commit = new Lsn(0x2F, block, 3);
        return new()
        {
            Database = db, Stream = $"{db}#{identity}", Position = SqlServerPosition.Of(commit, 0), Destination = $"cdc.s.{EventEncoder.Token(db)}.dbo.t1", Key = db,
            MessageId = $"{db}:{identity}:{commit}:0", Payload = Encoding.UTF8.GetBytes(commit.ToString()),
            Headers = [new("lm-db", EventEncoder.HeaderValue(db)), new("lm-table", "dbo.t1"), new("lm-op", "c"), new("lm-commit-lsn", commit.ToString())],
        };
    }

    /// <summary>
    /// A change sent again (its acknowledgement was lost): inside the stream's duplicate window JetStream drops it; after the window it stores it again,
    /// after newer ones (*measured*, nats-server 2.15.3, a window of 2 s). Changes A and B, a position saved before A (what a backup taken between A and B
    /// holds), A sent again after the window and B inside it: the stream ends A, B, A. Read back from its last message the newest change is B, with the
    /// receipt saved with the position as the bound, with the position alone (a receipt of another stream says nothing), and with neither; B's receipt is
    /// the stream's. Before, the answer was the last change, A, and a whole-server restore to a backup between A and B was compared with A and went
    /// unnoticed (design.md, "Not covered", which this test measured then). Inside the window the answer was B before, too.
    /// <para>And why the receipt is the bound when the stream stands by it: a database whose position was saved at its change 0x1A0 (the receipt that
    /// change's), 0x1B0 and 0x1C0 stored after it, then 0x1A0 sent again after the window (the stream went back below the position: a destination that lost
    /// what came after them is sent again from its safe position) and stored after them. Read back to the receipt the newest change is 0x1C0; the position
    /// alone ends the read at the 0x1A0 sent again, and so does a receipt whose sequence holds another message.</para>
    /// </summary>
    [Fact]
    public async Task A_change_sent_again_after_the_duplicate_window_does_not_hide_a_newer_one()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(duplicateWindow: 2);
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Committed("a", 0x100));
        var saved = sink.ReceiptOf("a")!;
        var at = SqlServerPosition.Of(new Lsn(0x2F, 0x100, 3), int.MaxValue); // as EventEncoder.QueryOf asks with that position
        await SendAsync(sink, Committed("b", 0x180));
        await SendAsync(sink, Committed("b", 0x1A0));
        var savedB = sink.ReceiptOf("b")!;
        async Task<StreamHolding> AskAsync(string db, string? receipt, StreamPosition? storedAt) =>
            (await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { [db] = Ask(db, receipt: receipt) with { StoredAt = storedAt } }, CancellationToken.None))[db];
        var (a, b) = (Committed("a", 0x200), Committed("a", 0x210));
        await SendAsync(sink, a);
        await Task.Delay(TimeSpan.FromSeconds(3));
        await SendAsync(sink, b);
        await SendAsync(sink, a); // after the window: stored again
        await SendAsync(sink, b); // inside it: dropped
        await SendAsync(sink, Committed("b", 0x1B0));
        await SendAsync(sink, Committed("b", 0x1C0));
        await SendAsync(sink, Committed("b", 0x1A0)); // after the window: stored again
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        var stream = await new NatsJSContext(nats).GetStreamAsync("T");
        Assert.Equal(9UL, stream.Info.State.LastSeq); // B sent again was dropped
        async Task<string> LastAsync(string db) => (await stream.GetAsync(new StreamMsgGetRequest { LastBySubj = $"cdc.s.{db}.>" })).Message?.Hdrs is { } hdrs
            ? Encoding.UTF8.GetString(Convert.FromBase64String(hdrs)) : "";
        Assert.True((await LastAsync("a")).Contains($"Nats-Msg-Id: {a.MessageId}\r\n", StringComparison.Ordinal), "the premise: the stream's last message of a is A");
        Assert.True((await LastAsync("b")).Contains($"Nats-Msg-Id: {Committed("b", 0x1A0).MessageId}\r\n", StringComparison.Ordinal), "the premise: b's last message is 0x1A0");
        foreach (var (receipt, storedAt) in new (string? Receipt, StreamPosition? StoredAt)[] { (saved, at), ("js|T|1|1|other", at), (null, at), (null, null) })
        {
            var held = await AskAsync("a", receipt, storedAt);
            Assert.True(held is { Newest.MessageId: var id, Later: null, Failure: null } && id == b.MessageId, $"{receipt} {storedAt}: {held}");
            Assert.Equal(b.Position, held.Newest!.Position);
            Assert.Equal(ReceiptState.Present, (await sink.VerifyAsync(new Dictionary<string, string> { ["a"] = held.Newest.Receipt! }, CancellationToken.None))["a"]);
            Assert.EndsWith($"|{b.MessageId}", held.Newest.Receipt!, StringComparison.Ordinal);
        }
        var atB = SqlServerPosition.Of(new Lsn(0x2F, 0x1A0, 3), int.MaxValue);
        Assert.Equal(Committed("b", 0x1C0).MessageId, (await AskAsync("b", savedB, atB)).Newest?.MessageId);
        Assert.Equal(Committed("b", 0x1A0).MessageId, (await AskAsync("b", null, atB)).Newest?.MessageId); // what the position alone says
        // a receipt whose sequence holds another message (a stream that went back and was written again) bounds nothing: the position does
        var p = savedB.Split('|');
        Assert.Equal(Committed("b", 0x1A0).MessageId, (await AskAsync("b", string.Join('|', p[0], p[1], p[2], p[3], "b:1:another"), atB)).Newest?.MessageId);
    }

    /// <summary>Two databases whose names come to the same subject (<c>x.y</c> and <c>x_y</c>): a message says whose it is (lm-db), so the newest one is
    /// told for its own database; for the other the answer is ambiguous and left out (cannot tell). The walk back past a load of the first passes over the
    /// other's change to its own (before the read back became the way of a start, it gave up there and could not tell).</summary>
    [Fact]
    public async Task Two_databases_that_share_a_subject_cannot_be_told_apart()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        Assert.Equal(Destinations("x.y"), Destinations("x_y"));
        await SendAsync(sink, Change("u1", "x_y", "t"));
        await SendAsync(sink, Change("d1", "x.y", "t"));
        var held = await sink.NewestChangesAsync(new[] { "x.y", "x_y" }.ToDictionary(d => d, d => Ask(d)), CancellationToken.None);
        Assert.Equal("x.y:1:d1", held["x.y"].Newest!.MessageId);
        Assert.False(held.ContainsKey("x_y"));
        await SendAsync(sink, Change("u2", "x_y", "t"));
        await SendAsync(sink, Change("d-r", "x.y", "t", "r"));
        held = await sink.NewestChangesAsync(new[] { "x.y", "x_y" }.ToDictionary(d => d, d => Ask(d)), CancellationToken.None);
        Assert.Equal("x.y:1:d1", held["x.y"].Newest!.MessageId);
        Assert.False(held.ContainsKey("x_y"));
    }

    /// <summary>The same two databases, with changes whose ids say where they are: x.y's newest change is stored after the receipt its position was saved
    /// with, and x_y's change between them. Read back to the receipt past x_y's, the answer is x.y's newest change; giving up at x_y's change (as the walk
    /// back past a load did) would make a database told in one request before (its newest message its own change) one that is not compared.</summary>
    [Fact]
    public async Task A_change_of_another_database_on_the_same_subject_is_passed_over_on_the_way_back()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Committed("x.y", 0x100));
        var saved = sink.ReceiptOf("x.y")!;
        await SendAsync(sink, Committed("x_y", 0x150));
        await SendAsync(sink, Committed("x.y", 0x200));
        var query = Ask("x.y", receipt: saved) with { StoredAt = SqlServerPosition.Of(new Lsn(0x2F, 0x100, 3), int.MaxValue) };
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["x.y"] = query }, CancellationToken.None);
        Assert.True(held.TryGetValue("x.y", out var answer) && answer is { Failure: null, Later: null } && answer.Newest?.MessageId == Committed("x.y", 0x200).MessageId, $"{answer}");
    }

    /// <summary>
    /// A fetch that delivers nothing before the end of the window it reads is no answer: the message at the window's end is there, it has not come yet (a
    /// slow server, a stream leader just elected; the test makes fetches deliver nothing, <see cref="JetStreamSink.Slow"/>). The database's newest change
    /// is in the first window, behind 100 rows of a load. Two fetches that deliver nothing: waited for again, longer, and the right answer comes. Every fetch
    /// delivers nothing: no answer (Failure), never "none" or an older change. Found by a review (before, an empty fetch was taken for the end of the
    /// window, and the walk went on to older windows: here it came back with "none").
    /// </summary>
    [Fact]
    public async Task A_fetch_that_delivers_nothing_is_no_answer()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink();
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Change("c1", "a", "t1"));
        await SendAsync(sink, [Change("begin", "a", "t1", "l"), .. Enumerable.Range(0, 100).Select(i => Change($"r{i}", "a", "t1", "r")), Change("end", "a", "t1", "l")]);
        async Task<StreamHolding> AskAsync() => (await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a") }, CancellationToken.None))["a"];
        var empty = 0;
        try
        {
            JetStreamSink.Slow = () => Interlocked.Increment(ref empty) <= 2;
            var twice = await AskAsync();
            Assert.True(twice.Failure is null && twice.Newest?.MessageId == "a:1:c1", $"after two fetches that delivered nothing: {twice}");
            JetStreamSink.Slow = () => true;
            var never = await AskAsync();
            Assert.True(never.Failure is not null && never.Newest is null && never.Later is null, $"no fetch delivered anything: {never}");
        }
        finally { JetStreamSink.Slow = null; }
        Assert.Equal("a:1:c1", (await AskAsync()).Newest?.MessageId);
    }

    /// <summary>
    /// A load of more than <see cref="JetStreamSink.LookBackLimit"/> rows behind a quiet database's newest change: how long a start takes to find that it cannot
    /// tell (measured here; the rows are published on keys of their own so that they go out in parallel). It is said, not taken for "none".
    /// </summary>
    [Fact]
    public async Task What_a_look_back_past_a_large_load_costs()
    {
        if (Exe is null) return;
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 30);
        await sink.StartAsync(CancellationToken.None);
        await SendAsync(sink, Change("c1", "a", "t1"));
        var rows = JetStreamSink.LookBackLimit + 1000;
        foreach (var chunk in Enumerable.Range(0, rows).Chunk(5000))
            await (await sink.SendAsync([.. chunk.Select(i => { var m = Change($"r{i}", "a", "t1", "r"); return new SinkMessage { Database = m.Database, Destination = m.Destination, Key = $"a/{i % 64}", MessageId = m.MessageId, Payload = m.Payload, Headers = m.Headers }; })], CancellationToken.None)).WaitAsync(TimeSpan.FromMinutes(5));
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["a"] = Ask("a") }, CancellationToken.None);
        sw.Stop();
        Console.WriteLine($"{rows} rows of a load behind the newest change: answered in {sw.Elapsed.TotalSeconds:0.0} s ({(held.ContainsKey("a") ? held["a"].ToString() : "it cannot tell")})");
        Assert.False(held.ContainsKey("a"), "more than the limit behind the newest change: it cannot tell");
    }

    private sealed class GapList(List<CaptureGap> gaps) : IGapLog
    {
        public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct) { lock (gaps) gaps.Add(gap); return Task.CompletedTask; }
    }

    /// <summary>The ids of the changes of dbo.t the stream holds (each message once), with the begin position of their transaction.</summary>
    private async Task<List<(int Id, Lsn Begin, string Incarnation)>> ChangesAsync() => (await StoredAsync()).DistinctBy(m => m.Id).Select(m => System.Text.Json.JsonDocument.Parse(m.Data).RootElement)
        .Where(m => m.GetProperty("op").GetString() is "c" or "u" or "d")
        .Select(m => (m.GetProperty("after").GetProperty("id").GetInt32(), Lsn.Parse(m.GetProperty("source").GetProperty("begin_lsn").GetString()), m.GetProperty("source").GetProperty("incarnation").GetString()!)).ToList();

    /// <summary>
    /// The control: an engine that stops and starts again, cleanly and as after a crash (its position behind what the stream holds, so that the change
    /// there is compared with the log), compares every time and never takes it for a server that went back: no gap, the same identity, each change once.
    /// </summary>
    [Fact]
    public async Task An_ordinary_restart_is_never_taken_for_a_server_that_went_back()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        var gaps = new List<CaptureGap>();
        try
        {
            var store = new MemoryCheckpointStore();
            async Task<(CaptureEngine Engine, JetStreamSink Sink)> RunAsync()
            {
                var sink = Sink();
                var engine = new CaptureEngine(new CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(1),
                    Settings = new CaptureSettings { StartPosition = StartPosition.Earliest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new GapList(gaps),
                }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                return (engine, sink);
            }
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await ChangesAsync()).Any(c => c.Id == id); i++) await Task.Delay(20);
            }
            async Task SavedAsync(CaptureEngine engine)
            {
                for (var i = 0; i < 200 && (await store.LoadAsync(db, CancellationToken.None))?.LastCommitLsn < engine.Captures.Single().AcknowledgedCommit; i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            for (var id = 1; id <= 3; id++) await InsertAsync(id);
            await SavedAsync(engine);
            var incarnation = (await store.LoadAsync(db, CancellationToken.None))!.Incarnation;
            await engine.DisposeAsync(); await sink.DisposeAsync(); // a clean stop saves the position: the stream's newest change is at it
            (engine, sink) = await RunAsync();
            await InsertAsync(4);
            await SavedAsync(engine);
            var behind = (await store.LoadAsync(db, CancellationToken.None))!;
            await InsertAsync(5);
            await InsertAsync(6);
            await SavedAsync(engine);
            await engine.DisposeAsync(); await sink.DisposeAsync();
            store = new MemoryCheckpointStore(); // as after a crash: the position that was saved last is behind what the stream holds
            await store.SaveAsync([behind], CancellationToken.None);
            (engine, sink) = await RunAsync();
            await InsertAsync(7);
            await SavedAsync(engine);
            var now = (await store.LoadAsync(db, CancellationToken.None))!;
            await engine.DisposeAsync(); await sink.DisposeAsync();
            Assert.Empty(gaps);
            Assert.Equal(incarnation, now.Incarnation);
            Assert.Equal([1, 2, 3, 4, 5, 6, 7], (await ChangesAsync()).Select(c => c.Id));
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }

    /// <summary>
    /// The stream comes back from a copy of its directory made before the safe position (a backup older than the release interval, or its host restored
    /// from older disks): it lost more than what was published since the safe position, and the log behind that was released. The receipt says that it lost
    /// what it acknowledged; its newest change says how much: the engine goes back to that change's transaction, read again from its beginning, and every
    /// change is in the stream again. With the log backed up after the releases (and long enough for whole VLFs to go), what the log no longer has is a
    /// recorded gap (Unknown), and the rest is published again. (Before, it went back to the safe position only, and nothing said what was missing.)
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_a_stream_restored_from_before_the_safe_position_lost_is_published_again(bool logBackedUp)
    {
        if (Exe is null) return;
        await StartServerAsync();
        var db = await TestServer.CreateDatabaseAsync(Backups.Ddl, "t");
        var copy = _dir + "-copy";
        var gaps = new List<CaptureGap>();
        try
        {
            var store = new MemoryCheckpointStore();
            async Task<(CaptureEngine Engine, JetStreamSink Sink)> RunAsync()
            {
                var sink = Sink();
                var engine = new CaptureEngine(new CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(1),
                    Settings = new CaptureSettings { StartPosition = StartPosition.Earliest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = new GapList(gaps),
                }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                return (engine, sink);
            }
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await ChangesAsync()).Any(c => c.Id == id); i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            await InsertAsync(1);
            await InsertAsync(2);
            StopServer(); CopyDirectory(_dir, copy); await StartServerAsync(); // the copy: changes 1 and 2
            for (var id = 3; id <= 6; id++) { await InsertAsync(id); await Task.Delay(2200); } // several looks: the safe position moves on, the log behind it is released
            var before = await ChangesAsync();
            var position = (await store.LoadAsync(db, CancellationToken.None))!;
            var released = engine.Captures.Single().ReleasedThrough;
            Assert.True(position.Safe is { } s && released > before.Single(c => c.Id == 3).Begin && s.CommitLsn > released, $"safe {position.Safe?.CommitLsn}, released through {released}"); // the premise
            await engine.DisposeAsync(); await sink.DisposeAsync();
            if (logBackedUp)
            {
                for (var i = 0; i < 2; i++)
                    await TestServer.ExecAsync("INSERT dbo.noise (pad) SELECT TOP (1500) 'x' FROM sys.all_objects a CROSS JOIN sys.all_objects b; TRUNCATE TABLE dbo.noise; CHECKPOINT; BACKUP LOG [" + db + "] TO DISK = 'NUL';", db);
                Assert.True((await ThrowawayLab.LogAsync(db)).Min > before.Single(c => c.Id == 2).Begin, "the log was not truncated behind the changes the stream lost");
            }
            StopServer(); Directory.Delete(_dir, recursive: true); Directory.Move(copy, _dir); await StartServerAsync();
            Assert.Equal([1, 2], (await ChangesAsync()).Select(c => c.Id));
            (engine, sink) = await RunAsync();
            await InsertAsync(7);
            var after = await ChangesAsync();
            var min = (await ThrowawayLab.LogAsync(db)).Min;
            await engine.DisposeAsync(); await sink.DisposeAsync();
            var missing = Enumerable.Range(1, 7).Except(after.Select(c => c.Id)).ToList();
            if (!logBackedUp)
            {
                Assert.Empty(gaps);
                Assert.Empty(missing);
            }
            else
            {
                Assert.True(gaps.Count == 1 && gaps[0].Continuity == LogContinuity.Unknown, string.Join(" | ", gaps));
                // only what the log no longer had is missing, and it is inside the gap
                Assert.All(missing, id => Assert.True(before.Single(c => c.Id == id).Begin < min, $"change {id} is missing, and its transaction is still in the log"));
            }
            Assert.Single(after.Select(c => c.Incarnation).Distinct()); // the same stream: the destination went back, not the server
        }
        finally
        {
            await TestServer.DropDatabaseAsync(db);
            try { Directory.Delete(copy, recursive: true); } catch (DirectoryNotFoundException) { }
        }
    }

    /// <summary>Outages at any moment, sending again as the pipeline does: what is stored, taking the last copy of each message, is what was
    /// sent, in order - with a duplicate window so short that it does not help.</summary>
    [Fact]
    public void Whatever_the_server_does_the_last_copies_are_in_order() => Property.Test(tc => Blocking.Run(() => OutagesAsync(tc)), new Settings { TestCases = TestServer.Cases(6), SuppressHealthCheck = HealthCheck.TooSlow });

    private async Task OutagesAsync(TestCase tc)
    {
        if (Exe is null) return;
        if (_server is not null) StopServer();
        try { Directory.Delete(_dir, recursive: true); } catch (DirectoryNotFoundException) { }
        await StartServerAsync();
        await using var sink = Sink(ackTimeout: 0.4, duplicateWindow: 0.2);
        await sink.StartAsync(CancellationToken.None);
        var sent = 0;
        for (var steps = tc.Draw(Generators.Integers().Min(2).Max(6), "steps"); steps > 0; steps--)
        {
            var batch = Enumerable.Range(sent, tc.Draw(Generators.Integers().Min(1).Max(40), "messages")).Select(i => Msg("m" + i)).ToArray();
            sent += batch.Length;
            var kill = tc.Draw(Generators.Integers().Min(0).Max(40), "killAfterMs");
            var down = tc.Draw(Generators.Integers().Min(0).Max(900), "downMs");
            var sending = SendUntilAsync(sink, batch);
            if (tc.Draw(Generators.Booleans(), "outage"))
            {
                await Task.Delay(kill);
                StopServer();
                await Task.Delay(down);
                await StartServerAsync();
            }
            await sending;
        }
        await Task.Delay(600); // anything late would come now
        var stored = (await StoredAsync()).Select(s => int.Parse(s.Id[1..], System.Globalization.CultureInfo.InvariantCulture)).ToList();
        var lastCopies = stored.Select((id, at) => (id, at)).GroupBy(x => x.id).Select(g => (g.Key, At: g.Max(x => x.at))).OrderBy(x => x.At).Select(x => x.Key).ToList();
        Assert.Equal(Enumerable.Range(0, sent), lastCopies);
    }
}
