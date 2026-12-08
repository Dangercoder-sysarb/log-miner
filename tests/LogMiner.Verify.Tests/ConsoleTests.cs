using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using LogMiner.Tests;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace LogMiner.Verify.Tests;

/// <summary>The real logminer-verify.exe over a stream in a real nats-server. Skipped (passes trivially) when no nats-server is found
/// (LOGMINER_NATS_SERVER, or ~/tools/nats-server).</summary>
#pragma warning disable CA1001
public sealed class ConsoleTests : IDisposable
{
    private static readonly string? Exe = Environment.GetEnvironmentVariable("LOGMINER_NATS_SERVER")
        ?? (Directory.Exists(Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), "tools", "nats-server"))
            ? Directory.GetFiles(Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), "tools", "nats-server"), "nats-server*.exe", SearchOption.AllDirectories).FirstOrDefault() : null);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "lm-verify-" + Guid.NewGuid().ToString("N"));
    private readonly int _port = FreePort();
    private Process? _server;

    private static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private string Url => $"nats://127.0.0.1:{_port}";

    private async Task StartServerAsync()
    {
        Directory.CreateDirectory(_dir);
        _server = Process.Start(new ProcessStartInfo(Exe!, $"-a 127.0.0.1 -p {_port} -js -sd \"{_dir}\"") { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true })!;
        _server.BeginErrorReadLine(); _server.BeginOutputReadLine();
        for (var i = 0; i < 200; i++)
        {
            try { using var c = new TcpClient(); await c.ConnectAsync(IPAddress.Loopback, _port); return; }
            catch (SocketException) { await Task.Delay(25); }
        }
        throw new TimeoutException("nats-server did not start");
    }

    public void Dispose()
    {
        if (_server is not null) { _server.Kill(); _server.WaitForExit(); _server.Dispose(); }
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }

    private static async Task<(int ExitCode, string Output, string Error)> RunAsync(params string[] args)
    {
        var info = new ProcessStartInfo(Path.Combine(AppContext.BaseDirectory, "logminer-verify.exe")) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, StandardOutputEncoding = Encoding.UTF8 };
        foreach (var a in args) info.ArgumentList.Add(a);
        using var p = Process.Start(info)!;
        var (output, error) = (p.StandardOutput.ReadToEndAsync(), p.StandardError.ReadToEndAsync());
        await p.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(60));
        return (p.ExitCode, await output, await error);
    }

    /// <summary>A history of some size, the same every time: tables loaded, changed, loaded again, with everything the generator does.</summary>
    private static (Sim Sim, int Loads) History()
    {
        var random = new Random(20261125);
        var sim = new Sim(new Tape([.. Enumerable.Range(0, 3000).Select(_ => random.Next(1_000_000))]));
        sim.Run();
        sim.Settle();
        return (sim, sim.Settle());
    }

    [Fact]
    public async Task A_clean_stream_is_verified_and_one_with_a_message_deleted_is_not()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var (sim, loads) = History();
        var stream = sim.Out;
        // a change whose loss anybody can see, by the oracle
        var lost = Enumerable.Range(0, loads).Last(i =>
        {
            if (!stream[i].IsChange || !stream[i].Table.Keyed || stream.Count(e => e.Id == stream[i].Id) > 1) return false;
            var oracle = new Oracle();
            for (var j = 0; j < loads; j++) if (j != i) oracle.Add(stream[j]);
            oracle.CompareWithTables(sim.Dbs.SelectMany(d => d.Tables));
            return oracle.Seen is not null;
        });

        var sequences = new ulong[stream.Count];
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 }))
        {
            var js = new NatsJSContext(nats);
            // what is delivered twice is stored twice, as when it comes again after the server's duplicate window
            await js.CreateStreamAsync(new StreamConfig("CDC", ["cdc.>", "other.>"]) { DuplicateWindow = TimeSpan.FromMilliseconds(100) });
            await js.PublishAsync("other.thing", "not for the verifier"u8.ToArray());
            var seen = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            for (var i = 0; i < stream.Count; i++)
            {
                if (seen.TryGetValue(stream[i].Id, out var at) && DateTime.UtcNow - at < TimeSpan.FromMilliseconds(400)) await Task.Delay(400);
                var ack = await js.PublishAsync(stream[i].Subject, stream[i].Payload, headers: new NatsHeaders { ["Nats-Msg-Id"] = stream[i].Id, ["lm-op"] = stream[i].Op.ToString() });
                ack.EnsureSuccess();
                Assert.False(ack.Duplicate, $"message {i} was dropped as a duplicate");
                (sequences[i], seen[stream[i].Id]) = (ack.Seq, DateTime.UtcNow);
            }
        }

        var clean = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(clean.ExitCode == 0, clean.Output + clean.Error);
        // a table without a key cannot be verified, and the program says so instead of "verified"
        var keyless = stream.Any(e => e.Op != 'l' && !e.Table.Keyed);
        Assert.Contains(keyless ? "RESULT: no difference; not every table is verified" : "RESULT: verified", clean.Output, StringComparison.Ordinal);
        Assert.Equal(keyless, clean.Output.Contains("cannot be verified - ", StringComparison.Ordinal));
        Assert.Contains("baseline: first complete load at stream sequence", clean.Output, StringComparison.Ordinal);
        Assert.Contains($"{stream.Count} messages", clean.Output, StringComparison.Ordinal);
        Assert.DoesNotContain("DIFFERENT;", clean.Output.Replace("0 DIFFERENT;", "", StringComparison.Ordinal), StringComparison.Ordinal);

        var json = await RunAsync("--url", Url, "--stream", "CDC", "--subject", "cdc.>", "--json", "--strict");
        Assert.True(json.ExitCode == (keyless ? 3 : 0), json.Output + json.Error);
        using (var doc = JsonDocument.Parse(json.Output))
        {
            Assert.Equal((true, stream.Count, 0), (doc.RootElement.GetProperty("clean").GetBoolean(), doc.RootElement.GetProperty("messages").GetInt32(), doc.RootElement.GetProperty("differences").GetInt32()));
            Assert.Equal(sim.Dbs.Sum(d => d.Tables.Count), doc.RootElement.GetProperty("tables").GetArrayLength());
        }

        // only one database's subjects: the others are not looked at
        var one = await RunAsync("--url", Url, "--stream", "CDC", "--subject", sim.Out[0].Subject, "--json");
        using (var doc = JsonDocument.Parse(one.Output)) Assert.Equal((0, 1), (one.ExitCode, doc.RootElement.GetProperty("tables").GetArrayLength()));

        // nothing was written: the stream is as it was, and no consumer is left
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
        {
            var js = new NatsJSContext(nats);
            var info = (await js.GetStreamAsync("CDC")).Info;
            Assert.Equal(((long)stream.Count + 1, 0L), (info.State.Messages, info.State.ConsumerCount));
            Assert.True((await js.DeleteMessageAsync("CDC", new StreamMsgDeleteRequest { Seq = sequences[lost] })).Success);
        }

        var damaged = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(damaged.ExitCode == 1, $"deleted: {stream[lost]}\n{damaged.Output}{damaged.Error}");
        Assert.Contains("RESULT: DIFFERENT", damaged.Output, StringComparison.Ordinal);
        Assert.Contains("1 message(s) inside the stream are gone", damaged.Output, StringComparison.Ordinal);
        Assert.Contains($"{stream[lost].Table.Db.Server}/{stream[lost].Table.Db.Name}/{stream[lost].Table.Schema}.{stream[lost].Table.Name}: DIFFERENT", damaged.Output, StringComparison.Ordinal);
    }

    /// <summary>
    /// A stream that allows roll-ups and keeps only the newest heartbeat of each database has a hole wherever a heartbeat it replaced was. The server keeps no
    /// subject of what it removed (measured on nats-server 2.15.3: the deleted sequences, and "no message found" for each), so those cannot be told from
    /// a deleted change, and they are not called gone; a change that is missing is still found by the comparisons. Found by a review: with roll-ups, "inside
    /// the stream are gone" came on every run.
    /// </summary>
    [Fact]
    public async Task Heartbeats_a_roll_up_replaced_are_not_called_gone()
    {
        if (Exe is null) return;
        await StartServerAsync();
        var (sim, loads) = History();
        var stream = sim.Out;
        var lost = Enumerable.Range(0, loads).Last(i =>
        {
            if (!stream[i].IsChange || !stream[i].Table.Keyed || stream.Count(e => e.Id == stream[i].Id) > 1) return false;
            var oracle = new Oracle();
            for (var j = 0; j < loads; j++) if (j != i) oracle.Add(stream[j]);
            oracle.CompareWithTables(sim.Dbs.SelectMany(d => d.Tables));
            return oracle.Seen is not null;
        });
        var sequences = new ulong[stream.Count];
        var beats = 0;
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 }))
        {
            var js = new NatsJSContext(nats);
            await js.CreateStreamAsync(new StreamConfig("CDC", ["cdc.>"]) { DuplicateWindow = TimeSpan.FromMilliseconds(100), AllowRollupHdrs = true });
            var seen = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            for (var i = 0; i < stream.Count; i++)
            {
                if (seen.TryGetValue(stream[i].Id, out var at) && DateTime.UtcNow - at < TimeSpan.FromMilliseconds(400)) await Task.Delay(400);
                var ack = await js.PublishAsync(stream[i].Subject, stream[i].Payload, headers: new NatsHeaders { ["Nats-Msg-Id"] = stream[i].Id, ["lm-op"] = stream[i].Op.ToString() });
                ack.EnsureSuccess();
                (sequences[i], seen[stream[i].Id]) = (ack.Seq, DateTime.UtcNow);
                if (i % 40 != 39) continue;
                // a heartbeat of the database, rolled up: the stream keeps the newest of its subject (four parts: never a table's)
                var db = stream[i].Table.Db;
                var subject = "cdc." + string.Join(".", new[] { db.Server, db.Name }.Select(p => new string([.. p.Select(c => char.IsAsciiLetterOrDigit(c) ? c : '_')]))) + "._heartbeat";
                var beat = $$"""{"op":"h","key":null,"before":null,"after":null,"source":{"server":{{Sim.Quote(db.Server)}},"db":{{Sim.Quote(db.Name)}},"incarnation":"X","lsn":"00000001:00000001:0001"},"heartbeat":{"read_at":"2026-12-06T10:15:00.125Z","last_commit_lsn":null,"interval_ms":60000},"ts_ms":{{i}}}""";
                (await js.PublishAsync(subject, Encoding.UTF8.GetBytes(beat), headers: new NatsHeaders { ["Nats-Msg-Id"] = $"hb{i}", ["Nats-Rollup"] = "sub" })).EnsureSuccess();
                beats++;
            }
            var state = (await js.GetStreamAsync("CDC")).Info.State;
            Assert.True(state.NumDeleted > 0, $"{beats} heartbeats, {state.NumDeleted} deleted"); // the ones that were replaced
        }

        var rolled = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(rolled.ExitCode == 0, rolled.Output + rolled.Error);
        Assert.DoesNotContain("are gone", rolled.Output, StringComparison.Ordinal);
        Assert.Contains("message(s) inside the stream are not there any more: it allows roll-ups and keeps only the newest heartbeat of each database", rolled.Output, StringComparison.Ordinal);
        Assert.Contains("heartbeat(s) passed over", rolled.Output, StringComparison.Ordinal);

        // a change deleted besides: the comparisons find it, and the holes are still not called gone
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            Assert.True((await new NatsJSContext(nats).DeleteMessageAsync("CDC", new StreamMsgDeleteRequest { Seq = sequences[lost] })).Success);
        var damaged = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(damaged.ExitCode == 1, $"deleted: {stream[lost]}\n{damaged.Output}{damaged.Error}");
        Assert.Contains("RESULT: DIFFERENT", damaged.Output, StringComparison.Ordinal);
        Assert.DoesNotContain("are gone", damaged.Output, StringComparison.Ordinal);
    }

    /// <summary>How fast the program reads a stream from a server on this machine: the number goes to perf-console.txt beside the tests.</summary>
    [Fact]
    public async Task A_stream_of_a_hundred_thousand_messages_is_read_to_its_end()
    {
        if (Exe is null) return;
        await StartServerAsync();
        const int Rows = 50_000;
        static string Image(int id, int version) => $"{{\"id\":{id},\"customer\":{id % 5021},\"status\":\"{(version == 0 ? "open" : "shipped")}\",\"amount\":\"{id % 1000}.{version:D2}\"}}";
        static string Source(string rest) => $"\"source\":{{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"06E4\",\"schema\":\"dbo\",\"table\":\"orders\",\"lsn\":\"0000002A:00000001:0001\"{rest}}}";
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
        {
            var js = new NatsJSContext(nats);
            await js.CreateStreamAsync(new StreamConfig("CDC", ["cdc.>"]));
            var acks = new List<Task>();
            async Task SendAsync(string json)
            {
                acks.Add(js.PublishAsync("cdc.srv.db.dbo.orders", Encoding.UTF8.GetBytes(json)).AsTask());
                if (acks.Count == 500) { await Task.WhenAll(acks); acks.Clear(); }
            }
            // a load, every row changed once, and a second load that is compared with all of it
            await SendAsync($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L1\",\"phase\":\"begin\"}},{Source(",\"snapshot\":\"L1\"")}}}");
            for (var i = 0; i < Rows; i++) await SendAsync($"{{\"op\":\"r\",\"key\":{{\"id\":{i}}},\"before\":null,\"after\":{Image(i, 0)},{Source(",\"snapshot\":\"L1\"")}}}");
            await SendAsync($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L1\",\"phase\":\"end\",\"rows\":{Rows}}},{Source(",\"snapshot\":\"L1\"")}}}");
            for (var i = 0; i < Rows; i++) await SendAsync($"{{\"op\":\"u\",\"key\":{{\"id\":{i}}},\"before\":{Image(i, 0)},\"after\":{Image(i, 1)},{Source($",\"commit_lsn\":\"0000002A:{i + 16:X8}:0001\",\"seq\":0")}}}");
            await SendAsync($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L2\",\"phase\":\"begin\"}},{Source(",\"snapshot\":\"L2\"")}}}");
            for (var i = 0; i < Rows; i++) await SendAsync($"{{\"op\":\"r\",\"key\":{{\"id\":{i}}},\"before\":null,\"after\":{Image(i, 1)},{Source(",\"snapshot\":\"L2\"")}}}");
            await SendAsync($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L2\",\"phase\":\"end\",\"rows\":{Rows}}},{Source(",\"snapshot\":\"L2\"")}}}");
            await Task.WhenAll(acks);
        }
        var clock = Stopwatch.StartNew();
        var run = await RunAsync("--url", Url, "--stream", "CDC");
        var seconds = clock.Elapsed.TotalSeconds;
        Assert.True(run.ExitCode == 0, run.Output + run.Error);
        Assert.Contains("RESULT: verified", run.Output, StringComparison.Ordinal);
        Assert.Contains($"{3 * Rows + 4} messages", run.Output, StringComparison.Ordinal);
        Assert.Contains($"rows in state {Rows} ", run.Output, StringComparison.Ordinal);
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "perf-console.txt"), FormattableString.Invariant($"{3 * Rows + 4} messages from a local nats-server in {seconds:F1} s, start of the process included: {(3 * Rows + 4) / seconds:F0} messages/s"));
    }

    /// <summary>A table that empties more keys before its first load ends than --emptied-keys allows is not fully checked: the program says so on standard
    /// error when it happens, the report has it as "cannot be verified" from where to where (also after the loads that followed), --strict exits with
    /// 3, and with the default limit the same stream is verified.</summary>
    [Fact]
    public async Task A_table_not_fully_checked_is_said_so_and_is_never_verified()
    {
        if (Exe is null) return;
        await StartServerAsync();
        static string Source(string rest) => $"\"source\":{{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"06E4\",\"schema\":\"dbo\",\"table\":\"orders\",\"lsn\":\"0000002A:00000001:0001\"{rest}}}";
        static string Marker(string load, string phase, string rows = "") => $"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"{load}\",\"phase\":\"{phase}\"{rows}}},{Source($",\"snapshot\":\"{load}\"")}}}";
        static string Change(string op, int id, int block) => $"{{\"op\":\"{op}\",\"key\":{{\"id\":{id}}},\"before\":{(op == "d" ? $"{{\"id\":{id},\"v\":1}}" : "null")},\"after\":{(op == "c" ? $"{{\"id\":{id},\"v\":1}}" : "null")},{Source($",\"commit_lsn\":\"0000002A:{block:X8}:0001\",\"seq\":0")}}}";
        static string Row(string load) => $"{{\"op\":\"r\",\"key\":{{\"id\":9}},\"before\":null,\"after\":{{\"id\":9,\"v\":1}},{Source($",\"snapshot\":\"{load}\"")}}}";
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
        {
            var js = new NatsJSContext(nats);
            await js.CreateStreamAsync(new StreamConfig("CDC", ["cdc.>"]));
            // while the first load runs, three rows the stream never showed are deleted (one transaction each); then two loads
            string[] messages = [Marker("L1", "begin"), Change("d", 1, 16), Change("d", 2, 17), Change("d", 3, 18), Change("c", 9, 19), Marker("L1", "end", ",\"rows\":0"),
                Marker("L2", "begin"), Row("L2"), Marker("L2", "end", ",\"rows\":1"), Marker("L3", "begin"), Row("L3"), Marker("L3", "end", ",\"rows\":1")];
            foreach (var m in messages) (await js.PublishAsync("cdc.srv.db.dbo.orders", Encoding.UTF8.GetBytes(m))).EnsureSuccess();
        }
        var limited = await RunAsync("--url", Url, "--stream", "CDC", "--emptied-keys", "2");
        Assert.True(limited.ExitCode == 0, limited.Output + limited.Error);
        Assert.Contains("srv/db/dbo.orders: NOT FULLY CHECKED from stream sequence 5:", limited.Error, StringComparison.Ordinal);
        Assert.Contains("srv/db/dbo.orders: cannot be verified - not fully checked from stream sequence 5 to stream sequence 6 (", limited.Output, StringComparison.Ordinal);
        Assert.Contains("RESULT: no difference; not every table is verified", limited.Output, StringComparison.Ordinal);
        var strict = await RunAsync("--url", Url, "--stream", "CDC", "--emptied-keys", "2", "--strict", "--json");
        Assert.True(strict.ExitCode == 3, strict.Output + strict.Error);
        using (var doc = JsonDocument.Parse(strict.Output))
        {
            var table = doc.RootElement.GetProperty("tables")[0];
            Assert.Equal(("cannot_be_verified", 2), (table.GetProperty("verdict").GetString(), table.GetProperty("loads_compared").GetInt32()));
            Assert.StartsWith("not fully checked from stream sequence 5 to", table.GetProperty("not_fully_checked").GetString(), StringComparison.Ordinal);
        }
        var whole = await RunAsync("--url", Url, "--stream", "CDC", "--strict");
        Assert.True(whole.ExitCode == 0 && whole.Output.Contains("RESULT: verified", StringComparison.Ordinal) && !whole.Error.Contains("NOT FULLY CHECKED", StringComparison.Ordinal), whole.Output + whole.Error);
        Assert.Equal(2, (await RunAsync("--url", Url, "--stream", "CDC", "--emptied-keys", "-1")).ExitCode);
        // the limit for all tables together says which limit it was
        var total = await RunAsync("--url", Url, "--stream", "CDC", "--emptied-keys-total", "2");
        Assert.True(total.ExitCode == 0 && total.Error.Contains("srv/db/dbo.orders: NOT FULLY CHECKED from stream sequence 5: the keys remembered for all tables whose loads had not ended reached 2 (--emptied-keys-total)", StringComparison.Ordinal), total.Output + total.Error);
        Assert.Equal(2, (await RunAsync("--url", Url, "--stream", "CDC", "--emptied-keys-total", "-1")).ExitCode);
    }

    [Fact]
    public async Task Usage_and_connection_problems_are_exit_code_2()
    {
        Assert.Equal(2, (await RunAsync()).ExitCode);
        Assert.Equal(2, (await RunAsync("--stream", "CDC", "--what")).ExitCode);
        Assert.Equal(2, (await RunAsync("--stream", "CDC", "--creds", Path.Combine(_dir, "none.creds"))).ExitCode);
        Assert.Equal(0, (await RunAsync("--help")).ExitCode);
        if (Exe is null) return;
        // nobody listens on this port
        var nobody = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(nobody.ExitCode == 2, nobody.Output + nobody.Error);
        await StartServerAsync();
        var none = await RunAsync("--url", Url, "--stream", "CDC");
        Assert.True(none.ExitCode == 2 && none.Error.Contains("cannot read stream CDC", StringComparison.Ordinal), none.Output + none.Error);
        // a stream with nothing in it: nothing to verify
        await using (var nats = new NatsConnection(new NatsOpts { Url = Url }))
            await new NatsJSContext(nats).CreateStreamAsync(new StreamConfig("CDC", ["cdc.>"]));
        var empty = await RunAsync("--url", Url, "--stream", "CDC", "--strict");
        Assert.True(empty.ExitCode == 0 && empty.Output.Contains("RESULT: nothing to verify", StringComparison.Ordinal), empty.Output + empty.Error);
    }
}
