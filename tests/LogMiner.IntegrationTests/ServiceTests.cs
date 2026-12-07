using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>The real logminer.exe, its databases and its NATS server: whatever is taken away, it comes back by itself and nothing is missing.</summary>
public sealed class ServiceTests : IAsyncLifetime, IDisposable
{
    private static readonly string? Nats = Executables.NatsServer;

    private readonly string _tag = Guid.NewGuid().ToString("N")[..8];
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "lm-svc-" + Guid.NewGuid().ToString("N"));
    private readonly int _port = FreePort();
    private readonly List<string> _databases = [];
    private readonly System.Text.StringBuilder _output = new();
    private Process? _nats, _service;

    private static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    private string State => $"lm_it_state_{_tag}";

    public async Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        await TestServer.ExecAsync($"CREATE DATABASE [{State}];");
        for (var i = 0; i < 3; i++)
        {
            var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
            await TestServer.ExecAsync($"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; ALTER DATABASE [{db}] MODIFY NAME = [lm_it_svc_{_tag}_{i}]; ALTER DATABASE [lm_it_svc_{_tag}_{i}] SET MULTI_USER;");
            _databases.Add($"lm_it_svc_{_tag}_{i}");
        }
    }

    private void StartNats()
    {
        _nats = Process.Start(new ProcessStartInfo(Nats!, $"-a 127.0.0.1 -p {_port} -js -sd \"{_dir}\"") { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true })!;
        _nats.BeginErrorReadLine(); _nats.BeginOutputReadLine();
    }

    private void StopNats() { _nats!.Kill(); _nats.WaitForExit(); _nats.Dispose(); _nats = null; }

    private void StartService(params (string Key, string Value)[] more)
    {
        var info = new ProcessStartInfo(Executables.Service) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, WorkingDirectory = _dir };
        (string, string)[] settings =
        [
            ("ServerName", "svc-" + _tag), ("ConnectionString", TestServer.ConnectionString()), ("Databases__0", $"lm_it_svc_{_tag}_*"), ("State__Database", State), ("SelfTest", "Off"),
            ("ReleaseIntervalMs", "500"), ("CheckpointIntervalMs", "200"), ("HealthLogIntervalSeconds", "1"), ("StartPosition", "Earliest"),
            ("HealthAddress", "127.0.0.1"), // this host only: a test build listening on every interface makes Windows' firewall ask, per build directory
            ("Sink__NatsJetStream__Url", $"nats://127.0.0.1:{_port}"), ("Sink__NatsJetStream__Stream", "SVC"), ("Sink__NatsJetStream__AckTimeoutSeconds", "2"), .. more,
        ];
        foreach (var (k, v) in settings) info.Environment["LogMiner__" + k] = v;
        _service = Process.Start(info)!;
        _service.OutputDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        _service.ErrorDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        _service.BeginOutputReadLine(); _service.BeginErrorReadLine();
    }

    private string Output { get { lock (_output) return _output.ToString(); } }

    private static async Task<(int Status, string Body)> GetAsync(int port, string path)
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        try { using var r = await http.GetAsync(new Uri($"http://127.0.0.1:{port}{path}")); return ((int)r.StatusCode, await r.Content.ReadAsStringAsync()); }
        catch (HttpRequestException ex) { return (0, ex.Message); }
    }

    private static async Task<string> UntilAsync(int port, string path, int status, string what, string says = "")
    {
        (int Status, string Body) got = (0, "");
        for (var i = 0; i < 200; i++)
        {
            got = await GetAsync(port, path);
            if (got.Status == status && got.Body.Contains(says, StringComparison.Ordinal)) return got.Body;
            await Task.Delay(100);
        }
        Assert.Fail($"{what}: {path} is {got.Status}: {got.Body}");
        return "";
    }

    /// <summary>What a pod's probes see: not ready while the destination is not there, ready as the active and as the standby one.</summary>
    [Fact]
    public async Task Probes_and_metrics()
    {
        if (Nats is null) return;
        var (port, other) = (FreePort(), FreePort());
        StartService(("HealthPort", port.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        await UntilAsync(port, "/readyz", 503, "no destination", "Retrying");
        Assert.Equal(200, (await GetAsync(port, "/livez")).Status); // starting it again would not help
        StartNats();
        await UntilAsync(port, "/readyz", 200, "active");
        await InsertAsync(1);
        await ArrivedAsync(1);
        var metrics = (await GetAsync(port, "/metrics")).Body;
        foreach (var line in new[] { "logminer_active 1", "logminer_standby 0", "logminer_databases 3", "logminer_events_published_total 1", "logminer_gaps_total 0", "logminer_sink_healthy 1" })
            Assert.Contains(line + "\n", metrics, StringComparison.Ordinal);
        // a single instance without availability groups: the check at the start of the run counts none and says nothing
        await UntilAsync(port, "/metrics", 200, "the availability group check", "logminer_databases_in_availability_group 0\n");
        Assert.DoesNotContain("availability group", Output, StringComparison.OrdinalIgnoreCase);
        var active = _service!;
        StartService(("HealthPort", other.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        await UntilAsync(other, "/readyz", 200, "standby");
        Assert.Contains("logminer_standby 1\n", (await GetAsync(other, "/metrics")).Body, StringComparison.Ordinal);
        active.Kill();
        await active.WaitForExitAsync();
        active.Dispose();
        for (var i = 0; i < 300 && !(await GetAsync(other, "/metrics")).Body.Contains("logminer_active 1\n", StringComparison.Ordinal); i++) await Task.Delay(100);
        Assert.Contains("logminer_active 1\n", (await GetAsync(other, "/metrics")).Body, StringComparison.Ordinal);
        await InsertAsync(2);
        await ArrivedAsync(2);
        Assert.Equal(404, (await GetAsync(other, "/")).Status);
        // whoever connects and says nothing does not keep others from being answered
        var silent = new List<TcpClient>();
        for (var i = 0; i < 40; i++) { var c = new TcpClient(); await c.ConnectAsync(IPAddress.Loopback, other); silent.Add(c); }
        Assert.Equal(200, (await GetAsync(other, "/livez")).Status);
        silent.ForEach(c => c.Dispose());
    }

    private async Task InsertAsync(int id) => await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id})", _databases[id % 3]);

    private async Task<List<(string Db, int Id)>> StoredAsync()
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = $"nats://127.0.0.1:{_port}" });
        INatsJSStream stream;
        try { stream = await new NatsJSContext(nats).GetStreamAsync("SVC"); } catch (NatsException) { return []; }
        var list = new List<(string, int)>();
        foreach (var (_, body) in await MessagesAsync(stream))
        {
            if (body.GetProperty("op").GetString() == "h") continue;
            list.Add((body.GetProperty("source").GetProperty("db").GetString()!, body.GetProperty("after").GetProperty("id").GetInt32()));
        }
        return list;
    }

    /// <summary>Every message of the stream in its order, with its subject (what a roll-up removed is not there).</summary>
    private static async Task<List<(string Subject, JsonElement Body)>> MessagesAsync(INatsJSStream stream)
    {
        var list = new List<(string, JsonElement)>();
        for (var seq = stream.Info.State.FirstSeq; seq <= stream.Info.State.LastSeq && stream.Info.State.Messages > 0; seq++)
        {
            StreamMsgGetResponse got;
            try { got = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }); }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404) { continue; }
            using var doc = JsonDocument.Parse(got.Message.Data);
            list.Add((got.Message.Subject, doc.RootElement.Clone()));
        }
        return list;
    }

    /// <summary>The heartbeats the stream holds (all of them, or the newest of each database where the stream allows roll-ups).</summary>
    private async Task<List<(string Subject, JsonElement Body)>> HeartbeatsAsync()
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = $"nats://127.0.0.1:{_port}" });
        try { return (await MessagesAsync(await new NatsJSContext(nats).GetStreamAsync("SVC"))).Where(m => m.Body.GetProperty("op").GetString() == "h").ToList(); }
        catch (NatsException) { return []; }
    }

    private static double Metric(string metrics, string name) =>
        double.Parse(metrics.Split('\n').Single(l => l.StartsWith(name + " ", StringComparison.Ordinal))[(name.Length + 1)..], System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// The real service with LogMiner__Heartbeat__IntervalSeconds: every database's heartbeat on its own subject, after its changes, counted in /metrics;
    /// the stream it creates does not allow roll-ups unless asked, so it keeps every heartbeat, and the log says so with an estimate and the fix; a
    /// database whose stream faults (a transaction larger than it may buffer) goes silent, is counted stale, and the health line says so, while the
    /// others go on.
    /// </summary>
    [Fact]
    public async Task Heartbeats_of_the_service()
    {
        if (Nats is null) return;
        var port = FreePort();
        StartNats();
        StartService(("HealthPort", port.ToString(System.Globalization.CultureInfo.InvariantCulture)), ("Heartbeat__IntervalSeconds", "1"), ("MaxBufferedMb", "1"));
        await InsertAsync(1); await InsertAsync(2); await InsertAsync(3);
        await ArrivedAsync(3);
        string Subject(string db) => $"cdc.svc-{_tag}.{db}._heartbeat";
        await UntilHeartbeatsAsync(beats => _databases.All(db => beats.Any(b => b.Subject == Subject(db))), "a heartbeat of every database");
        // each database's newest heartbeat is behind its newest change (a walk of the stream may miss one that a roll-up just replaced: then again)
        await UntilHeartbeatsAsync(beats => _databases.All(db => beats.LastOrDefault(b => b.Subject == Subject(db)) is { Subject: not null } b
            && b.Body.GetProperty("heartbeat").GetProperty("last_commit_lsn").GetString() is { } last && string.CompareOrdinal(b.Body.GetProperty("source").GetProperty("lsn").GetString(), last) >= 0),
            "heartbeats after the changes");
        var metrics = await UntilAsync(port, "/metrics", 200, "heartbeats in /metrics", "logminer_heartbeats_total");
        Assert.True(Metric(metrics, "logminer_heartbeats_total") >= 3, metrics);
        Assert.Equal((0.0, 0.0, 0.0), (Metric(metrics, "logminer_heartbeat_failures_total"), Metric(metrics, "logminer_heartbeat_stale_databases"), Metric(metrics, "logminer_heartbeat_action_failures_total")));
        Assert.InRange(Metric(metrics, "logminer_heartbeat_last_success_timestamp_seconds"), DateTimeOffset.UtcNow.AddMinutes(-1).ToUnixTimeSeconds(), DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeSeconds());
        Assert.Equal(0, Metric(metrics, "logminer_events_published_total") - 3); // heartbeats are no events
        // every heartbeat kept: no roll-ups unless asked (Sink:NatsJetStream:AllowRollup), and the log says what that costs and how to change it
        await UntilHeartbeatsAsync(beats => _databases.All(db => beats.Count(b => b.Subject == Subject(db)) >= 2), "every heartbeat kept");
        Assert.Contains($"heartbeats: the stream SVC does not allow roll-ups, so it keeps every heartbeat for 7 days (its MaxAge); to keep only the newest of each database: nats stream edit SVC --allow-rollup", Output, StringComparison.Ordinal);

        // more than 1 MB of row images in one transaction: that stream faults for good, the others go on
        await TestServer.ExecAsync("INSERT dbo.t SELECT TOP (150000) 1000 + ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 1 FROM sys.all_objects a CROSS JOIN sys.all_objects b;", _databases[0]);
        await UntilAsync(port, "/metrics", 200, "the faulted database is stale", "logminer_heartbeat_stale_databases 1\n");
        var total = Metric((await GetAsync(port, "/metrics")).Body, "logminer_heartbeats_total");
        await UntilAsync(port, "/metrics", 200, "the stream is faulted", "logminer_databases_faulted 1\n"); // (a retry may be running at any moment)
        await Task.Delay(5000); // two databases, one heartbeat a second each (plus the 250 ms at which a due one is noticed)
        metrics = (await GetAsync(port, "/metrics")).Body;
        Assert.True(Metric(metrics, "logminer_heartbeats_total") >= total + 4, $"the other two go on: {total} -> {Metric(metrics, "logminer_heartbeats_total")}");
        Assert.Equal(1, Metric(metrics, "logminer_heartbeat_stale_databases"));
        for (var i = 0; i < 50 && !Output.Contains("health: 1 database(s) have sent no heartbeat for 3 s", StringComparison.Ordinal); i++) await Task.Delay(100);
        Assert.Contains($"health: 1 database(s) have sent no heartbeat for 3 s (stuck, faulted or not caught up), e.g. {_databases[0]}", Output, StringComparison.Ordinal);
    }

    /// <summary>LogMiner__Heartbeat__ActionQuery: the service runs it in every captured database once per interval, and with a CDC-enabled table quiet
    /// databases publish changes.</summary>
    [Fact]
    public async Task The_heartbeat_action_query_of_the_service()
    {
        if (Nats is null) return;
        foreach (var db in _databases)
        {
            await TestServer.ExecAsync("CREATE TABLE dbo.lm_heartbeat (id int NOT NULL PRIMARY KEY, beat datetime2 NULL); INSERT dbo.lm_heartbeat VALUES (1, NULL);", db);
            // msdb's job metadata deadlocks when databases are set up concurrently (TestServer): what is retried has to be repeatable
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync(
                "IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'dbo.lm_heartbeat')) EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'lm_heartbeat', @role_name = NULL;", db));
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync(TestServer.DropCdcJob("capture"), db));
            await TestServer.RetryOnDeadlockAsync(() => TestServer.ExecAsync(TestServer.DropCdcJob("cleanup"), db));
        }
        var port = FreePort();
        StartNats();
        StartService(("HealthPort", port.ToString(System.Globalization.CultureInfo.InvariantCulture)), ("Heartbeat__IntervalSeconds", "1"),
            ("Heartbeat__ActionQuery", "UPDATE dbo.lm_heartbeat SET beat = SYSUTCDATETIME() WHERE id = 1"));
        async Task<int> UpdatesAsync(string db)
        {
            await using var nats = new NatsConnection(new NatsOpts { Url = $"nats://127.0.0.1:{_port}" });
            try { return (await MessagesAsync(await new NatsJSContext(nats).GetStreamAsync("SVC"))).Count(m => m.Subject == $"cdc.svc-{_tag}.{db}.dbo.lm_heartbeat" && m.Body.GetProperty("op").GetString() == "u"); }
            catch (NatsException) { return 0; }
        }
        for (var i = 0; i < 300 && (await Task.WhenAll(_databases.Select(UpdatesAsync))).Any(n => n < 2); i++)
        {
            Assert.False(_service!.HasExited, "the service exited\n" + Output);
            await Task.Delay(100);
        }
        Assert.All(await Task.WhenAll(_databases.Select(UpdatesAsync)), n => Assert.True(n >= 2, $"{n} updates of the heartbeat table\n{Output[Math.Max(0, Output.Length - 4000)..]}"));
        var metrics = (await GetAsync(port, "/metrics")).Body;
        Assert.Equal(0, Metric(metrics, "logminer_heartbeat_action_failures_total"));
        Assert.Contains("heartbeat action query: run in every captured database every 1 s", Output, StringComparison.Ordinal);
    }

    /// <summary>Behind a spool: with AckOn=Delivered heartbeats pass it on to NATS; with AckOn=Spooled (positions in a file) they are off, with a warning.
    /// The stream the service creates is asked to allow roll-ups (Sink:NatsJetStream:AllowRollup): it keeps the newest heartbeat of each database.</summary>
    [Theory]
    [InlineData("Delivered")]
    [InlineData("Spooled")]
    public async Task Heartbeats_behind_a_spool(string ackOn)
    {
        if (Nats is null) return;
        StartNats();
        var state = ackOn == "Spooled" ? new[] { ("State__Type", "File"), ("State__File", Path.Combine(_dir, "state", "checkpoints.lmc")) } : [];
        StartService([("Heartbeat__IntervalSeconds", "1"), ("Sink__Spool__Enabled", "true"), ("Sink__Spool__AckOn", ackOn), ("Sink__Spool__Directory", Path.Combine(_dir, "spool")),
            ("Sink__NatsJetStream__AllowRollup", "true"), .. state]);
        await InsertAsync(1); await InsertAsync(2); await InsertAsync(3);
        await ArrivedAsync(3);
        if (ackOn == "Delivered") await UntilHeartbeatsAsync(beats => beats.Count == 3, "a heartbeat of every database");
        else
        {
            await Task.Delay(4000);
            Assert.Empty(await HeartbeatsAsync());
            Assert.Contains("heartbeats are off: the spool acknowledges what is on this host's disk (Sink:Spool:AckOn=Spooled)", Output, StringComparison.Ordinal);
        }
    }

    private async Task UntilHeartbeatsAsync(Func<List<(string Subject, JsonElement Body)>, bool> condition, string what)
    {
        for (var i = 0; i < 300; i++)
        {
            if (condition(await HeartbeatsAsync())) return;
            Assert.False(_service!.HasExited, "the service exited\n" + Output);
            await Task.Delay(100);
        }
        Assert.Fail($"{what}: {string.Join("; ", (await HeartbeatsAsync()).Select(b => $"{b.Subject} {b.Body}"))}\n{Output[Math.Max(0, Output.Length - 6000)..]}");
    }

    private async Task ArrivedAsync(int count, int seconds = 60)
    {
        var sw = Stopwatch.StartNew();
        List<(string, int)> stored = [];
        while (sw.Elapsed < TimeSpan.FromSeconds(seconds))
        {
            try { stored = await StoredAsync(); } catch (NatsException) { }
            if (stored.Distinct().Count() >= count) return;
            Assert.False(_service!.HasExited, "the service exited\n" + Output);
            await Task.Delay(200);
        }
        var got = stored.Select(s => s.Item2).ToHashSet();
        Assert.Fail($"missing: {string.Join(", ", Enumerable.Range(1, count).Where(i => !got.Contains(i)))}\n{Output[Math.Max(0, Output.Length - 6000)..]}");
    }

    private async Task<int> KillSessionsAsync(string where)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        await using var cmd = new SqlCommand($"DECLARE @n int = 0, @id int; DECLARE c CURSOR LOCAL FOR SELECT s.session_id FROM sys.dm_exec_sessions s WHERE {where}; OPEN c; FETCH NEXT FROM c INTO @id; WHILE @@FETCH_STATUS = 0 BEGIN EXEC('KILL ' + @id); SET @n += 1; FETCH NEXT FROM c INTO @id; END SELECT @n;", conn);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }

    [Fact]
    public async Task It_comes_back_by_itself_from_everything()
    {
        if (Nats is null) return;
        await InsertAsync(1);
        StartService();                       // NATS is not there yet
        await Task.Delay(6000);
        Assert.False(_service!.HasExited, Output);
        StartNats();
        await InsertAsync(2);
        await ArrivedAsync(2);
        // the lease: without it another instance may be active, so everything starts over
        Assert.True(await KillSessionsAsync($"s.program_name = N'logminer-state' AND s.database_id = DB_ID(N'{State}') AND EXISTS (SELECT 1 FROM sys.dm_tran_locks l WHERE l.request_session_id = s.session_id AND l.resource_type = N'APPLICATION')") > 0);
        for (var i = 3; i <= 6; i++) await InsertAsync(i);
        await ArrivedAsync(6);
        // the destination, in the middle of things
        StopNats();
        for (var i = 7; i <= 12; i++) await InsertAsync(i);
        await Task.Delay(4000);
        StartNats();
        for (var i = 13; i <= 15; i++) await InsertAsync(i);
        await ArrivedAsync(15);
        // the state database
        await TestServer.ExecAsync($"ALTER DATABASE [{State}] SET OFFLINE WITH ROLLBACK IMMEDIATE;");
        for (var i = 16; i <= 18; i++) await InsertAsync(i);
        await Task.Delay(5000);
        Assert.False(_service.HasExited, Output);
        await TestServer.ExecAsync($"ALTER DATABASE [{State}] SET ONLINE;");
        for (var i = 19; i <= 21; i++) await InsertAsync(i);
        await ArrivedAsync(21);
        // one of the captured databases
        await TestServer.ExecAsync($"ALTER DATABASE [{_databases[0]}] SET OFFLINE WITH ROLLBACK IMMEDIATE;");
        await Task.Delay(2000);
        await TestServer.ExecAsync($"ALTER DATABASE [{_databases[0]}] SET ONLINE;");
        for (var i = 22; i <= 24; i++) await InsertAsync(i);
        await ArrivedAsync(24);
        // every session it has
        Assert.True(await KillSessionsAsync($"s.host_process_id = {_service.Id}") > 0);
        for (var i = 25; i <= 27; i++) await InsertAsync(i);
        await ArrivedAsync(27);
        Assert.False(_service.HasExited, Output);
        var stored = await StoredAsync();
        Assert.All(stored, s => Assert.Equal(_databases[s.Id % 3], s.Db));
        // in order, last copies
        foreach (var db in _databases)
        {
            var ids = stored.Where(s => s.Db == db).Select(s => s.Id).ToList();
            Assert.Equal(ids.Distinct().Order(), ids.Select((id, at) => (id, at)).GroupBy(x => x.id).OrderBy(g => g.Max(x => x.at)).Select(g => g.Key));
        }
        Assert.Equal(0, await ScalarAsync($"SELECT COUNT(*) FROM [{State}].dbo.gaps"));
        // killed outright, and a second start
        _service.Kill();
        await _service.WaitForExitAsync();
        for (var i = 28; i <= 30; i++) await InsertAsync(i);
        StartService();
        await ArrivedAsync(30);
    }

    private static async Task<int> ScalarAsync(string sql)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        await using var cmd = new SqlCommand(sql, conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task A_standby_takes_over_and_publishing_goes_on_after_a_purge()
    {
        if (Nats is null) return;
        StartNats();
        StartService();
        for (var i = 1; i <= 6; i++) await InsertAsync(i);
        await ArrivedAsync(6);
        var first = _service!;
        StartService(); // the standby waits
        await Task.Delay(4000);
        first.Kill();
        await first.WaitForExitAsync();
        for (var i = 7; i <= 9; i++) await InsertAsync(i);
        await ArrivedAsync(9);
        // somebody purges the stream: what was acknowledged is gone
        await using (var nats = new NatsConnection(new NatsOpts { Url = $"nats://127.0.0.1:{_port}" }))
        {
            var js = new NatsJSContext(nats);
            await InsertAsync(10);
            for (var i = 0; i < 100 && !(await StoredAsync()).Any(s => s.Id == 10); i++) await Task.Delay(20);
            await (await js.GetStreamAsync("SVC")).PurgeAsync(new StreamPurgeRequest());
        }
        for (var i = 11; i <= 13; i++) await InsertAsync(i);
        for (var i = 0; i < 200 && (await StoredAsync()).Count < 3; i++) await Task.Delay(50);
        Assert.Equal([11, 12, 13], (await StoredAsync()).Select(s => s.Id).Order());
    }

    /// <summary>What an engine's loops meet that nobody expected: they go on, or the engine says that it cannot.</summary>
    private sealed class BrokenStore : ICheckpointStore
    {
        private readonly MemoryCheckpointStore _inner = new();
        public int Failures = 4;
        public Task<Checkpoint?> LoadAsync(string database, CancellationToken ct) => _inner.LoadAsync(database, ct);
        public Task SaveAsync(IReadOnlyCollection<Checkpoint> checkpoints, CancellationToken ct) => Interlocked.Decrement(ref Failures) switch
        {
            3 => throw new FormatException("unexpected"), 2 => throw new OperationCanceledException("not a shutdown"), 1 => throw new KeyNotFoundException("unexpected"), 0 => throw new NotSupportedException("unexpected"),
            _ => _inner.SaveAsync(checkpoints, ct),
        };
        public Checkpoint? Saved(string db) => LogMiner.Tests.Blocking.Run(() => _inner.LoadAsync(db, CancellationToken.None));
    }

    [Fact]
    public async Task No_exception_ends_checkpointing()
    {
        var store = new BrokenStore();
        await using var engine = new CaptureEngine(new CaptureOptions
        {
            ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == _databases[0], Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50),
            Settings = new CaptureSettings { StartPosition = StartPosition.Earliest }, SweepInterval = TimeSpan.FromMilliseconds(500),
        }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(10)), new(new EncoderOptions { ServerName = "it" }), new MemorySink(), store);
        await engine.StartAsync(CancellationToken.None);
        await InsertAsync(3);
        for (var i = 0; i < 300 && store.Saved(_databases[0]) is null; i++) await Task.Delay(20);
        Assert.NotNull(store.Saved(_databases[0]));
        Assert.False(engine.Failure.IsCompleted);
    }

    public async Task DisposeAsync()
    {
        Dispose();
        foreach (var d in _databases.Append(State)) await TestServer.DropDatabaseAsync(d);
        await TestServer.ExecAsync($"DECLARE @s sysname = (SELECT name FROM sys.server_event_sessions WHERE name LIKE N'logminer_doorbell_svc%{_tag}'); IF @s IS NOT NULL EXEC('DROP EVENT SESSION [' + @s + '] ON SERVER');");
    }

    public void Dispose()
    {
        foreach (var p in Process.GetProcessesByName("logminer")) if (p.MainModule?.FileName?.StartsWith(AppContext.BaseDirectory, StringComparison.OrdinalIgnoreCase) == true) { p.Kill(); p.WaitForExit(); }
        _service?.Dispose();
        _service = null;
        if (_nats is not null) StopNats();
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }
}
