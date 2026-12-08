using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using LogMiner.Capture;
using LogMiner.Events;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;
using Xunit;

namespace LogMiner.IntegrationTests;

// What the backup and restore scenarios (BackupRestoreTests.cs, WholeServerRestoreTests.cs) need: a guard, the lab's container, the real service
// with its NATS server, the consumer of docs/nats.md, and the tables as the oracle. The invariant they check is stated in those files.

/// <summary>These tests restore, freeze and fill databases, and roll the whole server back: only ever on a throwaway lab instance.</summary>
internal static class ThrowawayLab
{
    public const string Refusal = "refusing to run: this test restores, freezes and fills databases (and may roll the whole server back to an older copy of its disks). " +
                                  "It must only run against a throwaway lab instance: set LOGMINER_IT_CS to one, never to a server with databases anybody needs.";

    public static void Require()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("LOGMINER_IT_CS"))) Assert.Fail(Refusal);
    }

    /// <summary>A nats-server: these tests do not pass without one.</summary>
    public static string RequireNats()
    {
        Require();
        return Executables.NatsServer ?? throw new InvalidOperationException("this test needs a nats-server: set LOGMINER_NATS_SERVER, or put one below ~/tools/nats-server");
    }

    public static async Task<object?> ScalarAsync(string sql, string db = "master", int timeout = 120)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = timeout };
        var value = await cmd.ExecuteScalarAsync();
        return value is DBNull ? null : value;
    }

    public static async Task<List<object?[]>> RowsAsync(string sql, string db = "master")
    {
        // right after the server started, a database that reports itself online may still refuse to be opened (904)
        for (var attempt = 1; ; attempt++)
        {
            try { return await RowsOnceAsync(sql, db); }
            catch (SqlException ex) when (ex.Number == 904 && attempt < 30) { await Task.Delay(1000); }
        }
    }

    private static async Task<List<object?[]>> RowsOnceAsync(string sql, string db)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = 120 };
        await using var r = await cmd.ExecuteReaderAsync();
        var rows = new List<object?[]>();
        while (await r.ReadAsync())
        {
            var row = new object?[r.FieldCount];
            for (var i = 0; i < row.Length; i++) row[i] = r.IsDBNull(i) ? null : r.GetValue(i);
            rows.Add(row);
        }
        return rows;
    }

    public static async Task<DatabaseRef> RefAsync(string db)
    {
        var (id, incarnation) = await TestServer.IdentityAsync(db);
        return new DatabaseRef(id, db, incarnation);
    }

    /// <summary>SQL Server's oldest unreleased replicated transaction (DBCC OPENTRAN), or null.</summary>
    public static async Task<Lsn?> OldestUnreleasedAsync(string db)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        return await ReplDoneClient.OldestUnreleasedAsync(conn, await RefAsync(db), CancellationToken.None);
    }

    /// <summary>What sys.dm_db_log_stats and sys.databases say about the database's log.</summary>
    public static async Task<(Lsn Min, Lsn End, string Wait, double ActiveMb, double UsedPercent)> LogAsync(string db)
    {
        var row = (await RowsAsync($"""
            SELECT s.log_min_lsn, s.log_end_lsn, d.log_reuse_wait_desc, s.active_log_size_mb, u.used_log_space_in_percent
            FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s CROSS APPLY (SELECT used_log_space_in_percent FROM [{db}].sys.dm_db_log_space_usage) u
            WHERE d.name = N'{db}'
            """)).Single();
        return (Lsn.Parse((string)row[0]!), Lsn.Parse((string)row[1]!), (string)row[2]!, Convert.ToDouble(row[3], CultureInfo.InvariantCulture), Convert.ToDouble(row[4], CultureInfo.InvariantCulture));
    }
}

/// <summary>
/// The docker container the lab server runs in (LOGMINER_IT_CONTAINER; LOGMINER_IT_DOCKER is the docker command, e.g. "wsl -d Ubuntu-24.04 -u root -- docker").
/// Its data lives in its writable layer, so <c>docker commit</c> is a copy of its disks and <c>docker run</c> of that image is the server coming
/// back from them: what a whole-VM restore or Instant Recovery does to SQL Server.
/// </summary>
internal sealed class LabContainer
{
    private readonly string[] _docker;

    private LabContainer(string docker, string name) => (_docker, Name) = (docker.Split(' ', StringSplitOptions.RemoveEmptyEntries), name);

    public string Name { get; }

    public static LabContainer Require()
    {
        ThrowawayLab.Require();
        var name = Environment.GetEnvironmentVariable("LOGMINER_IT_CONTAINER");
        if (string.IsNullOrWhiteSpace(name))
            Assert.Fail("this test rolls the whole lab server back: set LOGMINER_IT_CONTAINER to the name of the docker container that LOGMINER_IT_CS points to, and " +
                        "LOGMINER_IT_DOCKER to the docker command if it is not 'docker' (e.g. 'wsl -d Ubuntu-24.04 -u root -- docker'). Leave it out with --filter \"Category!=Docker\".");
        return new LabContainer(Environment.GetEnvironmentVariable("LOGMINER_IT_DOCKER") is { Length: > 0 } d ? d : "docker", name);
    }

    public async Task<string> DockerAsync(params string[] args)
    {
        var info = new ProcessStartInfo(_docker[0]) { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true };
        foreach (var a in _docker.Skip(1).Concat(args)) info.ArgumentList.Add(a);
        using var p = Process.Start(info)!;
        var stdout = p.StandardOutput.ReadToEndAsync();
        var stderr = p.StandardError.ReadToEndAsync();
        await p.WaitForExitAsync();
        if (p.ExitCode != 0) throw new InvalidOperationException($"docker {string.Join(' ', args)}: exit code {p.ExitCode}: {(await stderr).Trim()}");
        return (await stdout).Trim();
    }

    /// <summary>How the container runs (the image keeps its environment; ports, memory and CPUs are the host's).</summary>
    public sealed record HostSettings(string Hostname, long Memory, long MemorySwap, long NanoCpus, long ShmSize, IReadOnlyList<string> Ports);

    public async Task<HostSettings> InspectAsync()
    {
        using var host = JsonDocument.Parse(await DockerAsync("inspect", "--format", "{{json .HostConfig}}", Name));
        var hostname = await DockerAsync("inspect", "--format", "{{.Config.Hostname}}", Name);
        var h = host.RootElement;
        var ports = new List<string>();
        foreach (var binding in h.GetProperty("PortBindings").EnumerateObject())
            foreach (var b in binding.Value.EnumerateArray())
                ports.Add($"{b.GetProperty("HostIp").GetString()}:{b.GetProperty("HostPort").GetString()}:{binding.Name.Split('/')[0]}");
        return new HostSettings(hostname, h.GetProperty("Memory").GetInt64(), h.GetProperty("MemorySwap").GetInt64(), h.GetProperty("NanoCpus").GetInt64(), h.GetProperty("ShmSize").GetInt64(), ports);
    }

    /// <summary>
    /// Shuts SQL Server down cleanly (every database checkpointed) and waits for the container to end; its exit code. (<c>docker stop</c> ends in a
    /// kill here: SQL Server in this image does not end on SIGTERM within a minute.)
    /// </summary>
    public async Task<int> ShutdownAsync()
    {
        try
        {
            await using var conn = new SqlConnection(TestServer.ConnectionString() + ";Pooling=false");
            await conn.OpenAsync();
            await using var cmd = new SqlCommand("SHUTDOWN;", conn);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (SqlException) { } // the connection ends with the server
        SqlConnection.ClearAllPools();
        return int.Parse(await DockerAsync("wait", Name), CultureInfo.InvariantCulture);
    }

    public Task StartAsync() => DockerAsync("start", Name);
    public Task KillAsync() => DockerAsync("kill", Name);
    public Task CommitAsync(string image) => DockerAsync("commit", Name, image);

    /// <summary>The server comes back from <paramref name="image"/>'s disks, under the same name, port, memory and CPUs.</summary>
    public async Task RunFromAsync(string image, HostSettings s)
    {
        try { await DockerAsync("rm", "-f", Name); } catch (InvalidOperationException) { } // already gone
        var args = new List<string> { "run", "-d", "--name", Name, "--hostname", s.Hostname };
        foreach (var p in s.Ports) args.AddRange(["-p", p]);
        if (s.Memory > 0) args.AddRange(["--memory", s.Memory.ToString(CultureInfo.InvariantCulture)]);
        if (s.MemorySwap != 0) args.AddRange(["--memory-swap", s.MemorySwap.ToString(CultureInfo.InvariantCulture)]);
        if (s.NanoCpus > 0) args.AddRange(["--cpus", (s.NanoCpus / 1e9).ToString(CultureInfo.InvariantCulture)]);
        if (s.ShmSize > 0) args.AddRange(["--shm-size", s.ShmSize.ToString(CultureInfo.InvariantCulture)]);
        args.Add(image);
        await DockerAsync([.. args]);
    }

    /// <summary>Whatever a test left behind: the container exists and runs.</summary>
    public async Task EnsureRunningAsync(string image, HostSettings s)
    {
        string state;
        try { state = await DockerAsync("inspect", "--format", "{{.State.Status}}", Name); }
        catch (InvalidOperationException) { await RunFromAsync(image, s); return; }
        if (state != "running") await StartAsync();
    }

    /// <summary>Images of earlier runs that nothing uses any more (an image a container or a newer image is built on stays).</summary>
    public async Task RemoveUnusedSnapshotsAsync()
    {
        var images = (await DockerAsync("images", $"{Name}-snapshot", "--format", "{{.Repository}}:{{.Tag}}")).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        foreach (var image in images)
            try { await DockerAsync("rmi", image); } catch (InvalidOperationException) { }
    }

    /// <summary>Until SQL Server answers and the databases are online (recovery after a start can take a while).</summary>
    public static async Task UntilUpAsync(IEnumerable<string> databases, TimeSpan within)
    {
        SqlConnection.ClearAllPools();
        var names = string.Join(", ", databases.Select(d => $"N'{d}'"));
        var sw = Stopwatch.StartNew();
        string? last = null;
        while (sw.Elapsed < within)
        {
            try
            {
                await using var conn = new SqlConnection(TestServer.ConnectionString() + ";Pooling=false");
                await conn.OpenAsync();
                // ours online, and none still being recovered (a query that touches one fails while the server starts up: error 904)
                await using var cmd = new SqlCommand($"SELECT COUNT(*) - 1000 * (SELECT COUNT(*) FROM sys.databases WHERE state = 2) FROM sys.databases WHERE name IN ({names}) AND state = 0", conn);
                if ((int)(await cmd.ExecuteScalarAsync())! == databases.Count()) { await Task.Delay(2000); SqlConnection.ClearAllPools(); return; }
                last = "databases not online yet";
            }
            catch (SqlException ex) { last = ex.Message; }
            await Task.Delay(1000);
        }
        Assert.Fail($"the lab server did not come back within {within}: {last}");
    }
}

/// <summary>A message as the stream stores it.</summary>
internal sealed record StreamMessage(ulong Seq, string Subject, string? Id, byte[] Data)
{
    public JsonElement Json() { using var doc = JsonDocument.Parse(Data); return doc.RootElement.Clone(); }
}

/// <summary>The real logminer.exe and its own NATS server (JetStream on disk), against the lab server.</summary>
internal sealed class ServiceRig(string natsServer, string prefix = "bk") : IAsyncDisposable
{
    private readonly StringBuilder _output = new(), _natsOutput = new(); // nats-server's output is read so that it never waits on a full pipe
    private Process? _nats;
    private (string Key, string Value)[] _more = [];

    public string Tag { get; } = Guid.NewGuid().ToString("N")[..8];
    public string Dir { get; } = Path.Combine(Path.GetTempPath(), "lm-bk-" + Guid.NewGuid().ToString("N"));
    public int Port { get; } = FreePort();
    public string Url => $"nats://127.0.0.1:{Port}";
    public string ServerName => $"{prefix}-{Tag}";
    public string State => $"lm_it_{prefix}_state_{Tag}";
    public string StreamName => "BK";
    public List<string> Databases { get; } = [];
    public Process? Service { get; private set; }
    /// <summary>How often the service had ended and was started again, as a service manager would (with its exit codes).</summary>
    public List<int> Restarts { get; } = [];

    public static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    public string Output { get { lock (_output) return _output.ToString(); } }

    /// <summary>The entries of the service's log that are warnings, errors or critical, or mention one of <paramref name="also"/> (level: message).</summary>
    public IEnumerable<string> Noteworthy(params string[] also) => Entries(Output)
        .Where(e => e.Level is "warn" or "fail" or "crit" || also.Any(a => e.Message.Contains(a, StringComparison.OrdinalIgnoreCase))).Select(e => $"{e.Level}: {e.Message}");

    /// <summary>The console log as entries: a "level: category" line, then the message on indented lines.</summary>
    public static IEnumerable<(string Level, string Message)> Entries(string log)
    {
        string? level = null;
        var message = new StringBuilder();
        foreach (var raw in log.Split('\n'))
        {
            var line = raw.TrimEnd('\r');
            if (line.Length > 6 && line[4] == ':' && line[5] == ' ' && !line.StartsWith(' '))
            {
                if (level is not null) yield return (level, message.ToString());
                (level, message) = (line[..4], new StringBuilder());
            }
            else if (level is not null && line.StartsWith("      ", StringComparison.Ordinal) && message.Length < 600) message.Append(message.Length == 0 ? "" : " ").Append(line.Trim());
        }
        if (level is not null) yield return (level, message.ToString());
    }

    public async Task CreateStateAsync() => await TestServer.ExecAsync($"CREATE DATABASE [{State}];");

    /// <summary>A TDE + CDC database captured by the service (named so that its filter takes it).</summary>
    public async Task<string> CreateDatabaseAsync(string ddl, params string[] tables)
    {
        var db = await TestServer.CreateDatabaseAsync(ddl, tables);
        var name = $"lm_it_{prefix}_{Tag}_{Databases.Count}";
        await TestServer.ExecAsync($"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; ALTER DATABASE [{db}] MODIFY NAME = [{name}]; ALTER DATABASE [{name}] SET MULTI_USER;");
        Databases.Add(name);
        return name;
    }

    public void StartNats()
    {
        Directory.CreateDirectory(Dir);
        _nats = Process.Start(new ProcessStartInfo(natsServer, $"-a 127.0.0.1 -p {Port} -js -sd \"{Dir}\"") { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true })!;
        _nats.OutputDataReceived += (_, e) => { lock (_natsOutput) _natsOutput.AppendLine(e.Data); };
        _nats.ErrorDataReceived += (_, e) => { lock (_natsOutput) _natsOutput.AppendLine(e.Data); };
        _nats.BeginErrorReadLine(); _nats.BeginOutputReadLine();
        for (var i = 0; i < 200; i++)
        {
            try { using var c = new TcpClient(); c.Connect(IPAddress.Loopback, Port); return; }
            catch (SocketException) { Thread.Sleep(25); }
        }
        throw new TimeoutException("nats-server did not start");
    }

    public void StopNats()
    {
        if (_nats is null) return;
        _nats.Kill();
        _nats.WaitForExit();
        _nats.Dispose();
        _nats = null;
    }

    /// <summary>Creates the stream before the service does, e.g. with another duplicate window (the service never changes a stream that exists).</summary>
    public async Task CreateStreamAsync(TimeSpan duplicateWindow)
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = Url });
        await new NatsJSContext(nats).CreateStreamAsync(new StreamConfig(StreamName, ["cdc.>"])
        {
            Storage = StreamConfigStorage.File, Retention = StreamConfigRetention.Limits, Discard = StreamConfigDiscard.Old, MaxAge = TimeSpan.FromDays(7), DuplicateWindow = duplicateWindow,
        });
    }

    public void StartService(params (string Key, string Value)[] more)
    {
        var info = new ProcessStartInfo(Executables.Service) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, WorkingDirectory = Dir };
        _more = more;
        foreach (var (k, v) in Settings(more)) info.Environment["LogMiner__" + k] = v;
        Directory.CreateDirectory(Dir);
        var p = Process.Start(info)!;
        p.OutputDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        p.ErrorDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        p.BeginOutputReadLine(); p.BeginErrorReadLine();
        Service = p;
    }

    /// <summary>A second instance with the same settings (and <paramref name="more"/>, e.g. a probe port of its own): it waits for the lease and takes over
    /// (its log is kept apart).</summary>
    public Process StartStandby(params (string Key, string Value)[] more)
    {
        var info = new ProcessStartInfo(Executables.Service) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, WorkingDirectory = Dir };
        foreach (var (k, v) in Settings([.. _more, .. more])) info.Environment["LogMiner__" + k] = v;
        var p = Process.Start(info)!;
        p.OutputDataReceived += (_, e) => { lock (StandbyOutput) StandbyOutput.AppendLine(e.Data); };
        p.ErrorDataReceived += (_, e) => { lock (StandbyOutput) StandbyOutput.AppendLine(e.Data); };
        p.BeginOutputReadLine(); p.BeginErrorReadLine();
        Standby = p;
        return p;
    }

    public Process? Standby { get; private set; }
    public StringBuilder StandbyOutput { get; } = new();

    private (string Key, string Value)[] Settings((string Key, string Value)[] more) =>
    [
        ("ServerName", ServerName), ("ConnectionString", TestServer.ConnectionString()), ("Databases__0", $"lm_it_{prefix}_{Tag}_*"), ("State__Database", State), ("SelfTest", "Off"),
        ("ReleaseIntervalMs", "500"), ("CheckpointIntervalMs", "200"), ("HealthLogIntervalSeconds", "1"), ("StartPosition", "Earliest"),
        ("Sink__NatsJetStream__Url", Url), ("Sink__NatsJetStream__Stream", StreamName), ("Sink__NatsJetStream__AckTimeoutSeconds", "2"), .. more,
    ];

    /// <summary>A service manager's part: a process that ended is started again (with the same settings).</summary>
    public void KeepRunning()
    {
        if (Service is not { HasExited: true } ended) return;
        Restarts.Add(ended.ExitCode);
        lock (_output) _output.AppendLine($"=== the service ended with exit code {ended.ExitCode}; started again");
        ended.Dispose();
        StartService(_more);
    }

    public void StopService()
    {
        if (Service is null) return;
        if (!Service.HasExited) { Service.Kill(); Service.WaitForExit(); }
        Service.Dispose();
        Service = null;
    }

    /// <summary>Every message the stream holds, in stream order.</summary>
    public async Task<List<StreamMessage>> MessagesAsync()
    {
        await using var nats = new NatsConnection(new NatsOpts { Url = Url, HeaderEncoding = Encoding.UTF8 });
        INatsJSStream stream;
        try { stream = await new NatsJSContext(nats).GetStreamAsync(StreamName); }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404) { return []; }
        var list = new List<StreamMessage>();
        if (stream.Info.State.Messages == 0) return list;
        for (var seq = stream.Info.State.FirstSeq; seq <= stream.Info.State.LastSeq; seq++)
        {
            StreamMsgGetResponse got;
            try { got = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }); }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404) { continue; }
            var m = got.Message;
            var headers = m.Hdrs is null ? "" : Encoding.UTF8.GetString(Convert.FromBase64String(m.Hdrs));
            var id = headers.Split("\r\n").FirstOrDefault(h => h.StartsWith("Nats-Msg-Id: ", StringComparison.Ordinal))?[13..];
            list.Add(new StreamMessage(seq, m.Subject, id, m.Data.ToArray()));
        }
        return list;
    }

    /// <summary>Until <paramref name="done"/> holds for what the stream has, keeping the service running meanwhile.</summary>
    public async Task<List<StreamMessage>> UntilStoredAsync(Func<List<StreamMessage>, bool> done, string what, int seconds = 90)
    {
        var sw = Stopwatch.StartNew();
        List<StreamMessage> messages = [];
        while (sw.Elapsed < TimeSpan.FromSeconds(seconds))
        {
            KeepRunning();
            try { messages = await MessagesAsync(); } catch (NatsException) { }
            if (done(messages)) return messages;
            await Task.Delay(250);
        }
        Assert.Fail($"{what}: not in the stream after {seconds} s ({messages.Count} messages)\n{Tail()}");
        return messages;
    }

    public string Tail(int chars = 8000) { var o = Output; return o[Math.Max(0, o.Length - chars)..]; }

    /// <summary>Requests a historical load of the database and waits until it is done.</summary>
    public async Task LoadAsync(string db, int seconds = 120)
    {
        var id = Convert.ToInt64(await ThrowawayLab.ScalarAsync($"INSERT dbo.snapshot_requests (server_name, database_name, table_name) OUTPUT inserted.id VALUES (N'{ServerName}', N'{db}', NULL);", State), CultureInfo.InvariantCulture);
        await UntilLoadsDoneAsync(seconds, id);
    }

    /// <summary>Until no load (or the given one) is requested or running any more.</summary>
    public async Task<List<(long Id, string Status, string? Error)>> UntilLoadsDoneAsync(int seconds = 120, long? only = null)
    {
        var sw = Stopwatch.StartNew();
        while (true)
        {
            KeepRunning();
            var rows = (await ThrowawayLab.RowsAsync($"SELECT id, status, error FROM dbo.snapshot_requests WHERE server_name = N'{ServerName}'" + (only is null ? "" : $" AND id = {only}"), State))
                .Select(r => (Convert.ToInt64(r[0], CultureInfo.InvariantCulture), (string)r[1]!, (string?)r[2])).ToList();
            if (rows.All(r => r.Item2 is not ("requested" or "running"))) return rows;
            if (sw.Elapsed > TimeSpan.FromSeconds(seconds)) Assert.Fail($"loads not done after {seconds} s: {string.Join(", ", rows)}\n{Tail()}");
            await Task.Delay(500);
        }
    }

    /// <summary>logminer.dbo.gaps of a database.</summary>
    public async Task<List<string>> GapsAsync(string db) =>
        (await ThrowawayLab.RowsAsync($"SELECT continuity, ISNULL(table_name, N'(database)'), reason, resync FROM dbo.gaps WHERE server_name = N'{ServerName}' AND database_name = N'{db}' ORDER BY id", State))
        .Select(r => $"{r[0]} {r[1]} resync={r[3]}: {r[2]}").ToList();

    public async ValueTask DisposeAsync()
    {
        StopService();
        if (Standby is { } standby)
        {
            if (!standby.HasExited) { standby.Kill(); standby.WaitForExit(); }
            standby.Dispose();
        }
        StopNats();
        // the whole log of the service, for whoever looks into a failure (LOGMINER_IT_LOGS: a directory)
        if (Environment.GetEnvironmentVariable("LOGMINER_IT_LOGS") is { Length: > 0 } logs)
        {
            await File.WriteAllTextAsync(Path.Combine(logs, $"service-{ServerName}.log"), Output);
            if (Standby is not null) await File.WriteAllTextAsync(Path.Combine(logs, $"service-{ServerName}-standby.log"), StandbyOutput.ToString());
        }
        foreach (var d in Databases.Append(State)) await TestServer.DropDatabaseAsync(d);
        // the service's event session: it drops it when it stops, and the tests kill it (the name has the server name's '-' as '_')
        try { await TestServer.ExecAsync($"DECLARE @s sysname = (SELECT name FROM sys.server_event_sessions WHERE name LIKE N'logminer[_]doorbell[_]{prefix}[_]{Tag}'); IF @s IS NOT NULL EXEC('DROP EVENT SESSION [' + @s + '] ON SERVER');"); }
        catch (SqlException) { }
        try { Directory.Delete(Dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }
}

/// <summary>
/// The consumer of docs/nats.md, "Writing a consumer", to the letter: a position per (server, db, incarnation), changes at or below it passed over,
/// a row taken away as before and put as after, with a row another one arrives on set aside for the transaction (KeyChangeTests), load rows
/// upserted without touching the position, a whole load deleting what it neither read nor saw changed.
/// <para><paramref name="store"/>: how the consumer's store keeps a value (its JSON in, its JSON out), for a store that does not keep every value as
/// it came (a timestamp with fewer digits); the default keeps them. "Is before" then compares like with like: the after images as they came with a
/// before image as it came, a row of the copy with a before image as the store would keep it.</para>
/// </summary>
internal sealed class DocsConsumer(Func<string, string>? store = null)
{
    private readonly Func<string, string> _store = store ?? (v => v);
    private readonly Dictionary<(string Server, string Db, string Incarnation), (string CommitLsn, int Seq)> _position = [];
    private readonly Dictionary<(string Db, string Table), Dictionary<string, Dictionary<string, string>>> _rows = [];
    private readonly Dictionary<(string Db, string Table), (string Id, HashSet<string> Loaded, HashSet<string> Touched)> _loads = [];
    private readonly Dictionary<(string Db, string Table), Transaction> _transactions = [];

    /// <summary>What the recipe keeps for a table's changes of one transaction.</summary>
    private sealed class Transaction(string id)
    {
        public readonly string Id = id;
        /// <summary>Per key the rows of the copy that a row arrived on, in order: each leaves later in the transaction.</summary>
        public readonly Dictionary<string, List<Dictionary<string, string>>> Aside = [];
        /// <summary>Per key the after image this transaction wrote last, as it came.</summary>
        public readonly Dictionary<string, Dictionary<string, string>> Written = [];
        /// <summary>Per key how many rows came onto it (c, or a u from another key).</summary>
        public readonly Dictionary<string, int> Came = [];
        /// <summary>Per key how many rows left it that may be ones that came (taken from what was set aside, or the row this transaction wrote).</summary>
        public readonly Dictionary<string, int> Left = [];
        /// <summary>The keys this transaction added to the open load's touched keys.</summary>
        public readonly HashSet<string> Mine = [];
    }

    /// <summary>Changes passed over as repetitions (at or below the position of their stream).</summary>
    public List<string> PassedOver { get; } = [];
    public HashSet<string> Incarnations { get; } = [];

    public Dictionary<string, Dictionary<string, string>> Rows(string db, string table) =>
        _rows.TryGetValue((db, table), out var rows) ? rows : _rows[(db, table)] = [];

    /// <summary>What an operator would have consumers do after a whole-server restore: keep the rows, drop the positions.</summary>
    public void ForgetPositions() => _position.Clear();

    public void Apply(IEnumerable<StreamMessage> messages) { foreach (var m in messages) Apply(m); }

    public void Apply(StreamMessage m)
    {
        var e = m.Json();
        var op = e.GetProperty("op").GetString();
        var source = e.GetProperty("source");
        var db = source.GetProperty("db").GetString()!;
        var table = $"{source.GetProperty("schema").GetString()}.{source.GetProperty("table").GetString()}";
        var rows = Rows(db, table);
        switch (op)
        {
            case "c" or "u" or "d":
            {
                var stream = (source.GetProperty("server").GetString()!, db, source.GetProperty("incarnation").GetString()!);
                Incarnations.Add(stream.Item3);
                var position = (source.GetProperty("commit_lsn").GetString()!, source.GetProperty("seq").GetInt32());
                if (_position.TryGetValue(stream, out var at) && Compare(position, at) <= 0)
                {
                    PassedOver.Add($"{op} {table} {e.GetProperty("key").GetRawText()} at {position.Item1}:{position.Item2} (position {at.CommitLsn}:{at.Seq}, stream sequence {m.Seq})");
                    return;
                }
                var key = e.GetProperty("key").GetRawText();
                // what is set aside, which keys were written, and the rest, holds for one transaction
                var transaction = stream.Item3 + "/" + position.Item1;
                if (!_transactions.TryGetValue((db, table), out var t) || t.Id != transaction) _transactions[(db, table)] = t = new Transaction(transaction);
                var open = _loads.TryGetValue((db, table), out var load);
                Dictionary<string, string>? taken = null;
                var from = key;
                if (op != "c")
                {
                    // take away the row before: one set aside under its key, or the one under its key, unless the copy never had it
                    var before = Row(e.GetProperty("before"));
                    var kept = Stored(before);
                    if (op == "u") from = KeyOf(e.GetProperty("key"), e.GetProperty("before"));
                    // a u that keeps its key is of the row under it: a row set aside there is one another arrived on, which left in that statement (or
                    // a stale one), and taking it gave an insert alike a stale row that row's value not in the log (a review)
                    var keeps = op == "u" && from == key;
                    if (!keeps && t.Aside.TryGetValue(from, out var aside) && aside.FindIndex(r => Same(r, kept)) is var i and >= 0)
                    {
                        taken = aside[i];
                        aside.RemoveAt(i);
                        t.Left[from] = t.Left.GetValueOrDefault(from) + 1;
                        // the row this transaction wrote is before as well: which of them left (a row of a heap that a MERGE inserted onto the key of one alike
                        // that it deletes, or one inserted and deleted again on a key whose row the copy should not have) the load tells, if this transaction
                        // made the key touched and as many rows left it as came: what is there now is what was there before it, the copy's row or none
                        // (before, only where one row came: alike rows inserted and deleted twice on a stale row kept it through the load, a review)
                        if (open && t.Came.GetValueOrDefault(from) == t.Left[from] && t.Mine.Contains(from) && rows.ContainsKey(from) && Same(t.Written[from], before))
                        {
                            load.Touched.Remove(from);
                            t.Mine.Remove(from);
                        }
                    }
                    else if (t.Written.TryGetValue(from, out var written) && !Same(written, before)) { } // the copy never had before
                    else
                    {
                        rows.Remove(from, out taken);
                        if (t.Written.ContainsKey(from) && !keeps) t.Left[from] = t.Left.GetValueOrDefault(from) + 1;
                        if (t.Written.ContainsKey(from))
                        {
                            // the row this transaction wrote leaves: a row another one arrived on here before it left in that statement, so one still set
                            // aside is a stale row of the copy, and a later arrival that leaves again must not take it (a review: the row that arrived
                            // stayed, touched, and the load's end kept a row the table does not have)
                            t.Aside.Remove(from);
                            // while a load runs, where a row came onto the key: a row alike that the copy lacks may be the one that left, so not its values.
                            // Where none came the row under the key is the same row all along (a review: two updates of a row lost its value)
                            if (open && t.Came.GetValueOrDefault(from) > 0) taken = null;
                        }
                    }
                }
                if (op != "d")
                {
                    if (op == "c" || from != key)
                    {
                        // a row that is there when another one arrives leaves later in the transaction (rows that exchange their keys, a MERGE)
                        if (rows.TryGetValue(key, out var under)) (t.Aside.TryGetValue(key, out var list) ? list : t.Aside[key] = []).Add(under);
                        t.Came[key] = t.Came.GetValueOrDefault(key) + 1;
                    }
                    Put(rows, key, e.GetProperty("after"), taken);
                    t.Written[key] = Row(e.GetProperty("after"));
                    if (open && load.Touched.Add(key)) t.Mine.Add(key);
                }
                _position[stream] = position;
                break;
            }
            case "r":
            {
                // upsert after, as it is: a value the load could not carry (past the stream's message size) is not known, not the copy's (a review: the
                // copy's, which a gap may have left stale, survived the load)
                var key = e.GetProperty("key").GetRawText();
                Put(rows, key, e.GetProperty("after"), null);
                if (_loads.TryGetValue((db, table), out var load) && load.Id == source.GetProperty("snapshot").GetString()) load.Loaded.Add(key);
                break;
            }
            case "l":
            {
                var marker = e.GetProperty("load");
                var id = marker.GetProperty("id").GetString()!;
                if (marker.GetProperty("phase").GetString() == "begin") { _loads[(db, table)] = (id, [], []); break; }
                if (!_loads.TryGetValue((db, table), out var load) || load.Id != id) break; // it began before reading did
                if (load.Loaded.Count >= marker.GetProperty("rows").GetInt64())
                    foreach (var key in rows.Keys.Where(k => !load.Loaded.Contains(k) && !load.Touched.Contains(k)).ToList()) rows.Remove(key);
                _loads.Remove((db, table));
                break;
            }
        }
    }

    private static int Compare((string Lsn, int Seq) a, (string Lsn, int Seq) b)
    {
        var c = string.CompareOrdinal(a.Lsn, b.Lsn);
        return c != 0 ? c : a.Seq.CompareTo(b.Seq);
    }

    /// <summary>The row as after, as the store keeps it, with the columns that are unavailable in it from <paramref name="keep"/> (none: they stay
    /// unavailable).</summary>
    private void Put(Dictionary<string, Dictionary<string, string>> rows, string key, JsonElement after, Dictionary<string, string>? keep)
    {
        var row = Stored(Row(after));
        if (keep is not null)
            foreach (var (column, value) in row.ToList())
                if (Unavailable(value) && keep.TryGetValue(column, out var kept)) row[column] = kept;
        rows[key] = row;
    }

    /// <summary>An image as the store keeps it.</summary>
    private Dictionary<string, string> Stored(Dictionary<string, string> image) =>
        image.ToDictionary(p => p.Key, p => Unavailable(p.Value) ? p.Value : _store(p.Value));

    private static Dictionary<string, string> Row(JsonElement image) => image.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetRawText());

    private static bool Unavailable(string json) => json.Contains("\"unavailable\"", StringComparison.Ordinal);

    /// <summary>"Is before": every column both have is equal, or unavailable on either side.</summary>
    private static bool Same(Dictionary<string, string> a, Dictionary<string, string> b) =>
        a.Keys.Intersect(b.Keys).All(c => a[c] == b[c] || Unavailable(a[c]) || Unavailable(b[c]));

    /// <summary>The key of an image, written as the key object is (as TableOracle writes it): the key's columns, their values from the image.</summary>
    private static string KeyOf(JsonElement key, JsonElement image) =>
        "{" + string.Join(",", key.EnumerateObject().Select(p => JsonSerializer.Serialize(p.Name) + ":" + image.GetProperty(p.Name).GetRawText())) + "}";
}

/// <summary>The oracle: what the table holds, as the stream writes it (key object → column → JSON).</summary>
internal static class TableOracle
{
    public static async Task<Dictionary<string, Dictionary<string, string>>> RowsAsync(string db, string table)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        var schema = await SchemaLoader.LoadAsync(conn, await ThrowawayLab.RefAsync(db), CaptureScope.CdcTrackedTables, null, new HashSet<long>(), CancellationToken.None);
        var layout = schema.Tables.First(l => $"{l.Schema}.{l.Table}" == table);
        var chunk = await new SqlSnapshotSource(TestServer.ConnectionString()).ReadChunkAsync(layout, null, 1_000_000, lockTable: false, CancellationToken.None);
        var rows = new Dictionary<string, Dictionary<string, string>>();
        foreach (var r in chunk.Rows)
        {
            var row = new Dictionary<string, string>();
            for (var i = 0; i < layout.Visible.Count; i++) row[layout.Visible[i].Name] = Json(r.Values[i]);
            rows["{" + string.Join(",", layout.Key.Select(k => JsonSerializer.Serialize(k.Name) + ":" + row[k.Name])) + "}"] = row;
        }
        return rows;
    }

    private static string Json(object? value)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var w = new Utf8JsonWriter(buffer, new JsonWriterOptions { SkipValidation = true })) ChangeEventJson.WriteValue(w, value);
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>Differences between a consumer's copy and the table (empty: identical).</summary>
    public static List<string> Diff(Dictionary<string, Dictionary<string, string>> copy, Dictionary<string, Dictionary<string, string>> table)
    {
        var diffs = new List<string>();
        foreach (var key in table.Keys.Union(copy.Keys).Order(StringComparer.Ordinal))
        {
            if (!copy.TryGetValue(key, out var c)) { diffs.Add($"{key}: in the table, MISSING from the consumer's copy"); continue; }
            if (!table.TryGetValue(key, out var t)) { diffs.Add($"{key}: in the consumer's copy, NOT in the table"); continue; }
            foreach (var (column, value) in t)
                if (!c.TryGetValue(column, out var got) || got != value) diffs.Add($"{key}.{column}: table {value}, consumer {got ?? "<none>"}");
        }
        return diffs;
    }
}

internal static class StreamChecks
{
    /// <summary>What a message says about the change, without when it was encoded.</summary>
    private static string Content(JsonElement e)
    {
        var s = e.GetProperty("source");
        string Get(JsonElement x, string p) => x.TryGetProperty(p, out var v) ? v.GetRawText() : "-";
        return string.Join("|", Get(e, "op"), Get(s, "schema"), Get(s, "table"), Get(e, "key"), Get(e, "before"), Get(e, "after"), Get(s, "lsn"), Get(s, "begin_lsn"), Get(s, "xid"), Get(s, "commit_time"));
    }

    /// <summary>The second half of the invariant: a message id, or a position of one stream, that stands for two different changes.</summary>
    public static List<string> ReusedIdentities(IEnumerable<StreamMessage> messages)
    {
        var problems = new List<string>();
        var byId = new Dictionary<string, (ulong Seq, string Content)>(StringComparer.Ordinal);
        var byPosition = new Dictionary<string, (ulong Seq, string Content)>(StringComparer.Ordinal);
        foreach (var m in messages)
        {
            var e = m.Json();
            if (e.GetProperty("op").GetString() is not ("c" or "u" or "d")) continue;
            var content = Content(e);
            var s = e.GetProperty("source");
            var position = $"{s.GetProperty("server").GetString()}/{s.GetProperty("db").GetString()}/{s.GetProperty("incarnation").GetString()}/{s.GetProperty("commit_lsn").GetString()}:{s.GetProperty("seq").GetInt32()}";
            if (m.Id is not null && byId.TryGetValue(m.Id, out var first) && first.Content != content)
                problems.Add($"message id {m.Id} at stream sequences {first.Seq} and {m.Seq} for different changes:\n  {first.Content}\n  {content}");
            else if (m.Id is not null) byId.TryAdd(m.Id, (m.Seq, content));
            if (byPosition.TryGetValue(position, out var at) && at.Content != content)
                problems.Add($"position {position} at stream sequences {at.Seq} and {m.Seq} for different changes:\n  {at.Content}\n  {content}");
            else byPosition.TryAdd(position, (m.Seq, content));
        }
        return problems;
    }

    /// <summary>
    /// For a table whose key is the clustered index (dbo.t of the backup tests): in a transaction no row comes onto a key that holds one, and a change
    /// of a row on a key the transaction wrote is of the row it wrote. SQL Server logs a clustered key's change as a delete before the insert, so a
    /// miner that published a delete behind the insert of its transaction ("c 5b, d 5a") is wrong; the docs' consumer takes such a pair for a heap's
    /// MERGE and ends with the table's rows, so its comparison did not see it (a review), nor does logminer-verify, which cannot tell the table's kind.
    /// Repeats (a position seen in the transaction) are passed over.
    /// </summary>
    public static List<string> ClusteredOrder(IEnumerable<StreamMessage> messages, string table = "t")
    {
        var problems = new List<string>();
        string? transaction = null;
        var written = new Dictionary<string, string?>(StringComparer.Ordinal); // key: the after image the transaction wrote there, null where it deleted
        var seen = new HashSet<int>();
        foreach (var m in messages)
        {
            var e = m.Json();
            var op = e.GetProperty("op").GetString();
            if (op is not ("c" or "u" or "d")) continue;
            var s = e.GetProperty("source");
            if (s.GetProperty("table").GetString() != table) continue;
            var id = $"{s.GetProperty("server").GetString()}/{s.GetProperty("db").GetString()}/{s.GetProperty("incarnation").GetString()}/{s.GetProperty("commit_lsn").GetString()}";
            if (id != transaction) (transaction, written, seen) = (id, new Dictionary<string, string?>(StringComparer.Ordinal), []);
            if (!seen.Add(s.GetProperty("seq").GetInt32())) continue;
            var key = e.GetProperty("key").GetRawText();
            if (op != "c")
            {
                var before = e.GetProperty("before");
                var from = op == "d" ? key : "{" + string.Join(",", e.GetProperty("key").EnumerateObject().Select(k => $"\"{k.Name}\":{before.GetProperty(k.Name).GetRawText()}")) + "}";
                if (written.TryGetValue(from, out var there) && there != before.GetRawText())
                    problems.Add($"{id} seq {s.GetProperty("seq").GetInt32()}: {op} of {before.GetRawText()} on a key the transaction left {there ?? "empty"} (stream sequence {m.Seq})");
                written[from] = null;
            }
            if (op == "d") continue;
            if (op == "c" && written.TryGetValue(key, out var held) && held is not null)
                problems.Add($"{id} seq {s.GetProperty("seq").GetInt32()}: an insert onto a key that holds {held} in the transaction (stream sequence {m.Seq})");
            written[key] = e.GetProperty("after").GetRawText();
        }
        return problems;
    }

    /// <summary>A change as it was made: the row's key and its values after it (null for a delete).</summary>
    public sealed record Made(string Op, int Id, string? V, int N);

    /// <summary>Changes made to dbo.t (id, v, n) that no stored message carries.</summary>
    public static List<Made> NotStored(IEnumerable<StreamMessage> messages, string db, IEnumerable<Made> made)
    {
        var stored = new HashSet<string>(StringComparer.Ordinal);
        foreach (var m in messages)
        {
            var e = m.Json();
            var op = e.GetProperty("op").GetString();
            if (op is not ("c" or "u" or "d") || e.GetProperty("source").GetProperty("db").GetString() != db || e.GetProperty("source").GetProperty("table").GetString() != "t") continue;
            var image = e.GetProperty(op == "d" ? "before" : "after");
            stored.Add(op == "d" ? $"d|{image.GetProperty("id").GetInt32()}" : $"{op}|{image.GetProperty("id").GetInt32()}|{image.GetProperty("v").GetString()}|{image.GetProperty("n").GetInt32()}");
        }
        return made.Where(x => !stored.Contains(x.Op == "d" ? $"d|{x.Id}" : $"{x.Op}|{x.Id}|{x.V}|{x.N}")).ToList();
    }
}
