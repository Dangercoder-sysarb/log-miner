using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Npgsql;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>The real logminer.exe with <c>LogMiner__Sink__Type=postgres</c>, its databases and the lab Postgres: every change arrives, in order per
/// database, also when Postgres restarts or is restored from an older backup under it. Passes trivially (and says so) when LOGMINER_PG_CS is unset.</summary>
public sealed class PostgresServiceTests(ITestOutputHelper output) : IAsyncLifetime, IDisposable
{
    private readonly string _tag = Guid.NewGuid().ToString("N")[..8];
    private readonly string _schema = TestPostgres.NewSchema();
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "lm-pgsvc-" + Guid.NewGuid().ToString("N"));
    private readonly List<string> _databases = [];
    private readonly StringBuilder _output = new();
    private Process? _service;

    private string State => $"lm_it_state_{_tag}";
    private string App => $"lm-svc-{_tag}";

    public async Task InitializeAsync()
    {
        if (TestPostgres.ConnectionString is null) return;
        Directory.CreateDirectory(_dir);
        await TestServer.ExecAsync($"CREATE DATABASE [{State}];");
        for (var i = 0; i < 3; i++)
        {
            var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
            await TestServer.ExecAsync($"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; ALTER DATABASE [{db}] MODIFY NAME = [lm_it_pgsvc_{_tag}_{i}]; ALTER DATABASE [lm_it_pgsvc_{_tag}_{i}] SET MULTI_USER;");
            _databases.Add($"lm_it_pgsvc_{_tag}_{i}");
        }
    }

    private void StartService(params (string Key, string Value)[] more)
    {
        var info = new ProcessStartInfo(Executables.Service) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, WorkingDirectory = _dir };
        (string, string)[] settings =
        [
            ("ServerName", "pgsvc-" + _tag), ("ConnectionString", TestServer.ConnectionString()), ("Databases__0", $"lm_it_pgsvc_{_tag}_*"), ("State__Database", State), ("SelfTest", "Off"),
            ("ReleaseIntervalMs", "500"), ("CheckpointIntervalMs", "200"), ("HealthLogIntervalSeconds", "1"), ("StartPosition", "Earliest"),
            ("Sink__Type", "postgres"), ("Sink__Postgres__ConnectionString", new NpgsqlConnectionStringBuilder(TestPostgres.ConnectionString) { ApplicationName = App }.ConnectionString),
            ("Sink__Postgres__Schema", _schema), .. more,
        ];
        foreach (var (k, v) in settings) info.Environment["LogMiner__" + k] = v;
        _service = Process.Start(info)!;
        _service.OutputDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        _service.ErrorDataReceived += (_, e) => { lock (_output) _output.AppendLine(e.Data); };
        _service.BeginOutputReadLine(); _service.BeginErrorReadLine();
    }

    private string Output { get { lock (_output) return _output.ToString(); } }

    private Task ExecAsync(int i, string sql) => TestServer.ExecAsync(sql, _databases[i]);

    /// <summary>The events as a consumer reads them: per database, in the order of the identity.</summary>
    private async Task<List<(long Seq, string Db, string Op, int Id, int? V, string Position)>> EventsAsync()
    {
        try
        {
            var list = new List<(long, string, string, int, int?, string)>();
            foreach (var row in await TestPostgres.RowsAsync(_schema))
            {
                using var doc = JsonDocument.Parse(row.Payload);
                var e = doc.RootElement;
                var op = e.GetProperty("op").GetString()!;
                var image = e.GetProperty(op == "d" ? "before" : "after");
                var v = image.GetProperty("v");
                var source = e.GetProperty("source");
                list.Add((row.Seq, source.GetProperty("db").GetString()!, op, image.GetProperty("id").GetInt32(), v.ValueKind == JsonValueKind.Null ? null : v.GetInt32(),
                    $"{source.GetProperty("commit_lsn").GetString()}:{source.GetProperty("seq").GetInt32():D6}"));
            }
            return list;
        }
        catch (PostgresException ex) when (ex.SqlState is "42P01" or "3F000") { return []; } // not created yet
    }

    /// <summary>Differences between each database's table and the replica a consumer builds from the events (empty: none).</summary>
    private async Task<List<string>> DifferencesAsync()
    {
        var events = await EventsAsync();
        var diffs = new List<string>();
        foreach (var db in _databases)
        {
            var replica = new Dictionary<int, int?>();
            foreach (var e in events.Where(e => e.Db == db))
                if (e.Op == "d") replica.Remove(e.Id); else replica[e.Id] = e.V;
            var table = new Dictionary<int, int?>();
            await using var conn = new SqlConnection(TestServer.ConnectionString(db));
            await conn.OpenAsync();
            await using var cmd = new SqlCommand("SELECT id, v FROM dbo.t", conn);
            await using var r = await cmd.ExecuteReaderAsync();
            while (await r.ReadAsync()) table[r.GetInt32(0)] = r.IsDBNull(1) ? null : r.GetInt32(1);
            foreach (var id in table.Keys.Union(replica.Keys).Order())
                if (!table.TryGetValue(id, out var t)) diffs.Add($"{db} {id}: in the events, not in the table");
                else if (!replica.TryGetValue(id, out var x)) diffs.Add($"{db} {id}: MISSING from the events");
                else if (t != x) diffs.Add($"{db} {id}: table {t}, events {x}");
        }
        return diffs;
    }

    private async Task MatchesAsync(int seconds = 90)
    {
        var sw = Stopwatch.StartNew();
        List<string> diffs = [];
        while (sw.Elapsed < TimeSpan.FromSeconds(seconds))
        {
            diffs = await DifferencesAsync();
            if (diffs.Count == 0) return;
            Assert.False(_service!.HasExited, "the service exited\n" + Output);
            await Task.Delay(250);
        }
        Assert.Fail($"{string.Join("\n", diffs.Take(20))}\n{Output[Math.Max(0, Output.Length - 8000)..]}");
    }

    /// <summary>Each database's events in the order of the identity are in commit order, each change once.</summary>
    private async Task InOrderAsync()
    {
        var events = await EventsAsync();
        foreach (var db in _databases)
        {
            var positions = events.Where(e => e.Db == db).Select(e => e.Position).ToList();
            Assert.Equal(positions.Order(StringComparer.Ordinal), positions);
            Assert.Equal(positions.Count, positions.Distinct().Count());
        }
    }

    private async Task WorkAsync(int from, int to)
    {
        for (var id = from; id <= to; id++)
        {
            var i = id % 3;
            await ExecAsync(i, $"INSERT dbo.t VALUES ({id}, {id})");
            if (id % 4 == 0) await ExecAsync(i, $"UPDATE dbo.t SET v = v * 10 WHERE id = {id - 3}");
            if (id % 5 == 0) await ExecAsync(i, $"DELETE dbo.t WHERE id = {id - 3}");
            if (id % 6 == 0) await ExecAsync(i, $"BEGIN TRAN; UPDATE dbo.t SET v = -v WHERE id % 2 = 0; INSERT dbo.t VALUES ({id + 100000}, NULL); COMMIT;");
        }
    }

    private async Task<int> GapsAsync()
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString(State));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM dbo.gaps", conn);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }

    [Fact]
    public async Task Every_change_of_several_databases_arrives_in_order()
    {
        if (TestPostgres.ConnectionString is null) { output.WriteLine(TestPostgres.Unset); return; }
        await WorkAsync(1, 12);
        StartService();
        await WorkAsync(13, 60);
        await MatchesAsync();
        await InOrderAsync();
        Assert.Contains("sink postgres:", Output, StringComparison.Ordinal);
        Assert.DoesNotContain(new NpgsqlConnectionStringBuilder(TestPostgres.ConnectionString).Password!, Output, StringComparison.Ordinal);
        Assert.Equal(0, await GapsAsync());
        output.WriteLine($"{(await EventsAsync()).Count} events");
    }

    /// <summary>Postgres restarted under it, then restored from a backup taken just before rows it had acknowledged (within ReleaseIntervalMs): it comes
    /// back by itself, notices what the restore took (its sink fails, the next run goes back to its safe position) and publishes it again. (Before there
    /// is a safe position, the miner records a gap instead and loads the tables again: not this test.)</summary>
    [Fact]
    public async Task It_comes_back_by_itself_from_a_restart_and_an_older_backup()
    {
        if (TestPostgres.ConnectionString is null) { output.WriteLine(TestPostgres.Unset); return; }
        StartService(("ReleaseIntervalMs", "4000"));
        await WorkAsync(1, 12);
        await MatchesAsync();
        if (TestPostgres.RestartCommand is not null)
        {
            await TestPostgres.RestartAsync();
            await WorkAsync(13, 24);
            await MatchesAsync();
        }
        else output.WriteLine("LOGMINER_PG_RESTART is not set: the restart is not tested");
        await Task.Delay(9000); // several looks: every database has a safe position, behind what follows
        var backup = await TestPostgres.BackupAsync(_schema);
        await WorkAsync(25, 30);
        await MatchesAsync();
        await Task.Delay(1000); // the positions behind them are durable
        await TestPostgres.RestoreAsync(_schema, backup, identityAhead: 30);
        Assert.NotEmpty(await DifferencesAsync());
        await WorkAsync(31, 36);
        await MatchesAsync();
        await InOrderAsync();
        Assert.Contains("went back", Output, StringComparison.Ordinal);
        Assert.Contains("does not have what it acknowledged; publishing again", Output, StringComparison.Ordinal);
        Assert.False(_service!.HasExited, Output);
        Assert.Equal(0, await GapsAsync());
    }

    /// <summary>Postgres settings that cannot work end the service at the start with exit code 2, and the log names the setting; Postgres is not asked.</summary>
    [Fact]
    public async Task Postgres_settings_that_cannot_work_stop_the_service_with_exit_code_2()
    {
        if (TestPostgres.ConnectionString is null) { output.WriteLine(TestPostgres.Unset); return; }
        var info = new ProcessStartInfo(Executables.Service) { UseShellExecute = false, RedirectStandardError = true, RedirectStandardOutput = true, CreateNoWindow = true, WorkingDirectory = _dir };
        foreach (var (k, v) in new[]
        {
            ("ServerName", "pgsvc-" + _tag), ("ConnectionString", TestServer.ConnectionString()), ("Databases__0", $"lm_it_pgsvc_{_tag}_*"), ("State__Database", State), ("SelfTest", "Off"),
            ("Sink__Type", "postgres"), ("Sink__Postgres__Port", "5432"), ("Sink__Postgres__Password", "Pa55-not-logged"),
        }) info.Environment["LogMiner__" + k] = v;
        using var p = Process.Start(info)!;
        var said = new StringBuilder();
        p.OutputDataReceived += (_, e) => { lock (said) said.AppendLine(e.Data); };
        p.ErrorDataReceived += (_, e) => { lock (said) said.AppendLine(e.Data); };
        p.BeginOutputReadLine(); p.BeginErrorReadLine();
        using var within = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await p.WaitForExitAsync(within.Token);
        string log;
        lock (said) log = said.ToString();
        Assert.Equal(2, p.ExitCode);
        Assert.Contains("configuration: LogMiner__Sink__Postgres__Host is not set", log, StringComparison.Ordinal);
        Assert.DoesNotContain("Pa55", log, StringComparison.Ordinal);
    }

    public async Task DisposeAsync()
    {
        Dispose();
        if (TestPostgres.ConnectionString is null) return;
        foreach (var d in _databases.Append(State)) await TestServer.DropDatabaseAsync(d);
        await TestServer.ExecAsync($"DECLARE @s sysname = (SELECT name FROM sys.server_event_sessions WHERE name LIKE N'logminer_doorbell_pgsvc%{_tag}'); IF @s IS NOT NULL EXEC('DROP EVENT SESSION [' + @s + '] ON SERVER');");
        await TestPostgres.KillAsync(App);
        await TestPostgres.DropAsync(_schema, _schema + "_bak");
    }

    public void Dispose()
    {
        if (_service is { HasExited: false }) { _service.Kill(); _service.WaitForExit(); }
        _service?.Dispose();
        _service = null;
        try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }
}
