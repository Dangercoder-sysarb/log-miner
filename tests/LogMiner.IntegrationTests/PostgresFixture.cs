using System.Diagnostics;
using System.Text;
using LogMiner.Postgres;
using LogMiner.Sinks;
using Npgsql;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The lab Postgres of the Postgres sink's tests: LOGMINER_PG_CS (a whole Npgsql connection string). Unset: those tests pass trivially and say so.
/// LOGMINER_PG_RESTART is a command that restarts that server (e.g. <c>wsl -d Ubuntu-24.04 -u root -- docker restart lmpg</c>); unset: the tests that
/// need it pass trivially. Every test works in a schema of its own, which it drops.
/// </summary>
internal static class TestPostgres
{
    public static string? ConnectionString { get; } = Environment.GetEnvironmentVariable("LOGMINER_PG_CS") is { Length: > 0 } cs ? cs : null;
    public static string? RestartCommand { get; } = Environment.GetEnvironmentVariable("LOGMINER_PG_RESTART") is { Length: > 0 } c ? c : null;
    public const string Unset = "LOGMINER_PG_CS is not set: nothing was tested";

    /// <summary>A real streaming standby of the lab Postgres (LOGMINER_PG_STANDBY_CS, its connection string; LOGMINER_PG_STANDBY_NAME, its
    /// application_name; LOGMINER_PG_STANDBY_STOP and _START, commands that stop and start it). Unset: the tests that need it pass trivially.</summary>
    public static (string ConnectionString, string Name, string Stop, string Start)? Standby { get; } =
        Environment.GetEnvironmentVariable("LOGMINER_PG_STANDBY_CS") is { Length: > 0 } cs && Environment.GetEnvironmentVariable("LOGMINER_PG_STANDBY_NAME") is { Length: > 0 } name
        && Environment.GetEnvironmentVariable("LOGMINER_PG_STANDBY_STOP") is { Length: > 0 } stop && Environment.GetEnvironmentVariable("LOGMINER_PG_STANDBY_START") is { Length: > 0 } start
            ? (cs, name, stop, start) : null;

    /// <summary>Runs a command of the environment (a restart, a standby stopped or started) and waits for it.</summary>
    public static async Task RunAsync(string command)
    {
        var parts = command.Split(' ', 2);
        using var p = Process.Start(new ProcessStartInfo(parts[0], parts.Length > 1 ? parts[1] : "") { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true })!;
        await p.WaitForExitAsync();
        if (p.ExitCode != 0) throw new InvalidOperationException($"{command}: exit code {p.ExitCode}: {await p.StandardError.ReadToEndAsync()}");
    }

    public static string NewSchema() => "lm_t_" + Guid.NewGuid().ToString("N")[..12];

    /// <summary>The connection string the tests' own sessions use (never the sink's application name, so they are not taken for it).</summary>
    private static string Admin => new NpgsqlConnectionStringBuilder(ConnectionString) { ApplicationName = "logminer-tests", Pooling = false }.ConnectionString;

    /// <summary>A sink as the service makes one (through the settings), in <paramref name="schema"/>, under an application name that finds its sessions,
    /// owned by the miner "it" (the tests' EventEncoder's server) unless <paramref name="more"/> says otherwise.</summary>
    public static PostgresSink Sink(string schema, string application, params (string Key, string Value)[] more)
    {
        var cs = new NpgsqlConnectionStringBuilder(ConnectionString) { ApplicationName = application }.ConnectionString;
        var settings = new Dictionary<string, string>(StringComparer.Ordinal) { ["ConnectionString"] = cs, ["Schema"] = schema, ["Owner"] = "it" };
        foreach (var (k, v) in more) settings[k] = v;
        return new PostgresSink(PostgresSinkOptions.Read(k => settings.GetValueOrDefault(k)));
    }

    /// <summary>The standby name the tests set for a moment in synchronous_standby_names: never one of a real standby, so every commit waits.</summary>
    public const string NoStandby = "lm_nobody";

    /// <summary>Whether the tests may change synchronous_standby_names of the whole server (a superuser, and no synchronous standby of its own).</summary>
    public static async Task<bool> CanSetStandbyAsync() =>
        await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") is "" or NoStandby
        && await ScalarAsync<bool>("SELECT rolsuper FROM pg_roles WHERE rolname = current_user");

    /// <summary>Every commit of the server waits for a synchronous standby that is not there (<paramref name="on"/>), or not any more: then the waiting
    /// ones are let go, as Postgres does when synchronous_standby_names is emptied.</summary>
    public static async Task StandbyAwayAsync(bool on)
    {
        await ExecAsync(on ? $"ALTER SYSTEM SET synchronous_standby_names = '{NoStandby}'" : "ALTER SYSTEM RESET synchronous_standby_names");
        await ExecAsync("SELECT pg_reload_conf()");
        for (var i = 0; i < 200 && await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") != (on ? NoStandby : ""); i++) await Task.Delay(10);
    }

    /// <summary>Until a session of the application waits for <paramref name="waitEvent"/> (e.g. SyncRep: a COMMIT waiting for a synchronous standby).</summary>
    public static async Task<bool> WaitingAsync(string application, string waitEvent)
    {
        for (var i = 0; i < 400; i++)
        {
            if (await ScalarAsync<long>("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event = $2", application, waitEvent) > 0) return true;
            await Task.Delay(25);
        }
        return false;
    }

    /// <summary>A session of the tests' own, open (a consumer's, an operator's).</summary>
    public static async Task<NpgsqlConnection> OpenAsync()
    {
        var conn = new NpgsqlConnection(Admin);
        await conn.OpenAsync();
        return conn;
    }

    public static async Task ExecAsync(string sql, params object[] parameters)
    {
        await using var conn = new NpgsqlConnection(Admin);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var p in parameters) cmd.Parameters.Add(new NpgsqlParameter { Value = p });
        await cmd.ExecuteNonQueryAsync();
    }

    public static async Task<T> ScalarAsync<T>(string sql, params object[] parameters)
    {
        await using var conn = new NpgsqlConnection(Admin);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var p in parameters) cmd.Parameters.Add(new NpgsqlParameter { Value = p });
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    /// <summary>The rows of a schema's events, in the order of their identity.</summary>
    public static async Task<List<(long Seq, string Id, string Key, string? Database, byte[] Payload)>> RowsAsync(string schema)
    {
        await using var conn = new NpgsqlConnection(Admin);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand($"SELECT seq, message_id, key, database, payload FROM {schema}.events ORDER BY seq", conn);
        await using var r = await cmd.ExecuteReaderAsync();
        var rows = new List<(long, string, string, string?, byte[])>();
        while (await r.ReadAsync()) rows.Add((r.GetInt64(0), r.GetString(1), r.GetString(2), r.IsDBNull(3) ? null : r.GetString(3), (byte[])r[4]));
        return rows;
    }

    /// <summary>Ends the sessions of an application (as an operator's pg_terminate_backend would); how many.</summary>
    public static Task<long> KillAsync(string application, string? only = null) =>
        ScalarAsync<long>($"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1 {only}", application);

    /// <summary>Until a session of the application waits for an advisory lock (a transaction parked by <see cref="ParkAsync"/>).</summary>
    public static async Task<bool> ParkedAsync(string application)
    {
        for (var i = 0; i < 400; i++)
        {
            if (await ScalarAsync<long>("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND wait_event = 'advisory'", application) > 0) return true;
            await Task.Delay(25);
        }
        return false;
    }

    /// <summary>
    /// A transaction of the sink that inserts a row matching <paramref name="when"/> waits for the advisory lock <paramref name="key"/> while a session of
    /// the test holds it: at its COMMIT (a deferred constraint trigger), or right after that row (a row trigger, in the middle of the insert). The test
    /// holds the lock until the returned connection is disposed (or <c>pg_advisory_unlock</c>).
    /// </summary>
    public static async Task<NpgsqlConnection> ParkAsync(string schema, long key, string when, bool atCommit)
    {
        await ExecAsync($"""
            CREATE OR REPLACE FUNCTION {schema}.park() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared({key}); RETURN NULL; END $$;
            DROP TRIGGER IF EXISTS park ON {schema}.events;
            CREATE {(atCommit ? "CONSTRAINT " : "")}TRIGGER park AFTER INSERT ON {schema}.events {(atCommit ? "DEFERRABLE INITIALLY DEFERRED " : "")}FOR EACH ROW WHEN ({when}) EXECUTE FUNCTION {schema}.park();
            """);
        var holder = new NpgsqlConnection(Admin);
        await holder.OpenAsync();
        await using var cmd = new NpgsqlCommand($"SELECT pg_advisory_lock({key})", holder);
        await cmd.ExecuteNonQueryAsync();
        return holder;
    }

    /// <summary>An older backup of a schema: its tables' rows and its identity as they are now, kept in a schema of their own.</summary>
    public static async Task<string> BackupAsync(string schema)
    {
        var backup = schema + "_bak";
        await ExecAsync($"""
            CREATE SCHEMA {backup};
            CREATE TABLE {backup}.events AS TABLE {schema}.events;
            CREATE TABLE {backup}.receipts AS TABLE {schema}.receipts;
            CREATE TABLE {backup}.heartbeats AS TABLE {schema}.heartbeats;
            CREATE TABLE {backup}.streams AS TABLE {schema}.streams;
            CREATE TABLE {backup}.identity AS SELECT last_value, is_called FROM {schema}.events_seq_seq;
            """);
        return backup;
    }

    /// <summary>
    /// The backup put back, as a restore (or a standby that took over without the newest commits) would: rows, receipts and identity as they were. With
    /// <paramref name="identityAhead"/> the identity comes back that much ahead of its value then, as it does after a crash (it is logged 32 ahead).
    /// </summary>
    public static async Task RestoreAsync(string schema, string backup, int identityAhead = 0) => await ExecAsync($"""
        BEGIN;
        LOCK TABLE {schema}.events, {schema}.receipts, {schema}.heartbeats, {schema}.streams;
        TRUNCATE {schema}.events, {schema}.receipts, {schema}.heartbeats, {schema}.streams;
        INSERT INTO {schema}.events OVERRIDING SYSTEM VALUE SELECT * FROM {backup}.events;
        INSERT INTO {schema}.receipts SELECT * FROM {backup}.receipts;
        INSERT INTO {schema}.heartbeats SELECT * FROM {backup}.heartbeats;
        INSERT INTO {schema}.streams SELECT * FROM {backup}.streams;
        SELECT setval('{schema}.events_seq_seq', last_value + {identityAhead}, is_called OR {identityAhead} > 0) FROM {backup}.identity;
        COMMIT;
        """);

    public static async Task DropAsync(params string[] schemas)
    {
        foreach (var s in schemas)
        {
            try { await ExecAsync($"DROP SCHEMA IF EXISTS {s} CASCADE"); }
            catch (NpgsqlException) { }
        }
    }

    /// <summary>Restarts the server (<see cref="RestartCommand"/>) and waits until it takes connections.</summary>
    public static async Task RestartAsync()
    {
        await RunAsync(RestartCommand!);
        for (var i = 0; ; i++)
        {
            try { await ScalarAsync<int>("SELECT 1"); return; }
            catch (Exception) when (i < 400) { await Task.Delay(50); }
        }
    }

    public static SinkMessage Msg(string id, string key = "db", string? payload = null, string? database = null, string identity = "1") => new()
    {
        Database = database ?? key, Stream = (database ?? key) + "#" + identity, Position = StreamPosition.FromBytes(Encoding.UTF8.GetBytes(id)), Destination = "cdc.s." + key,
        Key = key, MessageId = id, Payload = Encoding.UTF8.GetBytes(payload ?? id), ContentType = "text/plain", Headers = [new("lm-db", key)],
    };

    public static SinkMessage Beat(string id, string database) => new()
    {
        Database = database, Kind = SinkMessageKind.Heartbeat, Destination = "cdc.s." + database, Key = database, MessageId = id, Payload = Encoding.UTF8.GetBytes(id),
    };

    public static async Task SendAsync(ISink sink, params SinkMessage[] messages) => await (await sink.SendAsync(messages, CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(60));

    /// <summary>Until it works, as the pipeline does: whatever failed is sent again, in order. How many attempts failed.</summary>
    public static async Task<int> SendUntilAsync(ISink sink, params SinkMessage[] messages)
    {
        for (var i = 0; ; i++)
        {
            try { await SendAsync(sink, messages); return i; }
            catch (Exception) when (i < 400) { await Task.Delay(50); }
        }
    }
}
