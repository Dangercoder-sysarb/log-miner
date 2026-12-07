using System.Diagnostics;
using System.Text;
using Hegel;
using Hegel.Xunit;
using LogMiner.Events;
using LogMiner.Postgres;
using LogMiner.Schema;
using LogMiner.Sinks;
using Npgsql;
using Xunit;
using Xunit.Abstractions;
using LogMiner.Tests;
using static LogMiner.IntegrationTests.TestPostgres;

namespace LogMiner.IntegrationTests;

/// <summary>The Postgres sink against a real server that is restarted, killed in the middle of a call, truncated, dropped, restored from an older
/// backup and cleaned up by a consumer. Passes trivially (and says so) when LOGMINER_PG_CS is unset.</summary>
public sealed class PostgresSinkTests(ITestOutputHelper output) : IAsyncLifetime
{
    private readonly string _schema = NewSchema();
    private readonly string _app = "lm-t-" + Guid.NewGuid().ToString("N")[..10];
    private readonly List<PostgresSink> _sinks = [];

    private PostgresSink Sink(params (string Key, string Value)[] more)
    {
        var sink = TestPostgres.Sink(_schema, _app, more);
        _sinks.Add(sink);
        return sink;
    }

    private async Task<PostgresSink> StartedAsync(params (string Key, string Value)[] more)
    {
        var sink = Sink(more);
        await sink.StartAsync(CancellationToken.None);
        return sink;
    }

    private bool Skip()
    {
        if (ConnectionString is not null) return false;
        output.WriteLine(Unset);
        return true;
    }

    public async Task InitializeAsync()
    {
        if (ConnectionString is null) return;
        // a run that died in the middle of the unknown-commit test would leave every commit of the server waiting for a standby; only that value is
        // taken back (a server with a real synchronous standby keeps it)
        if (await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") == NoStandby)
        {
            await ExecAsync("ALTER SYSTEM RESET synchronous_standby_names");
            await ExecAsync("SELECT pg_reload_conf()");
        }
    }

    public async Task DisposeAsync()
    {
        foreach (var s in _sinks) await s.DisposeAsync();
        if (ConnectionString is null) return;
        await KillAsync(_app);
        await DropAsync(_schema, _schema + "_bak");
    }

    private Task<List<(long Seq, string Id, string Key, string? Database, byte[] Payload)>> RowsAsync() => TestPostgres.RowsAsync(_schema);

    [Fact]
    public async Task Stores_in_order_once_with_receipts()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, [.. Enumerable.Range(0, 50).Select(i => Msg($"m{i}", "db" + i % 3))]);
        await SendAsync(sink, [.. Enumerable.Range(40, 20).Select(i => Msg($"m{i}", "db" + i % 3))]); // ten of them again
        var rows = await RowsAsync();
        Assert.Equal(Enumerable.Range(0, 60).Select(i => "m" + i), rows.Select(r => r.Id)); // one call after the other: the identity is the call order
        for (var k = 0; k < 3; k++)
        {
            var newest = rows.Last(r => r.Key == "db" + k);
            Assert.Equal($"pg|{sink.DestinationId:D}|{newest.Seq}|{newest.Id}", sink.ReceiptOf("db" + k));
        }
        Assert.Null(sink.ReceiptOf("never seen"));
        Assert.Empty(await sink.AuditAsync(["db0", "db1", "db2", "never seen"], CancellationToken.None));
        Assert.Equal(3L, await ScalarAsync<long>($"SELECT count(*) FROM {_schema}.receipts"));
        Assert.True(sink.Health.Healthy);
    }

    /// <summary>A call whose messages were all stored before (a replay after the acknowledgement was lost) still has a receipt: the destination's newest.</summary>
    [Fact]
    public async Task A_call_of_duplicates_only_has_the_newest_receipt()
    {
        if (Skip()) return;
        await using (var first = await StartedAsync()) await SendAsync(first, Msg("a"), Msg("b"), Msg("c"));
        var next = await StartedAsync();
        await SendAsync(next, Msg("a"), Msg("b"));
        Assert.EndsWith("|c", next.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal(["a", "b", "c"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>Many keys at once, each with one call at a time (as callers do): every key's rows are in the order of its calls, each message once.</summary>
    [Fact]
    public async Task Calls_of_different_keys_run_in_parallel_and_each_key_keeps_its_order()
    {
        if (Skip()) return;
        var sink = await StartedAsync(("MaxConnections", "8"));
        int inFlight = 0, most = 0;
        var sent = new Dictionary<string, List<string>>();
        await Task.WhenAll(Enumerable.Range(0, 16).Select(async k =>
        {
            var key = "k" + k;
            var ids = new List<string>();
            lock (sent) sent[key] = ids;
            var rng = new Random(k);
            for (var call = 0; call < 25; call++)
            {
                var batch = Enumerable.Range(0, rng.Next(1, 40)).Select(i => Msg($"{key}-{call}-{i}", key)).ToArray();
                ids.AddRange(batch.Select(m => m.MessageId));
                var now = Interlocked.Increment(ref inFlight);
                lock (sent) most = Math.Max(most, now);
                await SendAsync(sink, batch);
                Interlocked.Decrement(ref inFlight);
            }
        }));
        var rows = await RowsAsync();
        Assert.Equal(sent.Values.Sum(v => v.Count), rows.Count);
        foreach (var (key, ids) in sent) Assert.Equal(ids, rows.Where(r => r.Key == key).Select(r => r.Id));
        Assert.True(most > 1, "the calls did not overlap");
        output.WriteLine($"{rows.Count} rows, at most {most} calls at a time");
    }

    /// <summary>
    /// A transaction parked at its COMMIT, or in the middle of its insert (after 25 of 50 rows), and its session killed: nothing of the call is
    /// visible, its acknowledgement faults, and sending it again stores it once, in order. Until then it is not acknowledged.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_call_killed_in_the_middle_leaves_nothing_and_is_not_acknowledged(bool atCommit)
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before", "slow"));
        var receipt = sink.ReceiptOf("slow");
        var key = Random.Shared.NextInt64(1, long.MaxValue);
        var batch = Enumerable.Range(0, 50).Select(i => Msg($"s{i}", "slow")).Append(Beat("beat", "slow")).ToArray();
        await using (var holder = await ParkAsync(_schema, key, atCommit ? "NEW.key = 'slow'" : "NEW.message_id = 's25'", atCommit))
        {
            var call = await sink.SendAsync(batch, CancellationToken.None);
            Assert.True(await ParkedAsync(_app));
            await Task.Delay(500);
            Assert.False(call.IsCompleted);
            Assert.Equal(51, sink.Health.PendingMessages);
            Assert.Equal(["before"], (await RowsAsync()).Select(r => r.Id));
            Assert.Equal(0L, await ScalarAsync<long>($"SELECT count(*) FROM {_schema}.heartbeats"));
            Assert.Equal(receipt, sink.ReceiptOf("slow"));
            Assert.Equal(1L, await KillAsync(_app, "AND wait_event = 'advisory'"));
            await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(30)));
        }
        Assert.Equal(["before"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal(0L, await ScalarAsync<long>($"SELECT count(*) FROM {_schema}.heartbeats"));
        Assert.Equal(receipt, sink.ReceiptOf("slow"));
        Assert.False(sink.Health.Healthy);
        Assert.Equal(0, await SendUntilAsync(sink, batch)); // sent again at once: the pool lost the killed connection only
        Assert.Equal(new[] { "before" }.Concat(Enumerable.Range(0, 50).Select(i => $"s{i}")), (await RowsAsync()).Select(r => r.Id));
        Assert.EndsWith("|s49", sink.ReceiptOf("slow"), StringComparison.Ordinal);
        Assert.True(sink.Health.Healthy);
        Assert.Empty(await sink.AuditAsync(["slow"], CancellationToken.None));
    }

    /// <summary>
    /// A COMMIT whose outcome the sink cannot know: Postgres has it on disk and waits for a synchronous standby that never answers, and the session is
    /// killed meanwhile ("the transaction has already committed locally"). The call faults although its rows are there; sent again, nothing is stored
    /// twice, the receipt is the newest, and nothing is taken for a go-back. (It changes synchronous_standby_names of the whole server, for a moment.)
    /// </summary>
    [Fact]
    public async Task A_commit_whose_outcome_is_unknown_faults_and_sending_again_stores_nothing_twice()
    {
        if (Skip()) return;
        if (await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") is { Length: > 0 }
            || !await ScalarAsync<bool>("SELECT rolsuper FROM pg_roles WHERE rolname = current_user"))
        {
            output.WriteLine("the server has synchronous standbys, or the tests' role is no superuser: not tested (it would change the server's setting)");
            return;
        }
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        Task call;
        try
        {
            await ExecAsync($"ALTER SYSTEM SET synchronous_standby_names = '{NoStandby}'");
            await ExecAsync("SELECT pg_reload_conf()");
            call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            var waiting = false;
            for (var i = 0; i < 400 && !waiting; i++)
            {
                waiting = await ScalarAsync<long>("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event = 'SyncRep'", _app) > 0;
                if (!waiting) await Task.Delay(25);
            }
            Assert.True(waiting, "the commit did not wait for the standby");
            await Task.Delay(300);
            Assert.False(call.IsCompleted);
            Assert.Equal(1L, await KillAsync(_app, "AND wait_event = 'SyncRep'"));
            await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(30)));
        }
        finally
        {
            await ExecAsync("ALTER SYSTEM RESET synchronous_standby_names");
            await ExecAsync("SELECT pg_reload_conf()");
        }
        Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id)); // committed, although the call failed
        Assert.EndsWith("|before", sink.ReceiptOf("db"), StringComparison.Ordinal);
        await SendAsync(sink, Msg("a"), Msg("b"), Msg("c"));
        Assert.Equal(["before", "a", "b", "c"], (await RowsAsync()).Select(r => r.Id));
        Assert.EndsWith("|c", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        Assert.False(sink.Health.Failed);
    }

    /// <summary>
    /// The identity is taken at the insert and the row becomes visible at the commit: a call of another key that commits first shows a higher seq
    /// before a lower one is visible. One cursor over all keys (seq > the last seq read) would pass over the lower one for good; per key it cannot
    /// happen. The acknowledgement comes when the commit has returned, not before.
    /// </summary>
    [Fact]
    public async Task Seq_order_is_not_commit_order_across_keys_and_the_acknowledgement_follows_the_commit()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var key = Random.Shared.NextInt64(1, long.MaxValue);
        var holder = await ParkAsync(_schema, key, "NEW.key = 'slow'", atCommit: true);
        Task slow;
        try
        {
            slow = await sink.SendAsync([Msg("slow-1", "slow"), Msg("slow-2", "slow")], CancellationToken.None);
            Assert.True(await ParkedAsync(_app));
            await SendAsync(sink, Msg("fast-1", "fast"));
            var visible = await RowsAsync();
            Assert.Equal(["fast-1"], visible.Select(r => r.Id));
            Assert.False(slow.IsCompleted);
            Assert.Null(sink.ReceiptOf("slow"));
            var cursor = visible.Max(r => r.Seq); // where one cursor over all keys would be now
            await using var unlock = new NpgsqlCommand($"SELECT pg_advisory_unlock({key})", holder);
            await unlock.ExecuteNonQueryAsync();
            await slow.WaitAsync(TimeSpan.FromSeconds(30));
            var rows = await RowsAsync();
            Assert.Equal(["slow-1", "slow-2", "fast-1"], rows.Select(r => r.Id)); // in the order of the identity
            Assert.All(rows.Where(r => r.Key == "slow"), r => Assert.True(r.Seq < cursor, "a row a single cursor would never read"));
            Assert.EndsWith("|slow-2", sink.ReceiptOf("slow"), StringComparison.Ordinal);
        }
        finally { await holder.DisposeAsync(); }
    }

    [Fact]
    public async Task After_Postgres_restarts_calls_fail_and_the_sink_recovers_by_itself()
    {
        if (Skip()) return;
        if (RestartCommand is null) { output.WriteLine("LOGMINER_PG_RESTART is not set: not tested"); return; }
        var sink = await StartedAsync(("MaxConnections", "8"));
        // eight connections in the pool, all of them broken by the restart
        await Task.WhenAll(Enumerable.Range(0, 8).Select(k => SendAsync(sink, [.. Enumerable.Range(0, 200).Select(i => Msg($"warm-{k}-{i}", "w" + k))])));
        await SendAsync(sink, Msg("a"));
        await RestartAsync();
        var failed = await SendUntilAsync(sink, Msg("b"), Msg("c"));
        output.WriteLine($"calls that failed after the restart: {failed}");
        Assert.InRange(failed, 0, 2); // not one per broken connection of the pool (measured: 1)
        await SendAsync(sink, Msg("d"));
        Assert.Equal(["a", "b", "c", "d"], (await RowsAsync()).Where(r => r.Key == "db").Select(r => r.Id));
        Assert.True(sink.Health.Healthy);
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>synchronous_commit off acknowledges what a crash may take: refused at the start, and in a transaction whose session has it (a role's
    /// default, taken up by a new connection), unless allowed.</summary>
    [Fact]
    public async Task Commits_that_are_not_durable_are_refused_unless_allowed()
    {
        if (Skip()) return;
        var asynchronous = new NpgsqlConnectionStringBuilder(ConnectionString) { ApplicationName = _app, Options = "-c synchronous_commit=off" }.ConnectionString;
        var refused = Sink(("ConnectionString", asynchronous));
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => refused.StartAsync(CancellationToken.None));
        Assert.Contains("synchronous_commit = off", e.Message, StringComparison.Ordinal);
        Assert.Contains("AllowUndurableCommits", e.Message, StringComparison.Ordinal);
        var allowed = await StartedAsync(("ConnectionString", asynchronous), ("AllowUndurableCommits", "true"));
        await SendAsync(allowed, Msg("a"));

        // a role whose default changes while the sink runs
        var role = "lm_r_" + Guid.NewGuid().ToString("N")[..10];
        var password = Guid.NewGuid().ToString("N");
        await ExecAsync($"CREATE ROLE {role} LOGIN PASSWORD '{password}'; GRANT CREATE ON DATABASE {new NpgsqlConnectionStringBuilder(ConnectionString).Database ?? "postgres"} TO {role};");
        var schema = NewSchema();
        try
        {
            var asRole = new NpgsqlConnectionStringBuilder(ConnectionString) { Username = role, Password = password, ApplicationName = _app + "r" }.ConnectionString;
            await using var sink = TestPostgres.Sink(schema, _app + "r", ("ConnectionString", asRole));
            await sink.StartAsync(CancellationToken.None);
            await SendAsync(sink, Msg("b"));
            await ExecAsync($"ALTER ROLE {role} SET synchronous_commit = off");
            await KillAsync(_app + "r"); // its next connection takes the new default
            await Assert.ThrowsAnyAsync<Exception>(() => SendUntilRefusedAsync(sink));
            Assert.True(sink.Health.Failed);
            Assert.Contains("synchronous_commit = off", sink.Health.LastError, StringComparison.Ordinal);
            await Assert.ThrowsAsync<IOException>(async () => await sink.SendAsync([Msg("d")], CancellationToken.None));
            Assert.Equal(["b"], (await TestPostgres.RowsAsync(schema)).Select(r => r.Id));
        }
        finally
        {
            await KillAsync(_app + "r");
            await DropAsync(schema);
            await ExecAsync($"REVOKE ALL ON DATABASE {new NpgsqlConnectionStringBuilder(ConnectionString).Database ?? "postgres"} FROM {role}; DROP ROLE {role};");
        }

        static async Task SendUntilRefusedAsync(PostgresSink sink)
        {
            // the killed connection may fail one call first; the next one is refused
            for (var i = 0; i < 5; i++)
            {
                try { await SendAsync(sink, Msg("c")); }
                catch (Exception) when (!sink.Health.Failed) { continue; }
                return;
            }
        }
    }

    /// <summary>A consumer that deletes what it processed, here the newest rows of one stream while older rows of another stay: not missing, nothing to
    /// go back for, and the audit lets the log go. (A rule that called a row beyond the table's highest seq lost would rewind here.)</summary>
    [Fact]
    public async Task Rows_a_consumer_deleted_are_not_lost()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a1", "a"), Msg("a2", "a"));
        await SendAsync(sink, Msg("b1", "b"), Msg("b2", "b"));
        var (a, b) = (sink.ReceiptOf("a")!, sink.ReceiptOf("b")!);
        await ExecAsync($"DELETE FROM {_schema}.events WHERE key = 'b'");
        Assert.Empty(await sink.AuditAsync(["a", "b"], CancellationToken.None));
        var next = await StartedAsync();
        var states = await next.VerifyAsync(new Dictionary<string, string> { ["a"] = a, ["b"] = b }, CancellationToken.None);
        Assert.Equal((ReceiptState.Present, ReceiptState.Unknown), (states["a"], states["b"]));
        await ExecAsync($"DELETE FROM {_schema}.events");
        Assert.Equal(ReceiptState.Unknown, (await next.VerifyAsync(new Dictionary<string, string> { ["a"] = a }, CancellationToken.None))["a"]);
        await SendAsync(sink, Msg("b3", "b"));
        Assert.Empty(await sink.AuditAsync(["a", "b"], CancellationToken.None));
        Assert.False(sink.Health.Failed);
    }

    [Fact]
    public async Task A_truncated_table_is_not_lost()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"), Msg("b"));
        var receipt = sink.ReceiptOf("db")!;
        await ExecAsync($"TRUNCATE {_schema}.events");
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        var next = await StartedAsync();
        Assert.Equal(ReceiptState.Unknown, (await next.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None))["db"]);
        await SendAsync(sink, Msg("c")); // the identity goes on
        Assert.Equal(["c"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal(ReceiptState.Unknown, (await next.VerifyAsync(new Dictionary<string, string> { ["x"] = "garbage", ["y"] = "pg|not-a-guid|1|a" }, CancellationToken.None))["x"]);
    }

    [Fact]
    public async Task A_schema_dropped_and_created_again_is_another_destination()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"));
        var receipt = sink.ReceiptOf("db")!;
        await ExecAsync($"DROP SCHEMA {_schema} CASCADE");
        var next = await StartedAsync();
        Assert.NotEqual(sink.DestinationId, next.DestinationId);
        Assert.Equal(ReceiptState.OtherDestination, (await next.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None))["db"]);
        // the old one does not write into the new destination, and is done with
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b")));
        Assert.True(sink.Health.Failed);
        Assert.Contains("another destination", (await sink.AuditAsync(["db"], CancellationToken.None))["db"], StringComparison.Ordinal);
        await SendAsync(next, Msg("b"));
        Assert.Equal(["b"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>A sink whose tables were dropped under it (nothing created again) is done with: the next one creates them again, as another destination.</summary>
    [Fact]
    public async Task Tables_dropped_under_the_sink_end_it()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"));
        await ExecAsync($"DROP SCHEMA {_schema} CASCADE");
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b")));
        Assert.True(sink.Health.Failed);
        Assert.Contains("not as they were", sink.Health.LastError, StringComparison.Ordinal);
    }

    /// <summary>
    /// An older backup restored, or a standby that took over without the newest commits: rows, receipts and identity go back together, the identity
    /// as it was or ahead of it (as after a crash, measured: 30 ahead of the last committed value). The receipts that it lost are Lost, the older one
    /// Present; the running sink notices before it stores anything, and so does its audit.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(30)]
    public async Task An_older_backup_lost_what_it_acknowledged(int identityAhead)
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"), Msg("b"));
        await SendAsync(sink, Msg("x", "other"));
        var (b, x) = (sink.ReceiptOf("db")!, sink.ReceiptOf("other")!);
        var backup = await BackupAsync(_schema);
        await SendAsync(sink, Msg("c"), Msg("d"));
        await SendAsync(sink, Beat("beat", "db"));
        var d = sink.ReceiptOf("db")!;
        await RestoreAsync(_schema, backup, identityAhead);

        var next = await StartedAsync();
        var states = await next.VerifyAsync(new Dictionary<string, string> { ["db"] = d, ["other"] = x }, CancellationToken.None);
        Assert.Equal((ReceiptState.Lost, ReceiptState.Present), (states["db"], states["other"]));
        Assert.Equal(ReceiptState.Present, (await next.VerifyAsync(new Dictionary<string, string> { ["db"] = b }, CancellationToken.None))["db"]); // the older receipt

        // the running sink: its audit, and any call of the stream that went back
        Assert.Contains("went back", (await sink.AuditAsync(["db", "other"], CancellationToken.None))["db"], StringComparison.Ordinal);
        Assert.True(sink.Health.Failed);
        await Assert.ThrowsAsync<IOException>(async () => await sink.SendAsync([Msg("e")], CancellationToken.None));
        Assert.Equal(["a", "b", "x"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>The same restore while the sink keeps sending, without an audit in between: the first call of the stream that went back is refused before
    /// it commits (it would store newer rows before the repetition of the lost ones), also one that holds a heartbeat only (a position may move behind
    /// its acknowledgement).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_call_of_a_stream_that_went_back_is_refused(bool heartbeat)
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"));
        var backup = await BackupAsync(_schema);
        await SendAsync(sink, Msg("b"));
        await RestoreAsync(_schema, backup, identityAhead: 30); // the identity is no witness: the next seq is beyond everything acknowledged
        var e = await Assert.ThrowsAnyAsync<Exception>(() => heartbeat ? SendAsync(sink, Beat("beat", "db")) : SendAsync(sink, Msg("c")));
        Assert.Contains("went back", e.Message, StringComparison.Ordinal);
        Assert.True(sink.Health.Failed);
        Assert.Equal(["a"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal(0L, await ScalarAsync<long>($"SELECT count(*) FROM {_schema}.heartbeats"));
    }

    /// <summary>The rows deleted from the end and the identity reset, the receipts left as they were (no backup restores that): the identity is behind
    /// what was acknowledged, so the running sink refuses its next call and a new one refuses to start, saying how to go on.</summary>
    [Fact]
    public async Task An_identity_that_went_back_is_refused()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"), Msg("b"));
        await SendAsync(sink, Msg("x", "other"));
        var seqOfB = (await RowsAsync()).Single(r => r.Id == "b").Seq;
        await ExecAsync($"DELETE FROM {_schema}.events WHERE seq >= {seqOfB}; SELECT setval('{_schema}.events_seq_seq', {seqOfB - 1});");
        var e = await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("y", "other")));
        Assert.Contains("identity", e.Message, StringComparison.Ordinal);
        Assert.True(sink.Health.Failed);
        var next = Sink();
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => next.StartAsync(CancellationToken.None));
        Assert.Contains("setval", refused.Message, StringComparison.Ordinal);
        Assert.Equal(["a"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>A heartbeat is acknowledged like any message, upserted as the newest of its stream (several of one stream in a call: the last), and is no
    /// message of its stream: not a row of events, not a receipt.</summary>
    [Fact]
    public async Task Heartbeats_are_the_newest_per_stream_and_never_a_receipt()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"), Msg("b"));
        var receipt = sink.ReceiptOf("db");
        await SendAsync(sink, Beat("hb1", "db"));
        await SendAsync(sink, Beat("hb2", "db"), Beat("hb3", "quiet"), Beat("hb4", "db"));
        Assert.Equal(receipt, sink.ReceiptOf("db"));
        Assert.Null(sink.ReceiptOf("quiet"));
        Assert.Equal(["a", "b"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal("db=hb4,quiet=hb3", await ScalarAsync<string>($"SELECT string_agg(database || '=' || message_id || CASE WHEN convert_from(payload, 'UTF8') = message_id THEN '' ELSE '!' END, ',' ORDER BY database) FROM {_schema}.heartbeats"));
        await SendAsync(sink, Msg("c"), Beat("hb5", "db"), Msg("d"));
        Assert.EndsWith("|d", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal("hb5", await ScalarAsync<string>($"SELECT message_id FROM {_schema}.heartbeats WHERE database = 'db'"));
        await ExecAsync($"DELETE FROM {_schema}.heartbeats");
        Assert.Empty(await sink.AuditAsync(["db", "quiet"], CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentException>(async () => await sink.SendAsync([new SinkMessage { Kind = SinkMessageKind.Heartbeat, Destination = "d", Key = "k", MessageId = "nameless", Payload = new byte[1] }], CancellationToken.None));
    }

    /// <summary>
    /// An nvarchar that holds half a surrogate pair comes as a \ud83d escape in the envelope (docs/nats.md, "Values"). Postgres's jsonb refuses it, and
    /// its json takes it but fails to read it: the payload is bytea, kept byte for byte. Names, keys and headers are text, which holds neither half a
    /// pair nor a NUL: there they become U+FFFD; a message id that holds one is refused (changed, it could take another's place).
    /// </summary>
    [Fact]
    public async Task A_lone_surrogate_is_kept_exactly_in_the_payload()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var layout = new TableLayout(5, "kund\ud83d", 1, "dbo", "t", 1, DataCompression.None,
        [
            new ColumnLayout { ColumnId = 1, PartitionColumnId = 1, Name = "id", Type = SqlType.Int, MaxLength = 4, MaxInRowLength = 4, LeafOffset = 4, LeafNullBit = 1, KeyOrdinal = 1 },
            new ColumnLayout { ColumnId = 2, PartitionColumnId = 2, Name = "v", Type = SqlType.NVarChar, MaxLength = -1, MaxInRowLength = 8000, LeafOffset = -1, LeafNullBit = 2, IsNullable = true },
        ]);
        var message = new EventEncoder(new EncoderOptions { ServerName = "it" }).Encode(new ChangeEvent
        {
            Table = layout, Op = ChangeOp.Create, Lsn = new Lsn(1, 1, 1), CommitLsn = new Lsn(1, 1, 1), Sequence = 0, After = new LogMiner.Rows.RowImage(layout, [1, "a\ud83db\0"]),
        });
        Assert.Contains("\\ud83d", Encoding.UTF8.GetString(message.Payload.Span), StringComparison.Ordinal);
        await SendAsync(sink, message);
        var row = (await RowsAsync()).Single();
        Assert.Equal(message.Payload.ToArray(), row.Payload);
        Assert.Equal("kund�", row.Database);
        Assert.Equal("kund�", await ScalarAsync<string>($"SELECT headers->>'lm-db' FROM {_schema}.events"));
        Assert.EndsWith("|" + message.MessageId, sink.ReceiptOf("kund\ud83d"), StringComparison.Ordinal);
        var jsonb = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync<string>($"SELECT convert_from(payload, 'UTF8')::jsonb::text FROM {_schema}.events"));
        Assert.Equal("22P02", jsonb.SqlState);
        Assert.Equal(Encoding.UTF8.GetString(message.Payload.Span), await ScalarAsync<string>($"SELECT convert_from(payload, 'UTF8')::json::text FROM {_schema}.events"));
        var json = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync<string>($"SELECT (convert_from(payload, 'UTF8')::json -> 'after' ->> 'v') FROM {_schema}.events"));
        Assert.Equal("22P02", json.SqlState);
        await Assert.ThrowsAsync<ArgumentException>(async () => await sink.SendAsync([Msg("id\0with a NUL")], CancellationToken.None));
    }

    [Fact]
    public async Task Disposing_ends_in_bounded_time_while_a_call_hangs()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var key = Random.Shared.NextInt64(1, long.MaxValue);
        await using var holder = await ParkAsync(_schema, key, "true", atCommit: false);
        var call = await sink.SendAsync([Msg("a")], CancellationToken.None);
        Assert.True(await ParkedAsync(_app));
        var sw = Stopwatch.StartNew();
        await sink.DisposeAsync();
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(9), $"{sw.Elapsed}");
        await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(10)));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await sink.SendAsync([Msg("b")], CancellationToken.None));
        Assert.Empty(await RowsAsync());
    }

    [Fact]
    public async Task Sending_before_the_start_or_after_a_failed_start_is_refused()
    {
        if (Skip()) return;
        var sink = Sink();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await sink.SendAsync([Msg("a")], CancellationToken.None));
        var unreachable = Sink(("ConnectionString", new NpgsqlConnectionStringBuilder(ConnectionString) { Port = 1, Timeout = 2 }.ConnectionString));
        await Assert.ThrowsAnyAsync<Exception>(() => unreachable.StartAsync(CancellationToken.None));
        Assert.False(unreachable.Health.Healthy);
        Assert.NotNull(unreachable.Health.LastError);
    }

    /// <summary>What the engine logs at warning and above.</summary>
    private sealed class Warnings : Microsoft.Extensions.Logging.ILogger
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _lines = new();
        public IReadOnlyCollection<string> Lines => _lines;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => logLevel >= Microsoft.Extensions.Logging.LogLevel.Warning;
        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel)) _lines.Enqueue($"{logLevel}: {formatter(state, exception)}{(exception is null ? "" : $" ({exception.Message})")}");
        }
    }

    /// <summary>
    /// SQL Server and the miner, and a Postgres restored from an older backup while they run (rows, receipts and identity as they were then, the
    /// identity ahead as after a crash). The position, durable, is behind rows 4 and 5; the destination is not. The audit notices before the log behind
    /// them is released and nothing is stored on top; the run ends, as the host ends one whose sink failed, and the next run publishes them again by
    /// itself, from the safe position or from the transaction of row 3 (the newest change Postgres still has), whose log SQL Server still has. As the
    /// JetStream power-failure test, with a restore for the power failure. No release is refused: a position written back to read row 3's transaction
    /// again names no transaction, and was made releasable, so sp_repldone refused every release (`sp_repldone failed ...`) until the next transaction,
    /// and the log was released only after it (found after the review of the reconciliation: this test failed in about a third of runs).
    /// </summary>
    [Fact]
    public async Task What_an_older_backup_lost_is_published_again()
    {
        if (Skip()) return;
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        try
        {
            var store = new LogMiner.Pipeline.MemoryCheckpointStore();
            var warnings = new Warnings();
            async Task<(LogMiner.SqlServer.CaptureEngine Engine, PostgresSink Sink)> RunAsync()
            {
                var sink = Sink();
                var engine = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(2),
                    Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Latest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store, warnings);
                await engine.StartAsync(CancellationToken.None);
                for (var i = 0; i < 400 && engine.Captures.Any(c => !c.Live || c.HoldingForBaseline); i++) await Task.Delay(20);
                return (engine, sink);
            }
            async Task<List<int>> IdsAsync() => (await RowsAsync()).Select(r => System.Text.Json.JsonDocument.Parse(r.Payload).RootElement.GetProperty("after").GetProperty("id").GetInt32()).ToList();
            async Task InsertAsync(int id, bool arrives = true)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; arrives && i < 400 && !(await IdsAsync()).Contains(id); i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            for (var id = 1; id <= 3; id++) { await InsertAsync(id); await Task.Delay(2500); } // several looks: there is a safe position, and log was released behind it
            var safe = (await store.LoadAsync(db, CancellationToken.None))!.Safe;
            Assert.NotNull(safe);
            Assert.True(engine.Captures.Single().ReleasedThrough < safe.CommitLsn && !engine.Captures.Single().ReleasedThrough.IsZero);
            var backup = await BackupAsync(_schema); // what the backup has
            await InsertAsync(4);
            await InsertAsync(5);
            for (var i = 0; i < 200 && (await store.LoadAsync(db, CancellationToken.None))!.LastCommitLsn < engine.Captures.Single().AcknowledgedCommit; i++) await Task.Delay(20);
            Assert.Equal([1, 2, 3, 4, 5], await IdsAsync());
            await RestoreAsync(_schema, backup, identityAhead: 30); // at this moment it is restored
            Assert.Equal([1, 2, 3], await IdsAsync());
            var released = engine.Captures.Single().ReleasedThrough;
            for (var i = 0; i < 200 && engine.AuditProblem is null; i++) await Task.Delay(50);
            Assert.Contains("went back", engine.AuditProblem, StringComparison.Ordinal);
            Assert.True(sink.Health.Failed);
            await InsertAsync(6, arrives: false);
            await Task.Delay(5000); // release intervals pass: nothing is released, nothing is stored on top
            Assert.Equal(released, engine.Captures.Single().ReleasedThrough);
            Assert.Equal([1, 2, 3], await IdsAsync());
            // the host ends a run whose sink failed and starts the next one from the durable state
            await engine.DisposeAsync();
            await sink.DisposeAsync();
            (engine, sink) = await RunAsync();
            for (var i = 0; i < 400 && (await IdsAsync()).Count < 6; i++) await Task.Delay(20);
            Assert.Equal([1, 2, 3, 4, 5, 6], await IdsAsync());
            await Task.Delay(5000); // and the log behind it is released again
            await InsertAsync(7);
            Assert.Equal([1, 2, 3, 4, 5, 6, 7], await IdsAsync());
            Assert.Null(engine.AuditProblem);
            Assert.Empty(engine.ForeignReleases);
            var refused = warnings.Lines.Where(l => l.Contains("sp_repldone failed", StringComparison.Ordinal)).ToList();
            foreach (var line in warnings.Lines) output.WriteLine(line); // which way it went back, too
            Assert.Empty(refused);
            Assert.True(engine.Captures.Single().ReleasedThrough > released);
            await engine.DisposeAsync();
            await sink.DisposeAsync();
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }

    /// <summary>A row or a marker of a load: no stream, no position.</summary>
    private static SinkMessage LoadRow(string id, string db) => new()
    {
        Database = db, Destination = "cdc.s." + db, Key = db, MessageId = id, Payload = Encoding.UTF8.GetBytes(id), Headers = [new("lm-db", db), new("lm-op", "r")],
    };

    private static StreamQuery Ask(string db, string identity = "1", string? receipt = null) => new("cdc.s." + db, $"{db}#{identity}", $"{db}:{identity}:", receipt);

    /// <summary>
    /// The newest change of each stream the destination holds (in <c>streams</c>, kept with its row): past rows of loads, which have none, and heartbeats,
    /// which are not rows, with its id, headers, payload and position; none of a database it never stored anything of; it cannot tell (left out) for a
    /// database of which it holds rows of loads only. A consumer that deleted the rows takes nothing from it (found by a review: the newest change was
    /// read from the rows, and after a consumer deleted them it could not tell). A restore from an older backup takes it back with the rows.
    /// </summary>
    [Fact]
    public async Task The_newest_change_of_each_stream_is_found()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a1"), Msg("a2"), Msg("x1", "other"));
        var backup = await BackupAsync(_schema);
        await SendAsync(sink, Msg("a3"), LoadRow("a-r1", "db"), LoadRow("a-r2", "db"));
        await SendAsync(sink, Beat("beat", "db"));
        await SendAsync(sink, LoadRow("q-r1", "quiet"));
        await SendAsync(sink, Msg("g1", "gone"));
        await ExecAsync($"DELETE FROM {_schema}.events WHERE database IN ('gone', 'db')"); // a consumer's retention
        var ask = new[] { "db", "other", "quiet", "gone", "none" }.ToDictionary(d => d, d => Ask(d));
        var held = await sink.NewestChangesAsync(ask, CancellationToken.None);
        var db = held["db"].Newest!;
        Assert.Equal(("a3", "a3", "db"), (db.MessageId, Encoding.UTF8.GetString(db.Payload.Span), db.Headers.Single(h => h.Key == "lm-db").Value));
        Assert.Equal("a3", Encoding.UTF8.GetString(db.Position!.Value.Bytes));
        Assert.Equal("x1", held["other"].Newest!.MessageId);
        Assert.False(held.ContainsKey("quiet"), "of quiet it holds a row of a load only: whether it ever held a change cannot be told");
        Assert.True(held["none"] is { Newest: null, Later: null }, "of none it holds nothing");
        Assert.Equal("g1", held["gone"].Newest!.MessageId); // its rows were deleted: what it acknowledged is kept apart from them
        Assert.All(held.Values, h => Assert.True(h.Later is null && h.Failure is null));
        // each with the receipt ReceiptOf would give for it (x1 is the newest message acknowledged of other), which the destination has
        Assert.Equal(sink.ReceiptOf("other"), held["other"].Newest!.Receipt);
        var a3 = db.Receipt!;
        Assert.Equal(ReceiptState.Unknown, (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = a3 }, CancellationToken.None))["db"]); // deleted by the consumer
        await RestoreAsync(_schema, backup);
        var restored = await StartedAsync();
        held = await restored.NewestChangesAsync(ask, CancellationToken.None);
        Assert.Equal(("a2", "x1"), (held["db"].Newest!.MessageId, held["other"].Newest!.MessageId));
        // the receipt of a3, kept with a position that went back to it, says that it went back again; that of a2 that it has it
        Assert.Equal(ReceiptState.Lost, (await restored.VerifyAsync(new Dictionary<string, string> { ["db"] = a3 }, CancellationToken.None))["db"]);
        Assert.Equal(ReceiptState.Present, (await restored.VerifyAsync(new Dictionary<string, string> { ["db"] = held["db"].Newest!.Receipt! }, CancellationToken.None))["db"]);
    }

    /// <summary>
    /// A database whose stream has another identity after this one (the source made a new generation, and a state from before it came back): asked for the
    /// older identity, the destination says that it holds a change of another identity stored after this one's newest (Later); asked for the newer one, its
    /// newest change and nothing later; asked for one it holds nothing of while it holds the database's: it cannot tell. (Found by a review: only the newest
    /// change of the database was asked for, and one of another identity said nothing.)
    /// </summary>
    [Fact]
    public async Task A_change_of_another_identity_stored_after_this_one_is_told()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a1"), Msg("a2"));
        await SendAsync(sink, Msg("b1", identity: "2"), Msg("b2", identity: "2"), LoadRow("b-r1", "db"));
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db") }, CancellationToken.None);
        Assert.Equal(("a2", "b2"), (held["db"].Newest?.MessageId, held["db"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db", "2") }, CancellationToken.None);
        Assert.Equal(("b2", null), (held["db"].Newest?.MessageId, held["db"].Later?.MessageId));
        held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db", "3") }, CancellationToken.None);
        Assert.False(held.ContainsKey("db"));
    }

    /// <summary>
    /// A change sent again (its acknowledgement was lost) after a consumer deleted its row is stored again, since its id is free again; the newest change
    /// of the stream stays the newest it holds (<c>streams</c> moves to a higher position only). Without that it said the older one, and a whole-server
    /// restore was compared with that (design.md, "Not covered", as JetStream after its duplicate window).
    /// </summary>
    [Fact]
    public async Task A_change_sent_again_after_a_consumer_deleted_it_leaves_the_newest_change()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a1"), Msg("a2"), Msg("a3"));
        await ExecAsync($"DELETE FROM {_schema}.events WHERE message_id = 'a1'"); // a consumer that deletes what it has read
        await SendAsync(sink, Msg("a1"));
        Assert.Equal(1L, await ScalarAsync<long>($"SELECT count(*) FROM {_schema}.events WHERE message_id = 'a1'")); // the premise: stored again
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db") }, CancellationToken.None);
        Assert.Equal("a3", held["db"].Newest?.MessageId);
    }

    /// <summary>
    /// The destination is restored from a backup made before the safe position: it lost more than what was published since then, and the log behind the
    /// safe position was released. Its receipt says that it lost what it acknowledged; its newest change of the stream says how much: the next run goes
    /// back to that change's transaction, read again from its beginning, and every change is stored again. (Before, it went back to the safe position
    /// only, and the changes between were neither published again nor recorded as a gap: measured with this sink.)
    /// </summary>
    [Fact]
    public async Task What_a_backup_from_before_the_safe_position_lost_is_published_again()
    {
        if (Skip()) return;
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        var gaps = new List<LogMiner.Capture.CaptureGap>();
        try
        {
            var store = new LogMiner.Pipeline.MemoryCheckpointStore();
            async Task<(LogMiner.SqlServer.CaptureEngine Engine, PostgresSink Sink)> RunAsync()
            {
                var sink = Sink();
                var engine = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(1),
                    Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Earliest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                    Gaps = new GapList(gaps),
                }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                return (engine, sink);
            }
            async Task<List<int>> IdsAsync() => (await RowsAsync()).Select(r => System.Text.Json.JsonDocument.Parse(r.Payload).RootElement.GetProperty("after").GetProperty("id").GetInt32()).ToList();
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await IdsAsync()).Contains(id); i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            await InsertAsync(1);
            await InsertAsync(2);
            var backup = await BackupAsync(_schema); // what the backup has: 1 and 2
            for (var id = 3; id <= 6; id++) { await InsertAsync(id); await Task.Delay(2200); } // several looks: the safe position moves on, the log behind it is released
            var safe = (await store.LoadAsync(db, CancellationToken.None))!.Safe;
            var commitOf2 = LogMiner.Lsn.Parse((await RowsAsync()).Select(r => System.Text.Json.JsonDocument.Parse(r.Payload).RootElement).Single(e => e.GetProperty("after").GetProperty("id").GetInt32() == 2).GetProperty("source").GetProperty("commit_lsn").GetString());
            Assert.True(safe is { } s && s.CommitLsn > commitOf2 && engine.Captures.Single().ReleasedThrough >= commitOf2, $"safe {safe?.CommitLsn}, released through {engine.Captures.Single().ReleasedThrough}, 2 at {commitOf2}"); // the premise
            await RestoreAsync(_schema, backup, identityAhead: 30);
            Assert.Equal([1, 2], await IdsAsync());
            // the run whose sink failed ends, and the next one starts from the durable state
            await engine.DisposeAsync(); await sink.DisposeAsync();
            (engine, sink) = await RunAsync();
            await InsertAsync(7);
            for (var i = 0; i < 400 && (await IdsAsync()).Count < 7; i++) await Task.Delay(20);
            Assert.Equal([1, 2, 3, 4, 5, 6, 7], (await IdsAsync()).Order());
            Assert.Empty(gaps);
            await engine.DisposeAsync(); await sink.DisposeAsync();
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }

    private sealed class GapList(List<LogMiner.Capture.CaptureGap> gaps) : LogMiner.Capture.IGapLog
    {
        public Task RecordAsync(LogMiner.Capture.CaptureGap gap, bool resync, CancellationToken ct) { lock (gaps) gaps.Add(gap); return Task.CompletedTask; }
    }

    /// <summary>Sessions killed at any moment (pg_terminate_backend) while several keys send in parallel, sending again as the pipeline does: every
    /// message is stored once, and each key's rows are in the order of its calls.</summary>
    [Fact]
    public void Whatever_happens_to_its_sessions_each_message_is_stored_once_in_order()
    {
        if (Skip()) return;
        Property.Test(tc => Blocking.Run(() => KillsAsync(tc)), new Settings { TestCases = TestServer.Cases(8), SuppressHealthCheck = HealthCheck.TooSlow });
    }

    private async Task KillsAsync(TestCase tc)
    {
        var (schema, app) = (NewSchema(), "lm-p-" + Guid.NewGuid().ToString("N")[..10]);
        try
        {
            await using var sink = TestPostgres.Sink(schema, app, ("MaxConnections", "4"));
            await sink.StartAsync(CancellationToken.None);
            var keys = Enumerable.Range(0, tc.Draw(Generators.Integers().Min(1).Max(4), "keys")).Select(k => "k" + k).ToArray();
            var sent = keys.ToDictionary(k => k, _ => new List<string>());
            for (var step = tc.Draw(Generators.Integers().Min(2).Max(5), "steps"); step > 0; step--)
            {
                var batches = keys.Select(k => Enumerable.Range(sent[k].Count, tc.Draw(Generators.Integers().Min(1).Max(60), "messages")).Select(i => Msg($"{k}-{i}", k)).ToArray()).ToArray();
                foreach (var (k, batch) in keys.Zip(batches)) sent[k].AddRange(batch.Select(m => m.MessageId));
                var sending = Task.WhenAll(batches.Select(b => SendUntilAsync(sink, b)));
                if (tc.Draw(Generators.Booleans(), "kill"))
                {
                    await Task.Delay(tc.Draw(Generators.Integers().Min(0).Max(40), "killAfterMs"));
                    await KillAsync(app);
                }
                await sending;
            }
            var rows = await TestPostgres.RowsAsync(schema);
            Assert.Equal(sent.Values.Sum(v => v.Count), rows.Count);
            foreach (var (k, ids) in sent) Assert.Equal(ids, rows.Where(r => r.Key == k).Select(r => r.Id));
            Assert.False(sink.Health.Failed);
        }
        finally
        {
            await KillAsync(app);
            await DropAsync(schema);
        }
    }

    /// <summary>A call larger than one statement takes (5,000 rows, or 64 MiB of payload) is stored by several in its one transaction: still in its order,
    /// each message once also when it is sent again with more, and the receipts are its newest.</summary>
    [Fact]
    public async Task A_call_larger_than_one_statement_keeps_its_order()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var many = Enumerable.Range(0, 12_000).Select(i => Msg($"m{i:D5}", i % 3 == 0 ? "a" : "b")).ToArray();
        await SendAsync(sink, many);
        await SendAsync(sink, [.. many, .. Enumerable.Range(12_000, 100).Select(i => Msg($"m{i:D5}", i % 3 == 0 ? "a" : "b"))]);
        var rows = await RowsAsync();
        Assert.Equal(Enumerable.Range(0, 12_100).Select(i => $"m{i:D5}"), rows.Select(r => r.Id));
        Assert.EndsWith("|m12099", sink.ReceiptOf("a"), StringComparison.Ordinal); // 12099 % 3 == 0
        Assert.EndsWith("|m12098", sink.ReceiptOf("b"), StringComparison.Ordinal);

        var big = Enumerable.Range(0, 3).Select(i => new SinkMessage
        {
            Database = "big", Destination = "cdc.s.big", Key = "big", MessageId = $"big{i}", Payload = Enumerable.Repeat((byte)('A' + i), 25 * 1024 * 1024).ToArray(),
        }).ToArray(); // 75 MiB: two statements
        await SendAsync(sink, big);
        var stored = (await RowsAsync()).Where(r => r.Key == "big").ToList();
        Assert.Equal(["big0", "big1", "big2"], stored.Select(r => r.Id));
        Assert.All(stored, r => Assert.True(r.Payload.AsSpan().SequenceEqual(big[int.Parse(r.Id[3..], System.Globalization.CultureInfo.InvariantCulture)].Payload.Span)));
        Assert.EndsWith("|big2", sink.ReceiptOf("big"), StringComparison.Ordinal);
    }

    /// <summary>Another message under the number of a receipt: the identity handed it out again (reset, or restored without its receipts). Lost.</summary>
    [Fact]
    public async Task Another_message_under_the_receipts_number_is_lost()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"), Msg("b"));
        var receipt = sink.ReceiptOf("db")!;
        await ExecAsync($"UPDATE {_schema}.events SET message_id = 'somebody else' WHERE message_id = 'b'");
        var next = await StartedAsync();
        Assert.Equal(ReceiptState.Lost, (await next.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None))["db"]);
    }

    /// <summary>A restore that took a stream's first messages took its receipt as well: Lost, the audit says so, and its next call is refused.</summary>
    [Fact]
    public async Task A_stream_whose_first_messages_a_restore_took_is_lost()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"));
        var backup = await BackupAsync(_schema);
        await SendAsync(sink, Msg("n1", "new"));
        var receipt = sink.ReceiptOf("new")!;
        await RestoreAsync(_schema, backup);
        var next = await StartedAsync();
        Assert.Equal(ReceiptState.Lost, (await next.VerifyAsync(new Dictionary<string, string> { ["new"] = receipt }, CancellationToken.None))["new"]);
        Assert.Contains("no receipt of it any more", (await sink.AuditAsync(["new", "db"], CancellationToken.None))["new"], StringComparison.Ordinal);
        await Assert.ThrowsAsync<IOException>(async () => await sink.SendAsync([Msg("n2", "new")], CancellationToken.None)); // it failed for good
        var third = await StartedAsync(); // a sink that had acknowledged nothing of it would not know: the receipt shown at its start tells it
        Assert.Equal(ReceiptState.Lost, (await third.VerifyAsync(new Dictionary<string, string> { ["new"] = receipt }, CancellationToken.None))["new"]);
    }

    /// <summary>A partitioned events table cannot have a unique index on message_id alone (Postgres wants the partition key in it): refused at the start.</summary>
    [Fact]
    public async Task A_partitioned_events_table_is_refused()
    {
        if (Skip()) return;
        await ExecAsync($"""
            CREATE SCHEMA {_schema};
            CREATE TABLE {_schema}.events (seq bigint GENERATED ALWAYS AS IDENTITY, message_id text NOT NULL, stream text, database text, position bytea, destination text NOT NULL,
                key text NOT NULL, content_type text, headers jsonb, payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (seq, stored_at), UNIQUE (message_id, stored_at))
                PARTITION BY RANGE (stored_at);
            CREATE TABLE {_schema}.events_all PARTITION OF {_schema}.events DEFAULT;
            """);
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None));
        Assert.Contains("unique index on (message_id) alone", e.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A restore of a backup older than the safe position, while the miner runs. Nothing is due for release, so no audit runs; the stream's next call is
    /// refused (its receipt is behind) and the sink fails; the next run is told Lost, and the newest change the destination still holds of the stream
    /// (row 3) says how far it went back: the run goes back to that change's transaction, and rows 4 and 5 are published again. (Lost does not say how far:
    /// before the destination was asked, the run went back to its safe position, past rows 4 and 5 already, and they were neither published again nor
    /// recorded as a gap: measured with this test.)
    /// </summary>
    [Fact]
    public async Task A_backup_older_than_the_safe_position_is_noticed_and_what_it_lost_is_published_again()
    {
        if (Skip()) return;
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NOT NULL);", "t");
        var gaps = new GapRecorder();
        try
        {
            var store = new LogMiner.Pipeline.MemoryCheckpointStore();
            async Task<(LogMiner.SqlServer.CaptureEngine Engine, PostgresSink Sink)> RunAsync()
            {
                var sink = Sink();
                var engine = new LogMiner.SqlServer.CaptureEngine(new LogMiner.SqlServer.CaptureOptions
                {
                    ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == db, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(50), ReleaseInterval = TimeSpan.FromSeconds(2),
                    Settings = new LogMiner.Capture.CaptureSettings { StartPosition = LogMiner.Capture.StartPosition.Latest }, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1),
                    Gaps = gaps,
                }, new LogMiner.SqlServer.DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
                await engine.StartAsync(CancellationToken.None);
                for (var i = 0; i < 400 && engine.Captures.Any(c => !c.Live || c.HoldingForBaseline); i++) await Task.Delay(20);
                return (engine, sink);
            }
            async Task<List<int>> IdsAsync() => (await RowsAsync()).Select(r => System.Text.Json.JsonDocument.Parse(r.Payload).RootElement.GetProperty("after").GetProperty("id").GetInt32()).ToList();
            async Task InsertAsync(int id)
            {
                await TestServer.ExecAsync($"INSERT dbo.t VALUES ({id}, {id});", db);
                for (var i = 0; i < 400 && !(await IdsAsync()).Contains(id); i++) await Task.Delay(20);
            }
            var (engine, sink) = await RunAsync();
            for (var id = 1; id <= 3; id++) { await InsertAsync(id); await Task.Delay(2500); }
            var backup = await BackupAsync(_schema);
            await InsertAsync(4);
            await InsertAsync(5);
            await Task.Delay(7000); // several looks: the safe position passes rows 4 and 5, and the log behind them is released
            var safe = (await store.LoadAsync(db, CancellationToken.None))!.Safe!;
            Assert.True(safe.CommitLsn >= engine.Captures.Single().AcknowledgedCommit, "the safe position is not behind row 5 yet");
            await RestoreAsync(_schema, backup, identityAhead: 30);
            await TestServer.ExecAsync("INSERT dbo.t VALUES (6, 6);", db); // its call is refused: the stream's receipt is behind
            for (var i = 0; i < 200 && !sink.Health.Failed; i++) await Task.Delay(50);
            Assert.Contains("went back", sink.Health.LastError, StringComparison.Ordinal);
            Assert.Equal([1, 2, 3], await IdsAsync()); // nothing on top
            await engine.DisposeAsync();
            await sink.DisposeAsync();
            (engine, sink) = await RunAsync();
            for (var i = 0; i < 400 && !(await IdsAsync()).Contains(6); i++) await Task.Delay(20);
            await Task.Delay(1000);
            Assert.Equal([1, 2, 3, 4, 5, 6], await IdsAsync()); // 4 and 5 are published again (their log was released, and is still there)
            Assert.Empty(gaps.Recorded);
            await engine.DisposeAsync();
            await sink.DisposeAsync();
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }

    private sealed class GapRecorder : LogMiner.Capture.IGapLog
    {
        public System.Collections.Concurrent.ConcurrentQueue<LogMiner.Capture.CaptureGap> Recorded { get; } = new();
        public Task RecordAsync(LogMiner.Capture.CaptureGap gap, bool resync, CancellationToken ct) { Recorded.Enqueue(gap); return Task.CompletedTask; }
    }

    /// <summary>Tables made by somebody else are used as they are, or refused with what is wrong; never changed.</summary>
    [Fact]
    public async Task Tables_it_cannot_rely_on_are_refused_and_never_changed()
    {
        if (Skip()) return;
        await ExecAsync($"CREATE SCHEMA {_schema}");
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink(("ManageSchema", "false")).StartAsync(CancellationToken.None));
        Assert.Contains("is not there", e.Message, StringComparison.Ordinal);
        await (await StartedAsync()).DisposeAsync(); // made by the sink
        await ExecAsync($"ALTER TABLE {_schema}.events DROP CONSTRAINT events_message_id_key");
        e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None));
        Assert.Contains("unique index on (message_id)", e.Message, StringComparison.Ordinal);
        await ExecAsync($"ALTER TABLE {_schema}.events ADD UNIQUE (message_id); ALTER TABLE {_schema}.events ALTER COLUMN seq SET CACHE 20");
        e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None));
        Assert.Contains("cache of 20", e.Message, StringComparison.Ordinal);
        Assert.Equal(20L, await ScalarAsync<long>($"SELECT seqcache FROM pg_sequence WHERE seqrelid = '{_schema}.events_seq_seq'::regclass"));
        await ExecAsync($"ALTER TABLE {_schema}.events ALTER COLUMN seq SET CACHE 1; ALTER TABLE {_schema}.receipts DROP COLUMN stored_at");
        e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None));
        Assert.Contains("receipts has no column stored_at", e.Message, StringComparison.Ordinal);
    }
    /// <summary>
    /// A destination made before there was <c>streams</c> (its four tables, rows and receipts): the next start with ManageSchema creates <c>streams</c>
    /// with its index, and nothing else changes (the destination's identity and owner, the rows, the receipts). A stream that has stored nothing since
    /// cannot be compared (left out: it cannot tell); once it stores a change, it can. With ManageSchema false the start is refused until somebody
    /// creates it. Written when the reconciliation's <c>streams</c> came into the sink its review had rewritten (tables are created when missing,
    /// never changed).
    /// </summary>
    [Fact]
    public async Task A_destination_made_before_streams_gets_it_at_the_next_start()
    {
        if (Skip()) return;
        var first = await StartedAsync();
        await SendAsync(first, Msg("a1"), Msg("a2"));
        var id = first.DestinationId;
        await first.DisposeAsync();
        await ExecAsync($"DROP TABLE {_schema}.streams"); // as a version before it left the schema
        var receipts = await ScalarAsync<string>($"SELECT string_agg(database || ':' || seq || ':' || message_id, ',') FROM {_schema}.receipts");
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink(("ManageSchema", "false")).StartAsync(CancellationToken.None));
        Assert.Contains("streams is not there", refused.Message, StringComparison.Ordinal);
        var sink = await StartedAsync();
        Assert.Equal(id, sink.DestinationId);
        Assert.Equal(["a1", "a2"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal(receipts, await ScalarAsync<string>($"SELECT string_agg(database || ':' || seq || ':' || message_id, ',') FROM {_schema}.receipts"));
        Assert.Equal(1L, await ScalarAsync<long>($"SELECT count(*) FROM pg_indexes WHERE schemaname = '{_schema}' AND indexname = 'streams_database_seq'"));
        Assert.False((await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db") }, CancellationToken.None)).ContainsKey("db"));
        await SendAsync(sink, Msg("a3"));
        Assert.Equal("a3", (await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = Ask("db") }, CancellationToken.None))["db"].Newest?.MessageId);
        // and with all five tables there the next start runs no DDL (the review's fix: no lock, no right to create)
        await (await StartedAsync(("ManageSchema", "false"))).DisposeAsync();
    }
}
