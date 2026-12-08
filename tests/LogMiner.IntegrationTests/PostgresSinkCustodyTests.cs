using System.Buffers;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using LogMiner.Postgres;
using LogMiner.Sinks;
using Npgsql;
using Xunit;
using Xunit.Abstractions;
using static LogMiner.IntegrationTests.TestPostgres;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The Postgres sink where a synchronous standby that does not answer, a COMMIT still running, a second miner, an audit beside the calls, two keys of one
/// stream, tables made or changed by somebody else, a role with only the rights it needs, or a long key could make it acknowledge what is not durable,
/// hide a loss, or stop. Some tests change synchronous_standby_names of the whole server for a moment. Passes trivially (and says so) when
/// LOGMINER_PG_CS is unset.
/// </summary>
public sealed class PostgresSinkCustodyTests(ITestOutputHelper output) : IAsyncLifetime
{
    private readonly string _schema = NewSchema();
    private readonly string _app = "lm-c-" + Guid.NewGuid().ToString("N")[..10];
    private readonly List<PostgresSink> _sinks = [];
    private readonly List<string> _roles = [];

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

    /// <summary>The lab's connection string under this test's application name, changed.</summary>
    private string Cs(Action<NpgsqlConnectionStringBuilder> change)
    {
        var b = new NpgsqlConnectionStringBuilder(ConnectionString) { ApplicationName = _app };
        change(b);
        return b.ConnectionString;
    }

    private bool Skip()
    {
        if (ConnectionString is not null) return false;
        output.WriteLine(Unset);
        return true;
    }

    private async Task<bool> SkipStandbyAsync()
    {
        if (Skip()) return true;
        if (await CanSetStandbyAsync()) return false;
        output.WriteLine("the server has synchronous standbys, or the tests' role is no superuser: not tested (it would change the server's setting)");
        return true;
    }

    public async Task InitializeAsync()
    {
        // a run that died in the middle of a test of this class would leave every commit of the server waiting for a standby
        if (ConnectionString is not null && await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") == NoStandby) await StandbyAwayAsync(false);
    }

    public async Task DisposeAsync()
    {
        if (ConnectionString is not null && await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") == NoStandby) await StandbyAwayAsync(false);
        foreach (var s in _sinks) await s.DisposeAsync();
        if (ConnectionString is null) return;
        await KillAsync(_app);
        await DropAsync(_schema, _schema + "_bak");
        foreach (var role in _roles)
        {
            try { await ExecAsync($"DROP OWNED BY {role}; DROP ROLE {role};"); }
            catch (NpgsqlException ex) { output.WriteLine($"cleanup of {role}: {ex.Message}"); }
        }
    }

    private Task<List<(long Seq, string Id, string Key, string? Database, byte[] Payload)>> RowsAsync() => TestPostgres.RowsAsync(_schema);

    private static string Outcome(Task call) => call.Status switch
    {
        TaskStatus.RanToCompletion => "acknowledged",
        TaskStatus.Faulted => "faulted: " + call.Exception!.GetBaseException().Message,
        _ => call.Status.ToString(),
    };

    // ------------------------------------------------------------------------------------------------ a synchronous standby that does not answer

    /// <summary>
    /// Npgsql's command timeout sends Postgres a cancel, and Postgres ends a cancelled wait for a synchronous standby by committing without it (with a
    /// warning): COMMIT has no timeout, so the call waits as long as the standby does not answer, unacknowledged, and SQL Server keeps its log. When
    /// synchronous replication is switched off, Postgres lets the commit go, and then it is acknowledged.
    /// </summary>
    [Fact]
    public async Task A_commit_waiting_for_a_synchronous_standby_is_not_acknowledged_by_the_command_timeout()
    {
        if (await SkipStandbyAsync()) return;
        var sink = await StartedAsync(("ConnectionString", Cs(b => b.CommandTimeout = 2)));
        await SendAsync(sink, Msg("before"));
        Task call;
        try
        {
            output.WriteLine(await StandbyAwayAsync(true));
            call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            await Task.Delay(5000); // well past the command timeout
            Assert.False(call.IsCompleted, $"{Outcome(call)}, although no standby confirmed the commit");
            Assert.EndsWith("|before", sink.ReceiptOf("db"), StringComparison.Ordinal);
            Assert.Equal(2, sink.Health.PendingMessages);
        }
        finally { await StandbyAwayAsync(false); }
        await call.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.EndsWith("|b", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>
    /// Somebody cancels the wait (pg_cancel_backend, or a client's cancel request): Postgres commits without the standby and says so in a warning.
    /// The call faults; sent again while the standby is still away, it waits too: its transaction writes the receipt, so its COMMIT waits for the standby
    /// behind the one before, although all its messages were stored already.
    /// </summary>
    [Fact]
    public async Task A_commit_whose_wait_for_the_standby_was_cancelled_is_not_acknowledged()
    {
        if (await SkipStandbyAsync()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        Task again;
        try
        {
            output.WriteLine(await StandbyAwayAsync(true));
            var call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            Assert.Equal(1L, await ScalarAsync<long>("SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity WHERE application_name = $1 AND wait_event = 'SyncRep'", _app));
            var e = await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(30)));
            output.WriteLine($"the call: {e.Message}");
            Assert.Contains("not known to be durable", e.Message, StringComparison.Ordinal);
            Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id)); // committed on the primary, as the warning says
            Assert.EndsWith("|before", sink.ReceiptOf("db"), StringComparison.Ordinal);
            again = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), $"the call sent again did not wait for the standby ({Outcome(again)})");
            await Task.Delay(1000);
            Assert.False(again.IsCompleted, Outcome(again));
        }
        finally { await StandbyAwayAsync(false); }
        await again.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.EndsWith("|b", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>A statement_timeout of the role (or the database) does not end the wait for the standby (measured: Postgres turns it off before it
    /// commits), so it acknowledges nothing early either: the call waits past it, unacknowledged.</summary>
    [Fact]
    public async Task A_statement_timeout_does_not_end_the_wait_for_the_standby()
    {
        if (await SkipStandbyAsync()) return;
        var timed = Cs(b => b.Options = "-c statement_timeout=1s");
        // the control: a session of that connection string has the timeout (a statement longer than it is cancelled)
        await using (var session = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(timed) { ApplicationName = "logminer-tests", Pooling = false }.ConnectionString))
        {
            await session.OpenAsync();
            await using var sleep = new NpgsqlCommand("SELECT pg_sleep(3)", session);
            Assert.Equal("57014", (await Assert.ThrowsAsync<PostgresException>(() => sleep.ExecuteNonQueryAsync())).SqlState);
        }
        var sink = await StartedAsync(("ConnectionString", timed));
        await SendAsync(sink, Msg("before"));
        Task call;
        try
        {
            output.WriteLine(await StandbyAwayAsync(true));
            call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            await Task.Delay(4000); // four times the statement timeout
            Assert.False(call.IsCompleted, Outcome(call));
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit stopped waiting for the standby");
        }
        finally { await StandbyAwayAsync(false); }
        await call.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.EndsWith("|b", sink.ReceiptOf("db"), StringComparison.Ordinal);
    }

    /// <summary>
    /// The session ends while its COMMIT waits for the standby (the operator, a timeout of a proxy, a restart of the miner): the call faults although its
    /// rows are on the primary. Sent again while the standby is still away, it is made only of messages stored already: it is not acknowledged until
    /// the standby has them (a transaction that writes nothing would not wait for it).
    /// </summary>
    [Fact]
    public async Task Messages_sent_again_are_not_acknowledged_until_a_synchronous_standby_has_their_commit()
    {
        if (await SkipStandbyAsync()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        Task again;
        try
        {
            output.WriteLine(await StandbyAwayAsync(true));
            var call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            Assert.Equal(1L, await KillAsync(_app, "AND wait_event = 'SyncRep'"));
            await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id)); // on the primary's disk, on no standby
            again = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), $"the call sent again did not wait for the standby ({Outcome(again)})");
            await Task.Delay(1000);
            Assert.False(again.IsCompleted, Outcome(again));
            Assert.EndsWith("|before", sink.ReceiptOf("db"), StringComparison.Ordinal);
        }
        finally { await StandbyAwayAsync(false); }
        await again.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.EndsWith("|b", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
    }

    /// <summary>Disposing the sink does not cancel a COMMIT that waits for the standby (Postgres would commit without it): the disposal ends in bounded
    /// time, and the call is not acknowledged by it.</summary>
    [Fact]
    public async Task A_disposal_does_not_acknowledge_a_commit_that_waits_for_the_standby()
    {
        if (await SkipStandbyAsync()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        Task call;
        try
        {
            output.WriteLine(await StandbyAwayAsync(true));
            call = await sink.SendAsync([Msg("a")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            var sw = Stopwatch.StartNew();
            await sink.DisposeAsync();
            output.WriteLine($"disposed in {sw.Elapsed.TotalSeconds:F1} s; the call: {Outcome(call)}");
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(12), $"{sw.Elapsed}");
            Assert.False(call.IsCompletedSuccessfully, "acknowledged by the disposal, without the standby");
        }
        finally { await StandbyAwayAsync(false); }
        try { await call.WaitAsync(TimeSpan.FromSeconds(30)); }
        catch (Exception ex) { output.WriteLine($"once the commit was let go: {ex.Message}"); }
    }

    /// <summary>
    /// The moment after synchronous_standby_names goes from empty to a name (docs/postgres.md, "The moment after the standby is named"): a COMMIT reads a
    /// flag that the checkpointer sets once it has read the configuration again, which it does not while it runs a CHECKPOINT. A new session shows the
    /// name, and yet the sink's call is acknowledged, confirmed by no standby (the name is no standby's). A measurement of Postgres, the moment held open
    /// by the CHECKPOINT; once the checkpointer has taken the name up, a call waits.
    /// </summary>
    [Fact]
    public async Task Until_Postgres_takes_up_a_standby_named_a_moment_ago_a_commit_does_not_wait_for_it()
    {
        if (await SkipStandbyAsync()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        // about 100 MB of pages written since the last checkpoint: a CHECKPOINT that takes a while (measured: 0.2 to 1.2 s on the lab). A checkpoint
        // first, so that no timed one, started in between, writes them before (one asked for while another runs waits for the next to start)
        await ExecAsync("CHECKPOINT");
        await ExecAsync($"CREATE TABLE {_schema}.ballast (id int, pad text); INSERT INTO {_schema}.ballast SELECT g, repeat('x', 200) FROM generate_series(1, 400000) g");
        await using var session = await OpenAsync();
        await using var command = new NpgsqlCommand("CHECKPOINT", session) { CommandTimeout = 0 };
        Task call, again;
        try
        {
            var sw = Stopwatch.StartNew();
            var checkpoint = command.ExecuteNonQueryAsync();
            var started = false; // the checkpointer is at it once the session that asked for it waits for its end
            for (var i = 0; i < 400 && !started && !checkpoint.IsCompleted; i++)
                started = await ScalarAsync<long>("SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'CheckpointDone'", session.ProcessID) > 0;
            Assert.True(started, "the CHECKPOINT did not start, or ended at once");
            await ExecAsync($"ALTER SYSTEM SET synchronous_standby_names = '{NoStandby}'");
            await ExecAsync("SELECT pg_reload_conf()");
            for (var i = 0; i < 200 && await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')") != NoStandby; i++) await Task.Delay(10);
            Assert.Equal(NoStandby, await ScalarAsync<string>("SELECT current_setting('synchronous_standby_names')")); // what a new session shows
            call = await sink.SendAsync([Msg("a")], CancellationToken.None);
            try { await call.WaitAsync(TimeSpan.FromSeconds(10)); }
            catch (TimeoutException) { } // it waits: asserted below
            var held = !checkpoint.IsCompleted; // the premise: the checkpointer was still at the CHECKPOINT, so it had not read the configuration again
            await checkpoint;
            output.WriteLine($"the call: {Outcome(call)}, the CHECKPOINT still running then: {held}; it took {sw.Elapsed.TotalSeconds:F2} s");
            Assert.True(held, "the CHECKPOINT ended before the call did: the moment was not held open");
            Assert.True(call.IsCompletedSuccessfully, $"the call: {Outcome(call)}, although the checkpointer had not taken the name up");
            Assert.EndsWith("|a", sink.ReceiptOf("db"), StringComparison.Ordinal); // acknowledged, and on no standby
            output.WriteLine(await StandbyAwayAsync(true)); // the checkpointer has taken the name up
            again = await sink.SendAsync([Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), $"the call after the CHECKPOINT did not wait for the standby ({Outcome(again)})");
        }
        finally { await StandbyAwayAsync(false); }
        await again.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.EndsWith("|b", sink.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.Equal(["before", "a", "b"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>
    /// With a real synchronous standby (a streaming replica of the lab Postgres): what the sink acknowledged is on the standby, so a failover to it would
    /// keep it. The standby stops: a call waits; its wait cancelled, it faults, its rows on the primary only; sent again, it waits until the standby is
    /// back, and then the standby has its rows and the receipt. With both hosts named, the standby first, the sink writes to and audits the primary.
    /// </summary>
    [Fact]
    public async Task What_is_acknowledged_is_on_a_real_synchronous_standby()
    {
        if (Skip()) return;
        if (Standby is not { } standby)
        {
            output.WriteLine("LOGMINER_PG_STANDBY_CS, _NAME, _STOP and _START are not set: not tested");
            return;
        }
        if (await SkipStandbyAsync()) return;
        Assert.True(await ReplicatingAsync(standby.Name, sync: false), $"{standby.Name} does not stream from the primary");
        try
        {
            // a name no standby has first, until a commit waits, then the standby's: a commit reads whether to wait from a flag that the checkpointer sets
            // when the setting goes from empty to a name (StandbyAwayAsync), so the commits right after a switch straight from empty could skip the wait,
            // unseen; from one name to another the flag stays set (measured: with the checkpointer stopped across the switch, a commit still waited for
            // the standby)
            output.WriteLine(await StandbyAwayAsync(true));
            await ExecAsync($"ALTER SYSTEM SET synchronous_standby_names = '{standby.Name}'");
            await ExecAsync("SELECT pg_reload_conf()");
            Assert.True(await ReplicatingAsync(standby.Name, sync: true), $"{standby.Name} is not a synchronous standby");
            var sink = await StartedAsync();
            await SendAsync(sink, Msg("before"));
            Assert.Equal(["before"], await OnStandbyAsync(standby.ConnectionString, 1));
            await RunAsync(standby.Stop);
            var call = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), "the commit did not wait for the standby");
            Assert.Equal(1L, await ScalarAsync<long>("SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity WHERE application_name = $1 AND wait_event = 'SyncRep'", _app));
            await Assert.ThrowsAnyAsync<Exception>(() => call.WaitAsync(TimeSpan.FromSeconds(30)));
            var again = await sink.SendAsync([Msg("a"), Msg("b")], CancellationToken.None);
            Assert.True(await WaitingAsync(_app, "SyncRep"), $"the call sent again did not wait for the standby ({Outcome(again)})");
            await Task.Delay(1000);
            Assert.False(again.IsCompleted, Outcome(again));
            var sw = Stopwatch.StartNew();
            await RunAsync(standby.Start);
            await again.WaitAsync(TimeSpan.FromSeconds(60));
            output.WriteLine($"acknowledged {sw.Elapsed.TotalSeconds:F1} s after the standby was started again");
            Assert.Equal(["before", "a", "b"], await OnStandbyAsync(standby.ConnectionString, 3));
            var receipt = sink.ReceiptOf("db")!;
            Assert.EndsWith("|b", receipt, StringComparison.Ordinal);
            Assert.Equal($"{receipt.Split('|')[2]}|b", await OnStandbyAsync(standby.ConnectionString, $"SELECT seq || '|' || message_id FROM {_schema}.receipts WHERE database = 'db'"));
            var primary = new NpgsqlConnectionStringBuilder(ConnectionString);
            var replica = new NpgsqlConnectionStringBuilder(standby.ConnectionString);
            var both = await StartedAsync(("ConnectionString", Cs(b => b.Host = $"{replica.Host}:{replica.Port},{primary.Host}:{primary.Port}")));
            await SendAsync(both, Msg("c"));
            Assert.EndsWith("|c", both.ReceiptOf("db"), StringComparison.Ordinal);
            Assert.Empty(await both.AuditAsync(["db"], CancellationToken.None));
            Assert.Equal(["before", "a", "b", "c"], (await RowsAsync()).Select(r => r.Id));
        }
        finally
        {
            await StandbyAwayAsync(false);
            await RunAsync(standby.Start); // started again, whatever happened
        }
    }

    /// <summary>Until the standby streams from the primary (and, with <paramref name="sync"/>, counts as its synchronous standby).</summary>
    private static async Task<bool> ReplicatingAsync(string name, bool sync)
    {
        for (var i = 0; i < 300; i++)
        {
            if (await ScalarAsync<long>($"SELECT count(*) FROM pg_stat_replication WHERE application_name = $1 AND state = 'streaming'{(sync ? " AND sync_state = 'sync'" : "")}", name) > 0) return true;
            await Task.Delay(100);
        }
        return false;
    }

    /// <summary>The rows of this test's schema as the standby has them, once it has replayed <paramref name="count"/> (it replays after it flushed, which is
    /// what the primary waits for).</summary>
    private async Task<List<string>> OnStandbyAsync(string standby, int count)
    {
        var ids = new List<string>();
        for (var i = 0; i < 100 && ids.Count < count; i++)
        {
            if (i > 0) await Task.Delay(100);
            ids.Clear();
            try
            {
                await using var conn = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(standby) { Pooling = false, ApplicationName = "logminer-tests" }.ConnectionString);
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"SELECT message_id FROM {_schema}.events ORDER BY seq", conn);
                await using var r = await cmd.ExecuteReaderAsync();
                while (await r.ReadAsync()) ids.Add(r.GetString(0));
            }
            catch (PostgresException ex) when (ex.SqlState == "42P01") { } // not replayed yet
        }
        return ids;
    }

    private static async Task<string?> OnStandbyAsync(string standby, string sql)
    {
        await using var conn = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(standby) { Pooling = false, ApplicationName = "logminer-tests" }.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (string?)await cmd.ExecuteScalarAsync();
    }

    // ------------------------------------------------------------------------------------------------ a COMMIT still running

    /// <summary>
    /// An earlier attempt's COMMIT still runs (it waits for a standby, or a slow disk) when the same messages come again (the attempt faulted: its
    /// connection broke; here the next run's sink sends them). The insert waits for that COMMIT and stores nothing: the receipt acknowledged is the one
    /// after that commit, not the one from before, also for a stream that had none before; so a destination that later goes back behind that commit is
    /// noticed.
    /// </summary>
    [Fact]
    public async Task Messages_sent_again_behind_a_commit_still_running_get_the_receipt_after_it()
    {
        if (Skip()) return;
        var first = await StartedAsync();
        var next = await StartedAsync(); // started before the first one's COMMIT hangs
        await SendAsync(first, Msg("before"));
        var key = Random.Shared.NextInt64(1, long.MaxValue);
        SinkMessage[] batch = [Msg("a"), Msg("b"), Msg("n1", "new"), Msg("n2", "new")];
        await using (var holder = await ParkAsync(_schema, key, "NEW.message_id IN ('b', 'n2')", atCommit: true))
        {
            var call = await first.SendAsync(batch, CancellationToken.None);
            Assert.True(await ParkedAsync(_app));
            var again = await next.SendAsync(batch, CancellationToken.None);
            await Task.Delay(500);
            Assert.False(again.IsCompleted, Outcome(again)); // its insert waits for the first COMMIT
            await using (var unlock = new NpgsqlCommand($"SELECT pg_advisory_unlock({key})", holder)) await unlock.ExecuteNonQueryAsync();
            await call.WaitAsync(TimeSpan.FromSeconds(30));
            await again.WaitAsync(TimeSpan.FromSeconds(30));
        }
        Assert.Equal(["before", "a", "b", "n1", "n2"], (await RowsAsync()).Select(r => r.Id));
        Assert.EndsWith("|b", next.ReceiptOf("db"), StringComparison.Ordinal);
        Assert.EndsWith("|n2", next.ReceiptOf("new"), StringComparison.Ordinal);
        // the destination goes back to before that commit (a standby without it took over): the sink that acknowledged the messages again notices
        await ExecAsync($"DELETE FROM {_schema}.events WHERE message_id IN ('a', 'b', 'n1', 'n2'); DELETE FROM {_schema}.receipts WHERE database = 'new'; " +
                        $"UPDATE {_schema}.receipts SET (seq, message_id) = (e.seq, e.message_id) FROM {_schema}.events e WHERE e.message_id = 'before' AND receipts.database = 'db'");
        var problems = await next.AuditAsync(["db", "new"], CancellationToken.None);
        Assert.Contains("went back", problems.GetValueOrDefault("db"), StringComparison.Ordinal);
        Assert.Contains("went back", problems.GetValueOrDefault("new"), StringComparison.Ordinal);
    }

    // ------------------------------------------------------------------------------------------------ the audit beside the calls

    /// <summary>The audit runs beside the calls of the streams it asks about (the release loop does): a call that commits while the audit reads is never
    /// taken for a destination that went back.</summary>
    [Fact]
    public async Task An_audit_beside_calls_of_its_streams_never_takes_them_for_a_go_back()
    {
        if (Skip()) return;
        var sink = await StartedAsync(("MaxConnections", "8"));
        var streams = Enumerable.Range(0, 4).Select(i => "db" + i).ToArray();
        foreach (var s in streams) await SendAsync(sink, Msg($"{s}-0", s));
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        int calls = 0, audits = 0;
        string? problem = null;
        var senders = streams.Select(s => Task.Run(async () =>
        {
            for (var i = 1; !stop.IsCancellationRequested && problem is null; i++)
            {
                try { await SendAsync(sink, Msg($"{s}-{i}", s)); }
                catch (Exception) when (sink.Health.Failed) { return; }
                Interlocked.Increment(ref calls);
            }
        })).ToArray();
        while (!stop.IsCancellationRequested && problem is null)
        {
            var found = await sink.AuditAsync(streams, CancellationToken.None);
            audits++;
            if (found.Count > 0) problem = found.First().Value;
        }
        await Task.WhenAll(senders);
        output.WriteLine($"{audits} audits beside {calls} calls; {problem ?? "no problem"}");
        Assert.Null(problem);
        Assert.False(sink.Health.Failed, sink.Health.LastError);
    }

    /// <summary>A pooled connection that the server closed while it was idle (an idle_session_timeout, a proxy, an operator) fails at its first use: the
    /// audit asks again on a new one instead of reporting every database (the engine's alarm says consumers may have lost events).</summary>
    [Fact]
    public async Task An_audit_on_a_connection_closed_while_idle_asks_again()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await Task.WhenAll(Enumerable.Range(0, 4).Select(k => SendAsync(sink, Msg($"m{k}", "db" + k))));
        var closed = await KillAsync(_app);
        output.WriteLine($"idle sessions closed: {closed}");
        Assert.True(closed >= 1);
        for (var i = 0; i < 6; i++) Assert.Empty(await sink.AuditAsync(["db0", "db1", "db2", "db3"], CancellationToken.None));
        Assert.False(sink.Health.Failed);
    }

    // ------------------------------------------------------------------------------------------------ two keys of one stream

    /// <summary>
    /// Two calls of one stream with different keys (the contract allows them at once): the one that took the lower numbers is held at the last row of its
    /// insert (all its numbers taken, its receipt not yet written). The other must not commit before it: its receipt would then stand for numbers that
    /// are not committed, and a restore (or a standby's state) of that moment would lose them unnoticed. The sink runs a stream's calls one at a time.
    /// </summary>
    [Fact]
    public async Task Calls_of_one_stream_commit_in_the_order_of_their_numbers()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before", "db/t0", database: "db"));
        var key = Random.Shared.NextInt64(1, long.MaxValue);
        await ExecAsync($"""
            CREATE FUNCTION {_schema}.hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared({key}); RETURN NEW; END $$;
            CREATE TRIGGER hold BEFORE INSERT ON {_schema}.events FOR EACH ROW WHEN (NEW.message_id = 'k1-49') EXECUTE FUNCTION {_schema}.hold();
            """);
        string backup;
        bool secondCommittedFirst;
        Task first, second;
        await using (var holder = await OpenAsync())
        {
            await using (var lockIt = new NpgsqlCommand($"SELECT pg_advisory_lock({key})", holder)) await lockIt.ExecuteNonQueryAsync();
            first = await sink.SendAsync([.. Enumerable.Range(0, 50).Select(i => Msg($"k1-{i}", "db/t1", database: "db"))], CancellationToken.None);
            Assert.True(await ParkedAsync(_app));
            second = await sink.SendAsync([Msg("k2-0", "db/t2", database: "db")], CancellationToken.None);
            await Task.Delay(1000);
            secondCommittedFirst = second.IsCompleted;
            backup = await BackupAsync(_schema); // what a backup, or a standby, has at this moment
            await using (var unlock = new NpgsqlCommand($"SELECT pg_advisory_unlock({key})", holder)) await unlock.ExecuteNonQueryAsync();
            await first.WaitAsync(TimeSpan.FromSeconds(30));
            await second.WaitAsync(TimeSpan.FromSeconds(30));
        }
        var rows = await RowsAsync();
        Assert.Equal(new[] { "before" }.Concat(Enumerable.Range(0, 50).Select(i => $"k1-{i}")).Append("k2-0"), rows.Select(r => r.Id));
        Assert.EndsWith("|k2-0", sink.ReceiptOf("db"), StringComparison.Ordinal);
        await RestoreAsync(_schema, backup, identityAhead: 30);
        var problems = await sink.AuditAsync(["db"], CancellationToken.None);
        output.WriteLine($"the second call committed before the first: {secondCommittedFirst}; audit after the restore: {string.Join("; ", problems.Values)}");
        Assert.Contains("went back", problems.GetValueOrDefault("db"), StringComparison.Ordinal);
        Assert.False(secondCommittedFirst, "a call of the stream committed while an earlier one, with lower numbers, had not");
    }

    // ------------------------------------------------------------------------------------------------ one miner per schema

    /// <summary>Receipts go by a stream's name, which two miners (of two SQL Servers) may both have: a schema belongs to the miner that made its
    /// destination's row, and another one is refused at the start; another pod of the same miner is welcome.</summary>
    [Fact]
    public async Task Two_miners_cannot_share_a_schema()
    {
        if (Skip()) return;
        var mine = await StartedAsync(("Owner", "server-a"));
        await SendAsync(mine, Msg("a"));
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink(("Owner", "server-b")).StartAsync(CancellationToken.None));
        output.WriteLine(e.Message);
        Assert.Contains("'server-a'", e.Message, StringComparison.Ordinal);
        Assert.Contains("'server-b'", e.Message, StringComparison.Ordinal);
        var pod = await StartedAsync(("Owner", "server-a"));
        await SendAsync(pod, Msg("b"));
        Assert.Equal(["a", "b"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal("server-a", await ScalarAsync<string>($"SELECT owner FROM {_schema}.destination"));
    }

    // ------------------------------------------------------------------------------------------------ receipts of another sink

    /// <summary>A receipt of another sink (the miner published to NATS before it was switched to Postgres) says that what was acknowledged is in another
    /// destination: OtherDestination (the engine records a gap), not Unknown (it would go on as if nothing were missing).</summary>
    [Fact]
    public async Task A_receipt_of_another_sink_is_another_destination()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var states = await sink.VerifyAsync(new Dictionary<string, string>
        {
            ["db"] = "js|cdc|638700000000000000|42|cdc.s.db.dbo.t.1", ["garbage"] = "garbage", ["half"] = "pg|not-a-guid|1|a",
        }, CancellationToken.None);
        Assert.Equal(ReceiptState.OtherDestination, states["db"]);
        Assert.Equal(ReceiptState.Unknown, states["garbage"]);
        Assert.Equal(ReceiptState.Unknown, states["half"]);
    }

    /// <summary>Every message names its stream: receipts, the audit and the turns go by it, and a call of messages without one that were all there before
    /// would write nothing (its COMMIT would not wait for a synchronous standby). Refused, as a heartbeat without one always was.</summary>
    [Fact]
    public async Task A_message_without_a_stream_is_refused()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var nameless = new SinkMessage { Destination = "cdc.s.x", Key = "x", MessageId = "nameless", Payload = new byte[1] };
        var e = await Assert.ThrowsAsync<ArgumentException>(async () => await sink.SendAsync([Msg("a"), nameless], CancellationToken.None));
        Assert.Contains("names no stream", e.Message, StringComparison.Ordinal);
        Assert.Empty(await RowsAsync());
    }

    // ------------------------------------------------------------------------------------------------ tables made or changed by somebody else

    /// <summary>A row the insert did not return was not necessarily there before: a trigger (or a rule) may keep it out of the table. The call faults,
    /// and nothing of it is stored, instead of being acknowledged with nothing stored.</summary>
    [Fact]
    public async Task A_message_the_insert_did_not_store_is_not_acknowledged()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("before"));
        await ExecAsync($"""
            CREATE FUNCTION {_schema}.keep_out() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
            CREATE TRIGGER keep_out BEFORE INSERT ON {_schema}.events FOR EACH ROW WHEN (NEW.message_id = 'b') EXECUTE FUNCTION {_schema}.keep_out();
            """);
        var e = await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("a"), Msg("b"), Msg("c")));
        output.WriteLine(e.Message);
        Assert.Contains("message b was not stored", e.Message, StringComparison.Ordinal);
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b")));
        Assert.Equal(["before"], (await RowsAsync()).Select(r => r.Id));
        Assert.EndsWith("|before", sink.ReceiptOf("db"), StringComparison.Ordinal);
        await ExecAsync($"DROP TRIGGER keep_out ON {_schema}.events");
        await SendAsync(sink, Msg("a"), Msg("b"), Msg("c"));
        Assert.Equal(["before", "a", "b", "c"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>Postgres empties an UNLOGGED table in a crash, after it acknowledged its rows, while the receipts stay (the loss would look like a
    /// consumer's delete): refused at the start, also when the sink manages the schema, and in a call once the table was made unlogged under it; accepted
    /// with AllowUndurableCommits.</summary>
    [Fact]
    public async Task An_unlogged_table_is_refused()
    {
        if (Skip()) return;
        await (await StartedAsync()).DisposeAsync();
        await ExecAsync($"ALTER TABLE {_schema}.events SET UNLOGGED");
        foreach (var managed in new[] { "true", "false" })
        {
            var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink(("ManageSchema", managed)).StartAsync(CancellationToken.None));
            Assert.Contains("events is UNLOGGED", e.Message, StringComparison.Ordinal);
        }
        await (await StartedAsync(("AllowUndurableCommits", "true"))).DisposeAsync();
        await ExecAsync($"ALTER TABLE {_schema}.events SET LOGGED; ALTER TABLE {_schema}.receipts SET UNLOGGED");
        Assert.Contains("receipts is UNLOGGED", (await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None))).Message, StringComparison.Ordinal);
        await ExecAsync($"ALTER TABLE {_schema}.receipts SET LOGGED");
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("a"));
        await ExecAsync($"ALTER TABLE {_schema}.events SET UNLOGGED");
        await Assert.ThrowsAnyAsync<Exception>(() => SendAsync(sink, Msg("b")));
        Assert.True(sink.Health.Failed);
        Assert.Contains("UNLOGGED", sink.Health.LastError, StringComparison.Ordinal);
        Assert.Equal(["a"], (await RowsAsync()).Select(r => r.Id));
    }

    /// <summary>An identity moved forward the usual way (ALTER ... RESTART WITH, which leaves is_called false) hands out that value next: not refused.
    /// Moved back behind what is stored, it still is.</summary>
    [Fact]
    public async Task An_identity_moved_forward_is_not_refused()
    {
        if (Skip()) return;
        await using (var first = await StartedAsync()) await SendAsync(first, Msg("a"), Msg("b"), Msg("c"));
        await ExecAsync($"ALTER TABLE {_schema}.events ALTER COLUMN seq RESTART WITH 1000");
        var sink = await StartedAsync();
        await SendAsync(sink, Msg("d"));
        Assert.Equal(1000L, (await RowsAsync()).Single(r => r.Id == "d").Seq);
        await ExecAsync($"ALTER TABLE {_schema}.events ALTER COLUMN seq RESTART WITH 2");
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Sink().StartAsync(CancellationToken.None));
        Assert.Contains("would hand out 2, but 1000 is stored", e.Message, StringComparison.Ordinal);
    }

    /// <summary>A start on a schema that has its tables runs no DDL: it does not wait behind a consumer's transaction that deletes from events (CREATE
    /// INDEX IF NOT EXISTS would, for its SHARE lock, and make the consumer's next writers wait behind it).</summary>
    [Fact]
    public async Task A_start_does_not_wait_behind_a_transaction_that_writes_to_events()
    {
        if (Skip()) return;
        await using (var first = await StartedAsync()) await SendAsync(first, Msg("a"));
        await using var consumer = await OpenAsync();
        await using (var begin = new NpgsqlCommand($"BEGIN; DELETE FROM {_schema}.events WHERE message_id = 'a';", consumer)) await begin.ExecuteNonQueryAsync();
        var sw = Stopwatch.StartNew();
        var start = Sink().StartAsync(CancellationToken.None);
        var ended = await LogMiner.Tests.Waits.EndsWithinAsync(start, TimeSpan.FromSeconds(10));
        output.WriteLine($"the start {(ended ? "ended" : "had not ended")} after {sw.Elapsed.TotalSeconds:F1} s");
        await using (var rollback = new NpgsqlCommand("ROLLBACK", consumer)) await rollback.ExecuteNonQueryAsync();
        Assert.True(ended, "the start waited behind the consumer's transaction");
        await start;
    }

    /// <summary>
    /// A role with exactly the rights docs/postgres.md lists: on tables that are there (made by a DBA's script, here by another sink), with the default
    /// ManageSchema and without; and with CREATE on a schema that is there, which the sink fills. It starts, stores, takes messages sent again, upserts
    /// heartbeats, audits and verifies.
    /// </summary>
    [Theory]
    [InlineData("tables there, ManageSchema true")]
    [InlineData("tables there, ManageSchema false")]
    [InlineData("schema there, its tables made by the role")]
    public async Task A_role_with_the_documented_rights_works(string how)
    {
        if (Skip()) return;
        var role = "lm_r_" + Guid.NewGuid().ToString("N")[..10];
        var password = Guid.NewGuid().ToString("N");
        _roles.Add(role);
        await ExecAsync($"CREATE ROLE {role} LOGIN PASSWORD '{password}'");
        if (how.StartsWith("tables there", StringComparison.Ordinal))
        {
            await (await StartedAsync()).DisposeAsync();
            await ExecAsync($"""
                GRANT USAGE ON SCHEMA {_schema} TO {role};
                GRANT SELECT, INSERT ON {_schema}.events, {_schema}.destination TO {role};
                GRANT SELECT, INSERT, UPDATE ON {_schema}.receipts, {_schema}.heartbeats, {_schema}.streams TO {role};
                GRANT SELECT ON SEQUENCE {_schema}.events_seq_seq TO {role};
                """);
        }
        else await ExecAsync($"CREATE SCHEMA {_schema}; GRANT USAGE, CREATE ON SCHEMA {_schema} TO {role};");
        var sink = await StartedAsync(("ConnectionString", Cs(b => { b.Username = role; b.Password = password; })), ("ManageSchema", how.EndsWith("false", StringComparison.Ordinal) ? "false" : "true"));
        await SendAsync(sink, Msg("a"), Msg("b"), Beat("hb1", "db"));
        await SendAsync(sink, Msg("b"), Msg("c"), Beat("hb2", "db"));
        await SendAsync(sink, Msg("c"));
        Assert.Equal(["a", "b", "c"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal("hb2", await ScalarAsync<string>($"SELECT message_id FROM {_schema}.heartbeats WHERE database = 'db'"));
        Assert.Empty(await sink.AuditAsync(["db"], CancellationToken.None));
        Assert.Equal(ReceiptState.Present, (await sink.VerifyAsync(new Dictionary<string, string> { ["db"] = sink.ReceiptOf("db")! }, CancellationToken.None))["db"]);
    }

    // ------------------------------------------------------------------------------------------------ a long key

    /// <summary>The key of PartitionKey RowKey as EventEncoder makes it: database/schema.table/[the key's values as JSON, non-ASCII escaped].</summary>
    private static string RowKey(string value)
    {
        var buffer = new ArrayBufferWriter<byte>(64);
        using (var w = new Utf8JsonWriter(buffer))
        {
            w.WriteStartArray();
            w.WriteStringValue(value);
            w.WriteEndArray();
        }
        return "db/dbo.Documents/" + Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>A key as long as SQL Server's widest key allows (850 varied CJK characters, 5,124 bytes once escaped) is stored, sent again, and read
    /// per key as docs/postgres.md says: a btree entry cannot hold it (2,704 bytes), so the index is on a hash of the key.</summary>
    [Fact]
    public async Task A_row_key_as_long_as_SQL_Server_allows_is_stored_and_read_by_its_key()
    {
        if (Skip()) return;
        var sink = await StartedAsync();
        var rnd = new Random(850);
        var key = RowKey(new string([.. Enumerable.Range(0, 850).Select(_ => (char)rnd.Next(0x4e00, 0x9fa5))]));
        output.WriteLine($"key of {Encoding.UTF8.GetByteCount(key)} bytes");
        Assert.True(Encoding.UTF8.GetByteCount(key) > 5000);
        await SendAsync(sink, Msg("r1", key, database: "db"));
        await SendAsync(sink, Msg("r1", key, database: "db"), Msg("r2", key, database: "db"));
        await SendAsync(sink, Msg("other", "db/dbo.Documents/[\"x\"]", database: "db"));
        Assert.Equal(["r1", "r2", "other"], (await RowsAsync()).Select(r => r.Id));
        Assert.Equal("r1,r2", await ScalarAsync<string>(
            $"SELECT string_agg(message_id, ',' ORDER BY seq) FROM {_schema}.events WHERE hashtextextended(key, 0) = hashtextextended($1, 0) AND key = $1 AND seq > $2", key, 0L));
    }
}
