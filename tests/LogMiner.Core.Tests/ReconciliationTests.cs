using System.Text;
using LogMiner.Capture;
using LogMiner.Events;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// <see cref="Reconciliation"/> case by case, with a log and a destination that say exactly what each case needs (the pipeline model,
/// <see cref="CapturePipelineProperties"/>, runs it against a simulated server and destination). Each case found by a review is named as such.
/// </summary>
public class ReconciliationTests
{
    private static readonly DatabaseRef Db = new(5, "db", "inc1");
    private static Lsn L(uint block, ushort slot) => new(0x2F, block, slot);

    /// <summary>A log that says what it is told: where it begins (a record) and ends, the commits it has, its records, and its captured commits.</summary>
    private sealed class Log(Lsn oldest, Lsn end) : ILogHistory
    {
        public readonly Dictionary<Lsn, LoggedCommit> Commits = [];
        public readonly HashSet<Lsn> Records = [];
        public readonly List<Lsn> Captured = [];
        public Task<(Lsn Oldest, Lsn End)> BoundsAsync(DatabaseRef database, CancellationToken ct) => Task.FromResult((oldest, end));
        public Task<LoggedCommit?> CommitAtAsync(DatabaseRef database, Lsn position, CancellationToken ct) => Task.FromResult(Commits.GetValueOrDefault(position));
        public Task<LogRange> RangeAsync(DatabaseRef database, Lsn after, Lsn through, CancellationToken ct) =>
            Task.FromResult(new LogRange(Captured.Where(c => c > after && c < through).Order().Select(c => (Lsn?)c).FirstOrDefault(), through == oldest || Records.Contains(through) || Commits.ContainsKey(through)));
    }

    /// <summary>A change of the stream as the destination holds it.</summary>
    private static HeldChange Change(string incarnation, Lsn commit, Lsn begin, ulong xid, string commitTime) => new($"s:db:{ChangeEvent.IncarnationId(incarnation)}:{commit}:0", [],
        Encoding.UTF8.GetBytes($$"""{"op":"c","key":null,"before":null,"after":{},"source":{"server":"s","db":"db","incarnation":"{{ChangeEvent.IncarnationId(incarnation)}}","schema":"dbo","table":"t","lsn":"{{commit}}","commit_lsn":"{{commit}}","begin_lsn":"{{begin}}","xid":"{{LogRecord.FormatTransactionId(xid)}}","seq":0,"commit_time":"{{commitTime}}"},"ts_ms":0}"""),
        Receipt: $"r|{commit}");

    private static Checkpoint Position(Lsn restart, Lsn commit, Lsn begin, bool held, SafePosition? safe = null, string? receipt = "r|x", string incarnation = "inc1") =>
        new("db", incarnation, restart, commit, begin, DateTimeOffset.UtcNow, held, Receipt: receipt, Safe: safe);

    // ------------------------------------------------------------------------------------------------ a server that went back

    /// <summary>
    /// The SQL Server host's time zone changed since a change was published (corrected, or a container started again with another TZ): the log keeps local
    /// times, so the same commit converted now is a whole number of quarter hours from what was published, to the millisecond. That is the same commit, not
    /// a server that went back; one millisecond more is another commit. Found by a review (before, every database whose newest change was still in the
    /// log was taken for one that went back: a new stream and a load for each).
    /// </summary>
    [Theory]
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-06T11:34:03.480Z", false)] // an hour: Europe/Stockholm to UTC
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-06T05:04:03.480Z", false)] // five and a half hours (India)
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-06T11:19:03.480Z", false)] // three quarters of an hour (Nepal, Chatham)
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-07T12:34:03.480Z", false)] // 26 hours: from UTC-12 to UTC+14
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-06T11:34:03.481Z", true)]  // a millisecond off: another commit
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-06T10:34:12.007Z", true)]  // what experiments/41 measured after a restore
    [InlineData("2026-12-06T10:34:03.480Z", "2026-12-07T12:49:03.480Z", true)]  // more than 26 hours
    public async Task A_commit_time_whole_quarter_hours_apart_is_the_same_commit(string published, string logged, bool wentBack)
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        log.Commits[L(0x200, 5)] = new LoggedCommit(L(0x200, 5), 0x4AB, L(0x1F0, 2), DateTime.Parse(logged, null, System.Globalization.DateTimeStyles.RoundtripKind));
        var position = Position(L(0x200, 5), L(0x200, 5), L(0x1F0, 2), held: true);
        var back = await Reconciliation.WentBackAsync(Db, position, new StreamHolding(Change("inc1", L(0x200, 5), L(0x1F0, 2), 0x4AB, published)), log, CancellationToken.None);
        Assert.Equal(wentBack, back is not null);
    }

    /// <summary>A message of another identity of the database stored after everything of this one: the position was saved before the source made that
    /// identity, so the state went back to before it (the same backup restored twice). Found by a review.</summary>
    [Fact]
    public async Task A_later_identity_stored_after_this_one_is_a_server_that_went_back()
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        log.Commits[L(0x200, 5)] = new LoggedCommit(L(0x200, 5), 0x4AB, L(0x1F0, 2), new DateTime(2026, 12, 6, 10, 34, 3, 480, DateTimeKind.Utc));
        var position = Position(L(0x200, 5), L(0x200, 5), L(0x1F0, 2), held: true);
        var newest = Change("inc1", L(0x200, 5), L(0x1F0, 2), 0x4AB, "2026-12-06T10:34:03.480Z");
        Assert.Null(await Reconciliation.WentBackAsync(Db, position, new StreamHolding(newest), log, CancellationToken.None));
        var later = Change("inc1~2.ABCDEF012345", L(0x100, 2), L(0x100, 1), 0x401, "2026-12-07T08:00:00.000Z");
        var back = await Reconciliation.WentBackAsync(Db, position, new StreamHolding(newest, later), log, CancellationToken.None);
        Assert.Contains("another identity", back?.Why ?? "", StringComparison.Ordinal);
    }

    /// <summary>
    /// The position did not go back with the server (kept elsewhere), and it is held: its own transaction's commit must be in the log, as it began. Not
    /// there, or another transaction's (another begin): the log is another history. Found by a review (before, such a position was read from, and every
    /// read failed with 9003 for ever, or the changes at or below it were passed over).
    /// </summary>
    [Fact]
    public async Task A_held_position_whose_commit_is_not_in_the_log_went_back()
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        var position = Position(L(0x210, 7), L(0x210, 7), L(0x208, 1), held: true, receipt: null);
        Assert.Contains("no commit at", (await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None))?.Why ?? "", StringComparison.Ordinal);
        log.Commits[L(0x210, 7)] = new LoggedCommit(L(0x210, 7), 0x49A, L(0x209, 3), null);
        Assert.Contains("began at", (await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None))?.Why ?? "", StringComparison.Ordinal);
        log.Commits[L(0x210, 7)] = new LoggedCommit(L(0x210, 7), 0x49A, L(0x208, 1), null);
        Assert.Null(await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None));
        // truncated since (somebody else released it): nothing to look at
        Assert.Null(await Reconciliation.WentBackAsync(Db, position, null, new Log(L(0x300, 1), L(0x400, 1)), CancellationToken.None));
    }

    /// <summary>
    /// The position did not go back with the server, its bookmark was released, and the log was read on beyond the last acknowledged commit with nothing
    /// captured in it: reading goes on at the restart position. A captured commit in between, or no record at the restart position, is another history.
    /// Found by a review (before, what the applications wrote after the restore below the restart position was never read).
    /// </summary>
    [Fact]
    public async Task A_released_position_with_a_captured_commit_before_its_restart_point_went_back()
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        var position = Position(L(0x300, 4), L(0x150, 9), L(0x150, 1), held: false);
        log.Records.Add(L(0x300, 4));
        Assert.Null(await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None));
        log.Captured.Add(L(0x2F0, 3));
        Assert.Contains("captured transaction that committed at", (await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None))?.Why ?? "", StringComparison.Ordinal);
        log.Captured.Clear();
        log.Records.Clear();
        Assert.Contains("no record at", (await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None))?.Why ?? "", StringComparison.Ordinal);
        // a captured commit at or before the last acknowledged one says nothing
        log.Records.Add(L(0x300, 4));
        log.Captured.Add(L(0x150, 9));
        Assert.Null(await Reconciliation.WentBackAsync(Db, position, null, log, CancellationToken.None));
    }

    /// <summary>The destination's newest change is compared wherever the log still has it, also below the position (the position kept elsewhere, and the
    /// last transaction it acknowledged published nothing). Found by a review (before, a change older than the position was not compared).</summary>
    [Fact]
    public async Task A_newest_change_below_the_position_is_compared()
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        log.Commits[L(0x208, 3)] = new LoggedCommit(L(0x208, 3), 0x49A, L(0x206, 1), new DateTime(2026, 12, 6, 11, 0, 0, 7, DateTimeKind.Utc)); // the same work again, later
        log.Commits[L(0x210, 7)] = new LoggedCommit(L(0x210, 7), 0x49B, L(0x209, 1), null);
        var position = Position(L(0x210, 7), L(0x210, 7), L(0x209, 1), held: true);
        var newest = Change("inc1", L(0x208, 3), L(0x206, 1), 0x49A, "2026-12-06T10:34:03.480Z");
        Assert.Contains("the commit at that position is transaction", (await Reconciliation.WentBackAsync(Db, position, new StreamHolding(newest), log, CancellationToken.None))?.Why ?? "", StringComparison.Ordinal);
    }

    /// <summary>A store that fails the save that holds one database's position.</summary>
    private sealed class FailingStore(string failing) : ICheckpointStore
    {
        public readonly MemoryCheckpointStore Inner = new();
        public bool Fail = true;
        public Task<Checkpoint?> LoadAsync(string database, CancellationToken ct) => Inner.LoadAsync(database, ct);
        public Task SaveAsync(IReadOnlyCollection<Checkpoint> checkpoints, CancellationToken ct) =>
            Fail && checkpoints.Any(c => c.Database == failing) ? throw new IOException("the state database went away") : Inner.SaveAsync(checkpoints, ct);
    }

    private sealed class Gaps : IGapLog
    {
        public readonly List<CaptureGap> Recorded = [];
        public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct) { Recorded.Add(gap); return Task.CompletedTask; }
    }

    /// <summary>
    /// After a whole-server restore every database went back, and saving the new positions fails part of the way: those that were saved are not decided again
    /// (their gaps not recorded again under new identities), the others are. Found by a review (before, the positions were saved at the end only, and a
    /// failure on the way recorded every gap again at the next start). Every gap recorded is counted in the process's totals as it is recorded, also the one
    /// whose save failed (what logminer_gaps_total reads; the metrics review fixed that for the engine's other gaps, and this one came with the merge).
    /// </summary>
    [Fact]
    public async Task A_failure_while_the_new_positions_are_saved_repeats_only_those_not_saved()
    {
        var names = new[] { "a", "b", "c" };
        var log = new Log(L(0x10, 1), L(0x100, 1)); // every position is beyond the end of the log
        var store = new FailingStore("b");
        var stored = names.ToDictionary(n => n, n => new Checkpoint(n, "inc1", L(0x200, 1), L(0x200, 1), L(0x1F0, 1), DateTimeOffset.UtcNow, Held: true), StringComparer.Ordinal);
        await store.Inner.SaveAsync(stored.Values.ToList(), CancellationToken.None);
        var databases = names.ToDictionary(n => n, n => new DatabaseRef(1, n, "inc1"), StringComparer.Ordinal);
        var gaps = new Gaps();
        var totals = new CaptureTotals();
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
        async Task<Reconciled> ReconcileAsync()
        {
            var positions = new Dictionary<string, Checkpoint>(StringComparer.Ordinal);
            foreach (var n in names) positions[n] = (await store.LoadAsync(n, CancellationToken.None))!;
            return await Reconciliation.ReconcileAsync(positions, databases, new MemorySink(), cp => encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), log, store, gaps, GapPolicy.Resync,
                CancellationToken.None, totals: totals);
        }
        await Assert.ThrowsAsync<IOException>(ReconcileAsync);
        Assert.Equal((2, 2L), (gaps.Recorded.Count, totals.Gaps)); // a's, and b's whose save failed
        store.Fail = false;
        var second = await ReconcileAsync();
        Assert.Equal((4, 4L), (gaps.Recorded.Count, totals.Gaps));
        Assert.Equal(["b", "c"], second.WentBack.Select(w => w.Database).Order());
        Assert.Equal(1, gaps.Recorded.Count(g => g.Database == "a")); // saved the first time: not decided again
        Assert.Equal(2, gaps.Recorded.Count(g => g.Database == "b")); // recorded, not saved: recorded once more
        Assert.All(names, n => Assert.Equal(2, Incarnations.Generation(Sync(() => store.LoadAsync(n, CancellationToken.None))!.Incarnation)));
    }

    /// <summary>A destination that could not say anything to compare with is reported, so that nobody thinks the comparison was made: one that cannot tell,
    /// and one that holds nothing of the stream although it acknowledged something of it (retention). Found by a review (before, nothing said so).</summary>
    [Fact]
    public async Task What_was_not_compared_is_reported()
    {
        var log = new Log(L(0x10, 1), L(0x400, 1));
        log.Commits[L(0x200, 5)] = new LoggedCommit(L(0x200, 5), 0x4AB, L(0x1F0, 2), null);
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
        var databases = new[] { "a", "b", "c" }.ToDictionary(n => n, n => new DatabaseRef(1, n, "inc1"), StringComparer.Ordinal);
        Dictionary<string, Checkpoint> Positions() => databases.Keys.ToDictionary(n => n, n => new Checkpoint(n, "inc1", L(0x200, 5), L(0x200, 5), L(0x1F0, 2), DateTimeOffset.UtcNow, Held: true,
            Receipt: n == "c" ? null : "r|x"), StringComparer.Ordinal);
        var cannotTell = await Reconciliation.ReconcileAsync(Positions(), databases, new Mute(), cp => encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), log, new MemoryCheckpointStore(), null, GapPolicy.Resync, CancellationToken.None);
        Assert.Equal(["a", "b", "c"], cannotTell.NotCompared.Select(n => n.Database).Order());
        var holdsNothing = await Reconciliation.ReconcileAsync(Positions(), databases, new Telling(new StreamHolding(null)), cp => encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), log, new MemoryCheckpointStore(), null, GapPolicy.Resync, CancellationToken.None);
        Assert.Equal(["a", "b"], holdsNothing.NotCompared.Select(n => n.Database).Order()); // c published nothing that was acknowledged
        var failing = await Reconciliation.ReconcileAsync(Positions(), databases, new Telling(new StreamHolding(null, Failure: "slow")), cp => encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), log, new MemoryCheckpointStore(), null, GapPolicy.Resync, CancellationToken.None);
        Assert.Equal(["a", "b", "c"], failing.Unchecked.Select(n => n.Database).Order()); // not started before it can be asked
    }

    /// <summary>A destination that cannot tell (it does not implement <see cref="ISink.NewestChangesAsync"/>).</summary>
    private sealed class Mute : ISink
    {
        public string Name => "mute";
        public SinkHealth Health => new(Name, true);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => ValueTask.FromResult(Task.CompletedTask);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>A destination that gives the same answer for every stream.</summary>
    private sealed class Telling(StreamHolding answer) : ISink
    {
        public string Name => "telling";
        public SinkHealth Health => new(Name, true);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => ValueTask.FromResult(Task.CompletedTask);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(streams.Keys.ToDictionary(k => k, _ => answer));
    }

    // ------------------------------------------------------------------------------------------------ a destination that lost what it acknowledged

    /// <summary>
    /// A destination that lost what it acknowledged and holds no change of the stream: when the safe position acknowledged nothing (it is where the stream
    /// began), back to it, with no gap (nothing was published before it); otherwise from where the log begins, with a gap. Found by a review (before, a
    /// stream with nothing acknowledged at its safe position started over with a gap at every power failure of the destination).
    /// </summary>
    [Fact]
    public void A_destination_that_holds_nothing_of_a_stream_that_began_at_its_safe_position_goes_back_to_it()
    {
        var begun = Position(L(0x300, 1), L(0x300, 4), L(0x2F0, 1), held: true, safe: new SafePosition(L(0x100, 1), default, default, false));
        var decision = Reconciliation.AfterLoss(begun, told: true, new StreamHolding(null));
        Assert.True(decision is { Gap: null, Position: { RestartLsn: var r, LastCommitLsn.IsZero: true } } && r == L(0x100, 1), $"{decision}");
        var safe = Position(L(0x300, 1), L(0x300, 4), L(0x2F0, 1), held: true, safe: new SafePosition(L(0x200, 1), L(0x200, 4), L(0x1F0, 1), true));
        Assert.Null(Reconciliation.AfterLoss(safe, told: true, new StreamHolding(null)).Position);
    }

    /// <summary>A destination that cannot tell how much it lost: back to the safe position, and a gap (what it lost before that is not published again).
    /// Found by a review (before, it went back to the safe position and said nothing).</summary>
    [Fact]
    public void A_destination_that_cannot_tell_how_much_it_lost_is_a_gap()
    {
        var position = Position(L(0x300, 1), L(0x300, 4), L(0x2F0, 1), held: true, safe: new SafePosition(L(0x200, 1), L(0x200, 4), L(0x1F0, 1), true));
        var decision = Reconciliation.AfterLoss(position, told: false, null);
        Assert.True(decision.Position?.LastCommitLsn == L(0x200, 4) && decision.Gap is not null, $"{decision}");
    }

    /// <summary>
    /// With more than one key per database the destination may store a later commit of one key before an earlier one of another (JetStream: a lane per key):
    /// its newest change is no prefix in commit order. Newer than the safe position it still says enough; not newer, the stream goes back to its transaction
    /// and records a gap, since what it lost before it is not known. With the default key it goes back to that transaction alone. Found by a review.
    /// </summary>
    [Fact]
    public void With_more_than_one_key_a_destination_that_went_back_further_than_the_safe_position_is_a_gap()
    {
        var position = Position(L(0x300, 1), L(0x300, 4), L(0x2F0, 1), held: true, safe: new SafePosition(L(0x200, 1), L(0x200, 4), L(0x1F0, 1), true));
        var older = new StreamHolding(Change("inc1", L(0x180, 3), L(0x170, 1), 0x401, "2026-12-06T10:00:00.000Z"));
        var newer = new StreamHolding(Change("inc1", L(0x250, 3), L(0x240, 1), 0x402, "2026-12-06T10:00:01.000Z"));
        Assert.True(Reconciliation.AfterLoss(position, true, older) is { Gap: null, Position.RestartLsn: var r } && r == L(0x170, 1));
        Assert.True(Reconciliation.AfterLoss(position, true, older, multiKey: true) is { Gap: not null, Position.RestartLsn: var m } && m == L(0x170, 1));
        Assert.True(Reconciliation.AfterLoss(position, true, newer, multiKey: true) is { Gap: null, Position.LastCommitLsn: var s } && s == L(0x200, 4));
    }

    // ------------------------------------------------------------------------------------------------ a spool that acknowledges on its own disk

    /// <summary>A destination that cannot be reached: it stores nothing, and holds an older change of the stream from before.</summary>
    private sealed class Unreachable(HeldChange older) : ISink
    {
        public string Name => "unreachable";
        public SinkHealth Health => new(Name, false);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => ValueTask.FromException<Task>(new IOException("connection refused"));
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(streams.Keys.ToDictionary(k => k, _ => new StreamHolding(older)));
    }

    /// <summary>A change sent again after newer ones (its acknowledgement was lost): the memory sink keeps it, and answers with the newest change it holds,
    /// the highest position (JetStream after its duplicate window answers with the older one: design.md, "Not covered").</summary>
    [Fact]
    public async Task The_memory_sink_answers_with_the_newest_change_it_holds()
    {
        var sink = new MemorySink();
        await await sink.SendAsync([Spooled("inc1", L(0x200, 3)), Spooled("inc1", L(0x210, 3)), Spooled("inc1", L(0x220, 3))], CancellationToken.None);
        await await sink.SendAsync([Spooled("inc1", L(0x200, 3))], CancellationToken.None);
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
        var held = await sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1", null, default) }, CancellationToken.None);
        Assert.Equal(Spooled("inc1", L(0x220, 3)).MessageId, held["db"].Newest?.MessageId);
    }

    private static SinkMessage Spooled(string incarnation, Lsn commit) => new()
    {
        Database = "db", Stream = $"db#{incarnation}", Position = SqlServerPosition.Of(commit, 0), Destination = "cdc.s.db.dbo.t", Key = "db",
        MessageId = $"{ChangeEvent.StreamIdPrefix("s", "db", incarnation)}{commit}:0", Payload = Encoding.UTF8.GetBytes($"{incarnation}@{commit}"),
    };

    /// <summary>
    /// With AckOn=Spooled a position is saved when its changes are on the spool's disk: the destination unreachable for a while, the newest change of a stream
    /// is in the spool only, and what the destination holds is older than the position. The spool answers with what an earlier run spooled and the
    /// destination did not have when this one began (it forwards in order, so that comes after everything the destination holds), and with a change of
    /// another identity spooled after it as later; with AckOn=Delivered nothing an earlier run spooled counts (it is dropped and sent again). Found by a
    /// review (before, only the destination was asked, and a whole-server restore went unnoticed while the spool held the history it took).
    /// </summary>
    [Theory]
    [InlineData(SpoolAck.Spooled)]
    [InlineData(SpoolAck.Delivered)]
    public async Task A_spool_answers_with_what_it_did_not_deliver_yet(SpoolAck ackOn)
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-spool-" + Guid.NewGuid().ToString("N"));
        var older = Change("inc1", L(0x100, 2), L(0x100, 1), 0x400, "2026-12-06T10:00:00.000Z");
        var options = new SpoolOptions { Directory = dir, AckOn = ackOn, RetryMin = TimeSpan.FromMilliseconds(1), RetryMax = TimeSpan.FromMilliseconds(5) };
        try
        {
            await using (var spool = new SpoolSink(new Unreachable(older), options))
            {
                await spool.StartAsync(CancellationToken.None);
                var ack = await spool.SendAsync([Spooled("inc1", L(0x200, 3)), Spooled("inc1", L(0x210, 3)), Spooled("inc1~2.ABCDEF012345", L(0x220, 3))], CancellationToken.None);
                if (ackOn == SpoolAck.Spooled) await ack.WaitAsync(TimeSpan.FromSeconds(10)); // on this disk
            }
            await using var again = new SpoolSink(new Unreachable(older), options); // the next run, the destination still unreachable
            await again.StartAsync(CancellationToken.None);
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
            var held = await again.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1", null, default) }, CancellationToken.None);
            var newer = await again.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1~2.ABCDEF012345", null, default) }, CancellationToken.None);
            if (ackOn == SpoolAck.Spooled)
            {
                Assert.Equal((Spooled("inc1", L(0x210, 3)).MessageId, Spooled("inc1~2.ABCDEF012345", L(0x220, 3)).MessageId), (held["db"].Newest?.MessageId, held["db"].Later?.MessageId));
                Assert.Equal((Spooled("inc1~2.ABCDEF012345", L(0x220, 3)).MessageId, null), (newer["db"].Newest?.MessageId, newer["db"].Later?.MessageId));
            }
            else Assert.Equal((older.MessageId, null, older.MessageId), (held["db"].Newest?.MessageId, held["db"].Later?.MessageId, newer["db"].Newest?.MessageId));
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } }
    }

    /// <summary>
    /// AckOn changed from Spooled to Delivered at a restart, the destination unreachable meanwhile: the records the Spooled run left are kept and forwarded
    /// (the heartbeat review: no heartbeat until they are delivered), and the positions were saved when they were on this disk. So the spool answers with
    /// them as with AckOn=Spooled. Found when heartbeats and the reconciliation were merged (before, only a run with AckOn=Spooled answered with them: the
    /// newest change of a stream was in the spool only, and a whole-server restore at that restart went unnoticed, as before the review's fix).
    /// </summary>
    [Fact]
    public async Task A_spool_switched_to_Delivered_answers_with_what_a_Spooled_run_left()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-spool-" + Guid.NewGuid().ToString("N"));
        var older = Change("inc1", L(0x100, 2), L(0x100, 1), 0x400, "2026-12-06T10:00:00.000Z");
        SpoolOptions Options(SpoolAck ackOn) => new() { Directory = dir, AckOn = ackOn, RetryMin = TimeSpan.FromMilliseconds(1), RetryMax = TimeSpan.FromMilliseconds(5) };
        try
        {
            await using (var spool = new SpoolSink(new Unreachable(older), Options(SpoolAck.Spooled)))
            {
                await spool.StartAsync(CancellationToken.None);
                var ack = await spool.SendAsync([Spooled("inc1", L(0x200, 3)), Spooled("inc1", L(0x210, 3)), Spooled("inc1~2.ABCDEF012345", L(0x220, 3))], CancellationToken.None);
                await ack.WaitAsync(TimeSpan.FromSeconds(10)); // on this disk
            }
            await using var again = new SpoolSink(new Unreachable(older), Options(SpoolAck.Delivered)); // the next run, switched, the destination still unreachable
            await again.StartAsync(CancellationToken.None);
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
            var held = await again.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1", null, default) }, CancellationToken.None);
            var newer = await again.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1~2.ABCDEF012345", null, default) }, CancellationToken.None);
            Assert.Equal((Spooled("inc1", L(0x210, 3)).MessageId, Spooled("inc1~2.ABCDEF012345", L(0x220, 3)).MessageId), (held["db"].Newest?.MessageId, held["db"].Later?.MessageId));
            Assert.Equal((Spooled("inc1~2.ABCDEF012345", L(0x220, 3)).MessageId, null), (newer["db"].Newest?.MessageId, newer["db"].Later?.MessageId));
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } }
    }

    // ------------------------------------------------------------------------------------------------ a change stored again after newer ones

    private static StreamPosition P(uint block) => SqlServerPosition.Of(L(block, 3), 0);

    /// <summary>A stored position as the encoder asks with it (<see cref="EventEncoder.QueryOf"/>): its last acknowledged commit, with the highest sequence.</summary>
    private static StreamPosition At(uint block) => SqlServerPosition.Of(L(block, 3), int.MaxValue);

    /// <summary>A destination's messages of the database read back, newest first, as JetStream and the model's destination read them: which one it answers
    /// with (its sequence, from 1), and how many it read.</summary>
    private static (ulong? Newest, int Read) ReadBack(StreamPosition? storedAt, ulong? receiptSeq, params (bool Change, uint? Block)[] stored)
    {
        var scan = new NewestChangeScan(storedAt, receiptSeq);
        var read = 0;
        for (var i = stored.Length - 1; i >= 0; i--)
        {
            read++;
            if (!scan.Add((ulong)(i + 1), stored[i].Change, stored[i].Block is { } b ? P(b) : null)) break;
        }
        return (scan.Newest, read);
    }

    private static (bool, uint?) C(uint block) => (true, block);
    private static readonly (bool, uint?) Row = (false, null); // a row or a marker of a load

    /// <summary>
    /// JetStream after its duplicate window: changes A and B stored, A sent again after the window (stored again) and B inside it (dropped): the stream ends
    /// A, B, A. Its last change is the older one; read back from it, the answer is B, whether the bound is the receipt the position was saved with (of the
    /// change before A), the position, or neither (then everything is read). Before, the answer was the last change, and a whole-server restore to a backup
    /// taken between A and B was compared with A: not noticed (design.md, "Not covered", measured by JetStreamSinkTests).
    /// </summary>
    [Fact]
    public void A_change_stored_again_after_a_newer_one_does_not_hide_it()
    {
        (bool, uint?)[] stream = [C(0x100), C(0x200), C(0x210), C(0x200)];
        Assert.Equal(((ulong?)3, 4), ReadBack(At(0x100), 1, stream));
        Assert.Equal(((ulong?)3, 4), ReadBack(At(0x100), null, stream));
        Assert.Equal(((ulong?)3, 4), ReadBack(null, null, stream));
        // the position at A (the receipt A's first copy): A is sent again after that only once the stream went back below its position (below)
        Assert.Equal(((ulong?)3, 3), ReadBack(At(0x200), 2, stream));
    }

    /// <summary>What an ordinary start costs: the newest message is the receipt's own, or a change at or below the position (one message read); a change
    /// after it, as after a crash between an acknowledgement and the next save, is read back to the receipt.</summary>
    [Fact]
    public void An_ordinary_start_reads_one_message_or_back_to_the_receipt()
    {
        Assert.Equal(((ulong?)2, 1), ReadBack(At(0x200), 2, C(0x100), C(0x200)));
        Assert.Equal(((ulong?)2, 1), ReadBack(At(0x200), null, C(0x100), C(0x200)));
        Assert.Equal(((ulong?)4, 3), ReadBack(At(0x200), 2, C(0x100), C(0x200), C(0x210), C(0x220)));
    }

    /// <summary>Rows and markers of loads have no position and are passed over, also past the receipt when no change came after it: the newest change before
    /// it is the answer then. A change without a position (a source that keeps it nowhere the destination does) is the answer as it comes, as a destination
    /// that stores in order would answer.</summary>
    [Fact]
    public void Rows_of_loads_are_passed_over_and_a_change_without_a_position_is_taken_as_it_comes()
    {
        Assert.Equal(((ulong?)1, 4), ReadBack(At(0x200), 1, C(0x200), Row, Row, Row));
        Assert.Equal(((ulong?)1, 3), ReadBack(At(0x200), 3, C(0x200), Row, Row));
        Assert.Equal(((ulong?)2, 2), ReadBack(At(0x100), null, C(0x100), (true, null), Row));
        Assert.Equal(((ulong?)null, 2), ReadBack(At(0x100), null, Row, Row));
    }

    /// <summary>
    /// Why the receipt is the bound when there is one. After the position was saved (at 0x1A0, the receipt its change), the destination stored 0x1B0 and
    /// 0x1C0, then lost what came after them (power, or a backup): the stream goes back to its safe position, which is older than that position (0x190), and
    /// 0x1A0 is sent again, after the window, and stored after 0x1C0. Then the server comes back from a backup with the position. Read back to the receipt, the
    /// answer is 0x1C0; the position alone would stop at the 0x1A0 sent again, which is at it, and answer with that.
    /// </summary>
    [Fact]
    public void The_receipt_bounds_the_read_also_after_the_stream_went_back_below_the_position()
    {
        (bool, uint?)[] stream = [C(0x180), C(0x1A0), C(0x1B0), C(0x1C0), C(0x1A0)];
        Assert.Equal(((ulong?)4, 4), ReadBack(At(0x1A0), 2, stream));
        Assert.Equal(((ulong?)5, 1), ReadBack(At(0x1A0), null, stream)); // what the position alone says
    }

    /// <summary>A spool that acknowledges on its disk answers with the highest change of the stream it did not deliver (a change spooled again after newer
    /// ones, with de-duplication off or after its window, is not the newest), and with the destination's when that is higher.</summary>
    [Fact]
    public async Task A_spool_answers_with_the_highest_change_it_did_not_deliver_or_the_destination_s()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-spool-" + Guid.NewGuid().ToString("N"));
        var older = Change("inc1", L(0x100, 2), L(0x100, 1), 0x400, "2026-12-06T10:00:00.000Z") with { Position = SqlServerPosition.Of(L(0x100, 2), 0) };
        var higher = older with { MessageId = Spooled("inc1", L(0x230, 3)).MessageId, Position = SqlServerPosition.Of(L(0x230, 3), 0) };
        var options = new SpoolOptions { Directory = dir, AckOn = SpoolAck.Spooled, Deduplicate = false, RetryMin = TimeSpan.FromMilliseconds(1), RetryMax = TimeSpan.FromMilliseconds(5) };
        try
        {
            await using (var spool = new SpoolSink(new Unreachable(older), options))
            {
                await spool.StartAsync(CancellationToken.None);
                await (await spool.SendAsync([Spooled("inc1", L(0x200, 3)), Spooled("inc1", L(0x210, 3)), Spooled("inc1", L(0x220, 3))], CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(10));
                await (await spool.SendAsync([Spooled("inc1", L(0x210, 3))], CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(10)); // sent again, spooled again
            }
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "s" });
            var query = new Dictionary<string, StreamQuery> { ["db"] = encoder.QueryOf("db", "inc1", null, default) };
            await using (var again = new SpoolSink(new Unreachable(older), options))
            {
                await again.StartAsync(CancellationToken.None);
                Assert.Equal(Spooled("inc1", L(0x220, 3)).MessageId, (await again.NewestChangesAsync(query, CancellationToken.None))["db"].Newest?.MessageId);
            }
            await using var third = new SpoolSink(new Unreachable(higher), options);
            await third.StartAsync(CancellationToken.None);
            Assert.Equal(higher.MessageId, (await third.NewestChangesAsync(query, CancellationToken.None))["db"].Newest?.MessageId);
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } }
    }

    // ------------------------------------------------------------------------------------------------ what the destination is asked

    /// <summary>What a destination is asked about a stream is what the stream's messages carry: their ids begin with its prefix, its changes' stream is its
    /// name, and another identity of the database (a generation) has another prefix.</summary>
    [Fact]
    public void The_query_is_what_the_stream_s_messages_carry()
    {
        var encoder = new EventEncoder(new EncoderOptions { ServerName = "srv:1" });
        var layout = new LogMiner.Schema.TableLayout(5, "tenant/7", 1, "dbo", "t", 100, LogMiner.Schema.DataCompression.None, []);
        var e = new ChangeEvent { Table = layout, Op = ChangeOp.Create, Lsn = L(1, 2), CommitLsn = L(1, 3), Sequence = 0, Incarnation = "inc1~2.ABCDEF012345" };
        var q = encoder.QueryOf("tenant/7", "inc1~2.ABCDEF012345", null, default);
        var m = encoder.Encode(e);
        Assert.StartsWith(q.IdPrefix, m.MessageId, StringComparison.Ordinal);
        Assert.Equal(q.Stream, m.Stream);
        Assert.Equal(q.Destinations.Split('.').Length, m.Destination.Split('.').Length);
        Assert.False(m.MessageId.StartsWith(encoder.QueryOf("tenant/7", "inc1", null, default).IdPrefix, StringComparison.Ordinal));
        var load = new ChangeEvent { Table = layout, Op = ChangeOp.Read, Lsn = L(1, 2), CommitLsn = L(1, 3), Sequence = 0, Incarnation = "inc1~2.ABCDEF012345", SnapshotId = "s", SnapshotRead = "s.1" };
        Assert.StartsWith(q.IdPrefix, encoder.Encode(load).MessageId, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("cdc.{server}.{db}.{schema}.{table}", false)]
    [InlineData("cdc.{server}.{db}x.{table}.{op}", false)]
    [InlineData("cdc.{server}.{db}_{schema}.{table}", true)]
    [InlineData("cdc.{server}.{schema}.{table}", true)]
    public void A_template_without_a_part_of_the_database_s_own_shares_its_destinations(string template, bool shared) =>
        Assert.Equal(shared, new EventEncoder(new EncoderOptions { DestinationTemplate = template }).DestinationsShared);

    private static T Sync<T>(Func<Task<T>> f) => LogMiner.Tests.Blocking.Run(f);
}
