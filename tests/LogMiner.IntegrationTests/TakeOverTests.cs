using System.Diagnostics;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>Taking over databases whose destination lost what it acknowledged (CaptureEngine.CheckReceiptsAsync), when one of them cannot be looked at
/// just then.</summary>
public sealed class TakeOverTests
{
    private const string Ddl = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);";

    /// <summary>A destination that does not have what it acknowledged of any database. Before it says so the first time, something is done to the
    /// server (it is asked after the databases were listed, before where their logs begin is read). Asked what it holds of a stream, it answers with what
    /// it holds (its memory sink's: nothing of a database it has not been sent anything of since).</summary>
    private sealed class LosingSink(Func<Task> beforeFirstAnswer, bool tells = true) : ISink
    {
        private readonly MemorySink _inner = new();
        private int _asked;
        public string Name => "losing";
        public SinkHealth Health => _inner.Health;
        public Task StartAsync(CancellationToken ct) => _inner.StartAsync(ct);
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => _inner.SendAsync(messages, ct);
        public string? ReceiptOf(string database) => "lost|1";
        public async ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct)
        {
            if (Interlocked.Increment(ref _asked) == 1) await beforeFirstAnswer();
            return receipts.ToDictionary(r => r.Key, _ => ReceiptState.Lost, StringComparer.Ordinal);
        }
        // tells: false, as a sink without the member (ISink's default: it cannot tell)
        public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct) =>
            tells ? _inner.NewestChangesAsync(streams, ct) : ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(new Dictionary<string, StreamHolding>());
        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }

    private sealed class Gaps : IGapLog
    {
        private readonly Lock _gate = new();
        private readonly List<CaptureGap> _recorded = [];
        public IReadOnlyList<CaptureGap> Recorded { get { lock (_gate) return [.. _recorded]; } }
        public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct) { lock (_gate) _recorded.Add(gap); return Task.CompletedTask; }
    }

    private static CaptureEngine Engine(string a, string b, ISink sink, ICheckpointStore store, IGapLog? gaps = null) => new(new CaptureOptions
    {
        ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == a || n == b, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
        ReleaseLog = false, SweepInterval = TimeSpan.FromSeconds(1), HoldCheckInterval = TimeSpan.FromHours(1), Gaps = gaps,
        Settings = new CaptureSettings { StartPosition = StartPosition.Earliest },
    }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);

    /// <summary>
    /// The destination lost what it acknowledged of A and B, and neither has a safe position to go back to: each publishes again from where its log begins
    /// now (log_min_lsn), with a gap up to there. B goes into single-user mode just as the receipts are checked, so where its log begins cannot be read: A
    /// is taken over all the same, and B is not, with nothing written for it (its position names what the destination does not have: never from there);
    /// once it can be opened again it is taken over, and its gap recorded, once. Found by a review: B's failure ended the take-over of every database (at
    /// start: the service did not start), and each retry wrote A's gap again.
    /// </summary>
    [Fact]
    public async Task A_database_that_cannot_be_looked_at_does_not_stop_the_others()
    {
        var (a, b) = (await TestServer.CreateDatabaseAsync(Ddl, "t"), await TestServer.CreateDatabaseAsync(Ddl, "t"));
        try
        {
            // the incarnations as the engine has them
            var incarnations = new Dictionary<string, string>(StringComparer.Ordinal);
            var first = Engine(a, b, new MemorySink(), new MemoryCheckpointStore());
            await first.StartAsync(CancellationToken.None);
            foreach (var c in first.Captures) incarnations[c.Name] = c.Incarnation;
            await first.DisposeAsync();
            Assert.Equal(2, incarnations.Count);

            // positions with receipts and without a safe position: lost before anything was looked at
            var store = new MemoryCheckpointStore();
            var positions = new[] { a, b }.Select(db => new Checkpoint(db, incarnations[db], default, default, default, DateTimeOffset.UtcNow, Receipt: "lost|1")).ToArray();
            await store.SaveAsync(positions, CancellationToken.None);
            var gaps = new Gaps();
            var sink = new LosingSink(() => TestServer.ExecAsync($"ALTER DATABASE [{b}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;"));
            var engine = Engine(a, b, sink, store, gaps);
            // the gaps of the take-over (reading from where the log begins also finds the table captured from some point on: a gap of its own); it holds
            // nothing of either: "lost every change of the stream that it had acknowledged"
            List<CaptureGap> Lost() => gaps.Recorded.Where(g => g.Reason.StartsWith("the destination (losing) lost", StringComparison.Ordinal)).ToList();
            await engine.StartAsync(CancellationToken.None);
            try
            {
                Assert.Equal([a], engine.Captures.Select(c => c.Name));
                Assert.Contains(engine.NotOpened, n => n.Database == b && n.Reason.Contains("single-user", StringComparison.Ordinal));
                var gap = Assert.Single(Lost());
                Assert.Equal((a, LogContinuity.Unknown), (gap.Database, gap.Continuity));
                Assert.Equal(positions[1], await store.LoadAsync(b, CancellationToken.None)); // nothing written for it
                var startingOver = (await store.LoadAsync(a, CancellationToken.None))!;
                Assert.Equal((gap.ResumedAt, Lsn.Zero, (string?)null), (startingOver.RestartLsn, startingOver.LastCommitLsn, startingOver.Receipt));

                await TestServer.ExecAsync($"ALTER DATABASE [{b}] SET MULTI_USER;");
                var sw = Stopwatch.StartNew();
                while (engine.Captures.All(c => c.Name != b) && sw.Elapsed < TimeSpan.FromSeconds(60)) await Task.Delay(100);
                // the names are random: both sides in one order
                Assert.Equal(new[] { a, b }.Order(StringComparer.Ordinal), engine.Captures.Select(c => c.Name).Order(StringComparer.Ordinal));
                Assert.Equal(new[] { a, b }.Order(StringComparer.Ordinal).Select(db => (db, LogContinuity.Unknown)),
                             Lost().Select(g => (g.Database, g.Continuity)).OrderBy(g => g.Database, StringComparer.Ordinal));
                Assert.DoesNotContain(engine.NotOpened, n => n.Database == b);
            }
            finally { await engine.DisposeAsync(); }
        }
        finally
        {
            await TestServer.DropDatabaseAsync(a);
            await TestServer.DropDatabaseAsync(b);
        }
    }
    /// <summary>
    /// The destination lost what it acknowledged of a database that has a safe position, and cannot tell how much (a sink without NewestChangesAsync): the
    /// engine goes back to the safe position and records a gap of unknown extent, since what it lost before the safe position, if anything, is not
    /// published again. Every gap recorded is counted in the process's totals (what logminer_gaps_total and the health line read), this one too. Written
    /// when the reconciliation (which added this gap) and the metrics (whose review found that gaps the engine records itself were not counted) were
    /// merged.
    /// </summary>
    [Fact]
    public async Task A_destination_that_cannot_tell_how_much_it_lost_is_a_gap_counted_in_the_totals()
    {
        var a = await TestServer.CreateDatabaseAsync(Ddl, "t");
        try
        {
            var first = Engine(a, a, new MemorySink(), new MemoryCheckpointStore());
            await first.StartAsync(CancellationToken.None);
            var incarnation = first.Captures.Single().Incarnation;
            await first.DisposeAsync();

            // a position with a receipt and a safe position (where the stream began: nothing acknowledged before it), lost
            var store = new MemoryCheckpointStore();
            await store.SaveAsync([new Checkpoint(a, incarnation, default, default, default, DateTimeOffset.UtcNow, Receipt: "lost|1", Safe: new SafePosition(default, default, default, false))],
                CancellationToken.None);
            var gaps = new Gaps();
            var engine = Engine(a, a, new LosingSink(() => Task.CompletedTask, tells: false), store, gaps);
            await engine.StartAsync(CancellationToken.None);
            try
            {
                var gap = Assert.Single(gaps.Recorded, g => g.Reason.StartsWith("the destination (losing) lost", StringComparison.Ordinal));
                Assert.Equal(LogContinuity.Unknown, gap.Continuity);
                Assert.Contains("cannot tell how much it lost", gap.Reason, StringComparison.Ordinal);
                // and every other gap recorded meanwhile (reading from where the log begins finds the table captured from some point on), each counted once
                var sw = Stopwatch.StartNew();
                while (engine.Totals.Gaps != gaps.Recorded.Count && sw.Elapsed < TimeSpan.FromSeconds(15)) await Task.Delay(100);
                Assert.Equal(gaps.Recorded.Count, engine.Totals.Gaps);
            }
            finally { await engine.DisposeAsync(); }
        }
        finally { await TestServer.DropDatabaseAsync(a); }
    }

    /// <summary>A destination whose memory sink holds what it is sent; asked about <paramref name="slowAbout"/> it takes <paramref name="takes"/> and then cannot
    /// be asked (JetStream: a stream that does not answer, or a permission of its look further back missing); <paramref name="receipts"/>: what it says of
    /// every receipt.</summary>
    private sealed class Asked(string? slowAbout = null, TimeSpan takes = default, ReceiptState receipts = ReceiptState.Present) : ISink
    {
        public readonly MemorySink Inner = new();
        private int _asked;
        public int SlowAsks => Volatile.Read(ref _asked);
        public string Name => "asked";
        public SinkHealth Health => Inner.Health;
        public Task StartAsync(CancellationToken ct) => Inner.StartAsync(ct);
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => Inner.SendAsync(messages, ct);
        public ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts2, CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyDictionary<string, ReceiptState>>(receipts2.ToDictionary(r => r.Key, _ => receipts, StringComparer.Ordinal));
        public async ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct)
        {
            var answers = new Dictionary<string, StreamHolding>(await Inner.NewestChangesAsync(streams, ct), StringComparer.Ordinal);
            if (slowAbout is not null && streams.ContainsKey(slowAbout))
            {
                Interlocked.Increment(ref _asked);
                await Task.Delay(takes, ct);
                answers[slowAbout] = new StreamHolding(null, Failure: "it did not say in time what it holds");
            }
            return answers;
        }
        public ValueTask DisposeAsync() => Inner.DisposeAsync();
    }

    /// <summary>
    /// A database the destination cannot be asked about now (each ask takes 6 s and fails) is held, and asked about again at every refresh, five seconds
    /// apart. Meanwhile a quiet database sends its heartbeats at their interval (one second). Found by a review: the refresh ran inside the housekeeping loop,
    /// which also schedules heartbeats, the sweep and the retry of faulted databases, so every refresh stopped them for as long as the ask took; and the
    /// next refresh was due as soon as one that took five seconds or more had ended. Heartbeats of quiet databases went stale (LogMinerHeartbeatsStale).
    /// </summary>
    [Fact]
    public async Task A_database_the_destination_is_slow_about_does_not_hold_up_the_heartbeats_of_the_others()
    {
        var (quiet, slow) = (await TestServer.CreateDatabaseAsync(Ddl, "t"), await TestServer.CreateDatabaseAsync(Ddl, "t"));
        try
        {
            var first = Engine(quiet, slow, new MemorySink(), new MemoryCheckpointStore());
            await first.StartAsync(CancellationToken.None);
            var incarnation = first.Captures.Single(c => c.Name == slow).Incarnation;
            await first.DisposeAsync();

            var store = new MemoryCheckpointStore();
            await store.SaveAsync([new Checkpoint(slow, incarnation, default, default, default, DateTimeOffset.UtcNow)], CancellationToken.None);
            var sink = new Asked(slow, TimeSpan.FromSeconds(6));
            var engine = new CaptureEngine(new CaptureOptions
            {
                ConnectionString = TestServer.ConnectionString(), DatabaseFilter = n => n == quiet || n == slow, Workers = 1, CheckpointInterval = TimeSpan.FromMilliseconds(100),
                ReleaseLog = false, SweepInterval = TimeSpan.FromHours(1), HoldCheckInterval = TimeSpan.FromHours(1), // read when its heartbeat is due, nothing else
                Settings = new CaptureSettings { StartPosition = StartPosition.Earliest, HeartbeatInterval = TimeSpan.FromSeconds(1) },
            }, new DmvPollSignal(TestServer.ConnectionString(), TimeSpan.FromMilliseconds(5)), new EventEncoder(new EncoderOptions { ServerName = "it" }), sink, store);
            await engine.StartAsync(CancellationToken.None);
            try
            {
                Assert.Equal([quiet], engine.Captures.Select(c => c.Name));
                Assert.Contains(engine.NotOpened, n => n.Database == slow);
                int Beats() => sink.Inner.Snapshot().Count(m => m.Kind == SinkMessageKind.Heartbeat && m.Database == quiet);
                var sw = Stopwatch.StartNew();
                while (Beats() == 0 && sw.Elapsed < TimeSpan.FromSeconds(15)) await Task.Delay(50);
                var (before, asked) = (Beats(), sink.SlowAsks);
                await Task.Delay(TimeSpan.FromSeconds(14));
                var (beats, asks) = (Beats() - before, sink.SlowAsks - asked);
                Assert.True(asks >= 1, $"the held database was asked about {asks} time(s) meanwhile"); // the case: refreshes that wait for it
                Assert.True(beats >= 10, $"{beats} heartbeat(s) of the quiet database in 14 s at an interval of 1 s, while the other was asked about {asks} time(s)");
            }
            finally { await engine.DisposeAsync(); }
        }
        finally
        {
            await TestServer.DropDatabaseAsync(quiet);
            await TestServer.DropDatabaseAsync(slow);
        }
    }

    /// <summary>
    /// The destination does not hold the message of a database's receipt any more and removes messages by itself, so it cannot tell whether it lost it
    /// (JetStream: a stream with work-queue retention or a limit per subject, which is not supported): the database goes on from its position, NOT COMPARED,
    /// although the destination holds a change of it that matches its log (compared with that, it did not go back). Found by a review: such a receipt was
    /// answered as one gone for an ordinary reason, and the database was not compared without a word, while docs/nats.md promised NOT COMPARED. The control:
    /// a receipt that is there, compared and nothing said.
    /// </summary>
    [Theory]
    [InlineData(ReceiptState.Present)]
    [InlineData(ReceiptState.NotChecked)]
    public async Task A_receipt_the_destination_cannot_check_leaves_the_database_not_compared(ReceiptState answer)
    {
        var a = await TestServer.CreateDatabaseAsync(Ddl, "t");
        try
        {
            // a first run publishes a change to the destination and saves its position
            var sink = new Asked(receipts: answer);
            var store = new MemoryCheckpointStore();
            var first = Engine(a, a, sink, store);
            await first.StartAsync(CancellationToken.None);
            await TestServer.ExecAsync($"INSERT [{a}].dbo.t VALUES (1, 1);");
            var sw = Stopwatch.StartNew();
            Checkpoint? saved = null;
            while ((sink.Inner.Snapshot().All(m => m.Kind != SinkMessageKind.Change) || (saved = await store.LoadAsync(a, CancellationToken.None)) is not { LastCommitLsn.IsZero: false })
                   && sw.Elapsed < TimeSpan.FromSeconds(60)) await Task.Delay(100);
            await first.DisposeAsync();
            saved = await store.LoadAsync(a, CancellationToken.None);
            Assert.True(saved is { LastCommitLsn.IsZero: false } && sink.Inner.Snapshot().Any(m => m.Kind == SinkMessageKind.Change), $"nothing published and saved: {saved?.Serialize()}");
            Assert.NotNull(saved);
            // with the receipt the destination gave (a memory sink gives none)
            await store.SaveAsync([saved with { Receipt = "js|T|1|1|x" }], CancellationToken.None);
            var gaps = new Gaps();
            var engine = Engine(a, a, sink, store, gaps);
            await engine.StartAsync(CancellationToken.None);
            try
            {
                Assert.Equal([a], engine.Captures.Select(c => c.Name));
                Assert.Equal(answer == ReceiptState.NotChecked ? [a] : [], engine.NotCompared);
                Assert.Empty(gaps.Recorded); // nothing gone back for: it goes on from its position
                Assert.Equal(saved.LastCommitLsn, (await store.LoadAsync(a, CancellationToken.None))!.LastCommitLsn);
            }
            finally { await engine.DisposeAsync(); }
        }
        finally { await TestServer.DropDatabaseAsync(a); }
    }

    /// <summary>
    /// The sink was switched (JetStream to Postgres): the new destination holds nothing of the database, and the receipt is the other one's. The receipts'
    /// check records the switch (a gap, a load) and writes the position anew; the database is not NOT COMPARED for that (the destination never acknowledged
    /// anything of it), and what it holds is compared at the next start. Found by a review's probe: the database stayed in logminer_databases_not_compared,
    /// and the health line warned, for the life of the process, "although it acknowledged messages of it".
    /// </summary>
    [Fact]
    public async Task A_database_switched_to_another_destination_is_not_left_not_compared()
    {
        var a = await TestServer.CreateDatabaseAsync(Ddl, "t");
        try
        {
            var first = Engine(a, a, new MemorySink(), new MemoryCheckpointStore());
            await first.StartAsync(CancellationToken.None);
            var incarnation = first.Captures.Single().Incarnation;
            await first.DisposeAsync();

            var store = new MemoryCheckpointStore();
            await store.SaveAsync([new Checkpoint(a, incarnation, default, default, default, DateTimeOffset.UtcNow, Receipt: "js|LOGMINER|1|2|x", Safe: new SafePosition(default, default, default, false))],
                CancellationToken.None);
            var gaps = new Gaps();
            var engine = Engine(a, a, new Asked(receipts: ReceiptState.OtherDestination), store, gaps);
            await engine.StartAsync(CancellationToken.None);
            try
            {
                Assert.Contains(gaps.Recorded, g => g.Reason.Contains("is not the one this database was published to", StringComparison.Ordinal));
                Assert.Equal([a], engine.Captures.Select(c => c.Name));
                Assert.Empty(engine.NotCompared);
            }
            finally { await engine.DisposeAsync(); }
        }
        finally { await TestServer.DropDatabaseAsync(a); }
    }
}
