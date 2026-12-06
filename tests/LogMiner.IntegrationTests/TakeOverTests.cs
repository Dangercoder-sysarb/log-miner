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
    /// server (it is asked after the databases were listed, before where their logs begin is read).</summary>
    private sealed class LosingSink(Func<Task> beforeFirstAnswer) : ISink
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
            // the gaps of the take-over (reading from where the log begins also finds the table captured from some point on: a gap of its own)
            List<CaptureGap> Lost() => gaps.Recorded.Where(g => g.Reason.Contains("lost what it had acknowledged", StringComparison.Ordinal)).ToList();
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
}
