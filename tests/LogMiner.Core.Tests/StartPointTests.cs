using LogMiner.Capture;
using LogMiner.Events;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Schema;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// Which tables a stream that begins at a start point counts as captured later (a NewTable gap, with a load). The first layouts of a run from a start
/// point give the stream its set of tables: compared with the start point of an Earliest start (SQL Server's oldest unreleased transaction, which may be
/// days old), every table enabled after it would be a gap and a load at the first start of every database. A later run compares with its position, so
/// a position read on from a start point is saved once its read caught up (or passed those layouts): a table enabled after it is captured later.
/// </summary>
public class StartPointTests
{
    private static Lsn L(uint block, ushort slot) => new(1, block, slot);

    private static TableLayout Table(int objectId, string name, long rowset) => new(5, "db", objectId, "dbo", name, rowset, DataCompression.None,
        [new ColumnLayout { ColumnId = 1, PartitionColumnId = 1, Name = "id", Type = SqlType.Int, MaxLength = 4, MaxInRowLength = 4, LeafOffset = 4, LeafNullBit = 1, KeyOrdinal = 1 }]);

    /// <summary>A log of records that capture nothing, and a catalog read as of <see cref="AsOf"/> (the engine reads log_end_lsn first: beyond the last record).</summary>
    private sealed class QuietLog : ILogSource
    {
        public List<Lsn> Records { get; } = [];
        public List<TableLayout> Tables { get; } = [];
        public Dictionary<int, IReadOnlyList<Lsn>> CaptureStarts { get; } = [];
        public List<RowsetMove> Moves { get; } = [];
        public Lsn AsOf { get; set; }

        public async IAsyncEnumerable<LogRecord> ReadAsync(DatabaseRef database, Lsn? start, int maxRows, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct, bool settled = false)
        {
            await Task.Yield();
            if (start is { } s && s < Records[0]) throw new LogTruncatedException(s, Records[0]);
            var n = 0;
            foreach (var lsn in Records.Where(r => start is null || r >= start))
            {
                if (n++ >= maxRows) yield break;
                yield return new LogRecord { Lsn = lsn, Operation = LogOperation.Other, Context = LogContext.Null, TransactionId = 0 };
            }
        }

        public Task VerifyAsync(DatabaseRef database, CancellationToken ct) => Task.CompletedTask;

        public Task<DatabaseSchema> LoadSchemaAsync(DatabaseRef database, Lsn? from, IReadOnlySet<long> unresolvedRowsets, CancellationToken ct) =>
            Task.FromResult(new DatabaseSchema(database.Id, database.Name, [.. Tables], AsOf, history: new LayoutHistory(default, new Dictionary<long, IReadOnlyList<LayoutVersion>>(), [.. Moves]),
                captureStarts: new Dictionary<int, IReadOnlyList<Lsn>>(CaptureStarts)));

        public Task<(LogContinuity Continuity, string Detail)> CheckContinuityAsync(DatabaseRef database, Checkpoint position, CancellationToken ct) =>
            Task.FromResult((LogContinuity.Unknown, "not held"));
    }

    private sealed class Gaps : IGapLog
    {
        public List<CaptureGap> Recorded { get; } = [];
        public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct) { Recorded.Add(gap); return Task.CompletedTask; }
    }

    private static readonly CaptureSettings Settings = new() { StartPosition = StartPosition.Earliest, MaxRowsPerRead = 100 };
    private static readonly EventEncoder Encoder = new(new EncoderOptions { ServerName = "test" });

    private static async Task PumpAsync(DatabaseCapture capture, QuietLog log, Gaps gaps)
    {
        await using var sink = new MemorySink();
        while (await capture.PumpAsync(log, Encoder, sink, Settings, CancellationToken.None, null, gaps)) { }
    }

    [Fact]
    public async Task The_first_layouts_from_an_Earliest_start_point_are_the_streams_tables()
    {
        var log = new QuietLog { AsOf = L(3, 1) };
        log.Records.AddRange([L(1, 1), L(1, 2), L(2, 1), L(2, 2)]);
        log.Tables.Add(Table(1, "t", 100));
        log.CaptureStarts[1] = [L(2, 1)]; // CDC enabled on it after the transaction SQL Server holds the log from
        var store = new MemoryCheckpointStore();
        var gaps = new Gaps();
        var capture = new DatabaseCapture(5, "db", "inc", null, StartPosition.Earliest, holdFrom: L(1, 2));
        await CheckpointCoordinator.SaveAsync([capture], store, CancellationToken.None);
        await PumpAsync(capture, log, gaps);
        Assert.Empty(gaps.Recorded);
        // a run that starts from the start point again (nothing was acknowledged): the same
        capture = new DatabaseCapture(5, "db", "inc", await store.LoadAsync("db", CancellationToken.None), StartPosition.Auto);
        await PumpAsync(capture, log, gaps);
        Assert.Empty(gaps.Recorded);
    }

    /// <summary>
    /// Unlike a table enabled after it, an ALTER TABLE ... SWITCH after an Earliest start point is a gap (with a load) at the first layouts: the start point
    /// promises every transaction from it on, and rows switched in or out are in none (rows inserted after it and switched out would stay at the destination
    /// with no delete). A table enabled later published nothing before its capture began, so that exemption hides nothing; this one would. Pinned by a review
    /// (it passes on the code as it was; before the start point was saved first, an Earliest start compared nothing at its first layouts and recorded none).
    /// </summary>
    [Fact]
    public async Task A_switch_after_an_Earliest_start_point_is_a_gap_at_the_first_layouts()
    {
        var log = new QuietLog { AsOf = L(3, 1) };
        log.Records.AddRange([L(1, 1), L(1, 2), L(2, 1), L(2, 2)]);
        log.Tables.Add(Table(1, "t", 100));
        log.CaptureStarts[1] = [L(1, 1)];
        log.Moves.Add(new RowsetMove(L(2, 1), 100, 2, 1));
        var store = new MemoryCheckpointStore();
        var gaps = new Gaps();
        var capture = new DatabaseCapture(5, "db", "inc", null, StartPosition.Earliest, holdFrom: L(1, 2));
        await CheckpointCoordinator.SaveAsync([capture], store, CancellationToken.None);
        await PumpAsync(capture, log, gaps);
        Assert.Equal(("dbo.t", LogContinuity.Switched), (Assert.Single(gaps.Recorded).Table, gaps.Recorded[0].Continuity));
    }

    [Theory]
    [InlineData(StartPosition.Latest)]
    [InlineData(StartPosition.Earliest)]
    public async Task A_table_captured_after_a_read_from_the_start_point_caught_up_is_captured_later(StartPosition start)
    {
        var log = new QuietLog { AsOf = L(3, 1) }; // beyond the last record, as log_end_lsn is
        log.Records.AddRange([L(1, 1), L(1, 2), L(2, 1), L(2, 2)]);
        log.Tables.Add(Table(1, "t", 100));
        log.CaptureStarts[1] = [L(1, 2)];
        var store = new MemoryCheckpointStore();
        var gaps = new Gaps();
        var capture = new DatabaseCapture(5, "db", "inc", null, start, holdFrom: start == StartPosition.Latest ? L(2, 3) : L(1, 2));
        await CheckpointCoordinator.SaveAsync([capture], store, CancellationToken.None);
        await PumpAsync(capture, log, gaps);
        await CheckpointCoordinator.SaveAsync([capture], store, CancellationToken.None);
        var position = (await store.LoadAsync("db", CancellationToken.None))!;
        Assert.True(position is { Settled: true, RestartLsn: var r } && r == L(2, 2), $"the read that caught up is saved: {position}");
        // while the miner is down a table is enabled (with rows that are in no change), and the log goes on
        log.Records.AddRange([L(3, 1), L(3, 2), L(4, 1)]);
        log.Tables.Add(Table(2, "late", 200));
        log.CaptureStarts[2] = [L(3, 2)];
        log.AsOf = L(5, 1);
        capture = new DatabaseCapture(5, "db", "inc", position, StartPosition.Auto);
        await PumpAsync(capture, log, gaps);
        Assert.Equal(("dbo.late", LogContinuity.NewTable), (Assert.Single(gaps.Recorded).Table, gaps.Recorded[0].Continuity));
    }
}
