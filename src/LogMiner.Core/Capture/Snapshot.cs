using LogMiner.Rows;
using LogMiner.Schema;

namespace LogMiner.Capture;

/// <summary>A chunk of current table rows read between two log positions (see <see cref="ISnapshotSource"/>).</summary>
public sealed class SnapshotChunk
{
    public required TableLayout Table { get; init; }
    /// <summary>Log end before the chunk was read.</summary>
    public required Lsn Low { get; init; }
    /// <summary>Log end after the chunk was read.</summary>
    public required Lsn High { get; init; }
    public required IReadOnlyList<RowImage> Rows { get; init; }
    /// <summary>Key values of the last row (resume point), null when the table is exhausted.</summary>
    public object?[]? LastKey { get; init; }
    /// <summary>Read under a shared lock on the table (<see cref="ISnapshotSource.ReadChunkAsync"/>).</summary>
    public bool Locked { get; init; }
}

/// <summary>Reads table rows in key order, bracketed by log positions.</summary>
public interface ISnapshotSource
{
    /// <summary>Reads up to <paramref name="chunkSize"/> rows with key greater than <paramref name="afterKey"/> (null = from the start),
    /// with locking read-committed semantics (each row is the latest committed version at the time it is read). With <paramref name="lockTable"/>, under a
    /// shared lock on the whole table, taken before the log end L is read and held until after H: no transaction that changed the table commits in
    /// [L, H), so nothing makes the chunk be read again (its writers wait for that reading).</summary>
    Task<SnapshotChunk> ReadChunkAsync(TableLayout table, object?[]? afterKey, int chunkSize, bool lockTable, CancellationToken ct);
}

/// <summary>
/// Historical load of one table, interleaved with the live stream ("watermark" chunking, as in Netflix DBLog):
/// <list type="number">
/// <item>Read a chunk between log positions L (before) and H (after).</item>
/// <item>While the stream processes transactions committed in [L, H), drop chunk rows whose key they touched - the stream
/// carries a newer image of those rows.</item>
/// <item>When the stream reaches H (the first transaction committed at or after H, or the end of the log), emit the remaining
/// rows as snapshot reads, in stream order.</item>
/// </list>
/// Why it is exact: a row read at time t reflects every commit that completed before t. A key with no commit in [L, H) has the
/// same value at H as when it was read; a key with a commit in [L, H) is superseded by that commit's event, which the stream
/// emits in commit order. Requires locking read committed (a version read under RCSI can lag a commit whose log record is
/// already written) and fully durable commits (delayed durability makes a commit visible before its log record is flushed).
/// No long transaction, and no table lock except for a chunk read again <see cref="MaxReadsAgain"/> times in a row (below); resumable by key; on any
/// fault the current chunk is simply re-read.
/// <para>One more reason to read a chunk again: a transaction in [L, H) brought a row onto a key and a row left that key later in it. Its changes cannot
/// say whether a row stays there (on a heap, two rows alike that exchange their keys publish what one row moved there and back publishes; a MERGE
/// that inserts a row alike the one it deletes, what an insert deleted again does), so a consumer whose copy lacked those rows (a first load, or a
/// gap's) could end without one: read again, the chunk's rows come after the changes. Where the key is the clustered index
/// (<see cref="TableLayout.KeyIsClustered"/>) only where it can matter, so that inserts and deletes of new keys never hold a load up: the key is among
/// the chunk's rows, or the transaction shows a key that is not the clustered index (a u that moves a row, or a second row arriving on a key before
/// one left it). Elsewhere for every such transaction: a scan in physical order may pass the place where a row comes onto a key before the
/// transaction and reach the place of the row that leaves after it, so a key the chunk lacks may have had a row all along (a review of 40ff5e8).</para>
/// <para>A table where such transactions commit during every reading would never get on: after <see cref="MaxReadsAgain"/> readings in a row the chunk is
/// read under a shared lock on the table (<see cref="LockNextRead"/>), which no change of the table commits through; a lock that cannot be had fails
/// the reading as any failure does, and after enough of them the load fails, loudly.</para>
/// </summary>
public sealed class TableSnapshot(TableLayout table, string snapshotId, int chunkSize)
{
    private readonly HashSet<string> _touched = new(StringComparer.Ordinal);
    private bool _unknownTouched;
    // keys a row came onto and a row left later in one transaction, of transactions that showed nothing of a key that is not the clustered index
    private readonly HashSet<string> _cameAndLeft = new(StringComparer.Ordinal);
    private bool _readAgain;
    // the transaction being observed: per key whether a row came onto it since one last left; such keys; whether it showed a nonclustered key
    private Lsn _transaction;
    private readonly Dictionary<string, bool> _came = new(StringComparer.Ordinal);
    private readonly HashSet<string> _transactionCameAndLeft = new(StringComparer.Ordinal);
    private bool _nonclustered;
    private SnapshotChunk? _pending;

    public TableLayout Table { get; private set; } = table;
    public string SnapshotId { get; } = snapshotId;
    public int ChunkSize { get; } = chunkSize > 0 ? chunkSize : throw new ArgumentOutOfRangeException(nameof(chunkSize), chunkSize, "a chunk has at least one row");
    public object?[]? NextAfterKey { get; private set; }
    public bool Done { get; private set; }
    public long RowsEmitted { get; private set; }
    public int Chunks { get; private set; }
    /// <summary>True when the load gave up (see <see cref="Error"/>); <see cref="Done"/> is then also true.</summary>
    public bool Failed { get; private set; }
    /// <summary>The last chunk read failure.</summary>
    public string? Error { get; private set; }
    public int ConsecutiveFailures { get; private set; }
    /// <summary>A failed chunk read is retried after this delay, doubling per consecutive failure (up to 30 s).</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(1);
    /// <summary>Consecutive chunk read failures after which the load fails (instead of retrying forever).</summary>
    public int MaxConsecutiveFailures { get; init; } = 5;
    /// <summary>The same for what the server reports (a lock, a deadlock, a database being maintained): about half an hour.</summary>
    public int MaxConsecutiveServerFailures { get; init; } = 60;
    internal DateTimeOffset RetryAt { get; private set; }
    private int _chunkSeq;

    /// <summary>Readings of a chunk this load discarded to read the chunk again (<see cref="ReadAgainReason"/>).</summary>
    public long ReadsAgain { get; private set; }
    /// <summary>Readings of the pending chunk discarded in a row: since a chunk was last acknowledged.</summary>
    public int ReadsAgainInARow { get; private set; }
    /// <summary>Why the last reading was discarded.</summary>
    public string? LastReadAgain { get; private set; }
    /// <summary>Chunks this load read under a shared lock on the table.</summary>
    public long LockedReads { get; private set; }
    /// <summary>Readings of a chunk discarded in a row after which it is read under a shared lock on the table. The first is read again at once, the
    /// next after <see cref="RetryDelay"/> (doubling), then locked.</summary>
    public int MaxReadsAgain { get; init; } = 3;
    /// <summary>The next reading takes a shared lock on the table.</summary>
    internal bool LockNextRead => ReadsAgainInARow >= MaxReadsAgain;
    /// <summary>The log said that a chunk of this load is read under the table's lock (once per load and table).</summary>
    internal bool LockNoted { get; set; }
    /// <summary>When the log last said that a chunk of this load is read again, and how many readings it did not say since.</summary>
    internal long ReadAgainNotedAt { get; set; }
    internal int ReadAgainUnnoted { get; set; }

    internal SnapshotChunk? Pending => _pending;
    /// <summary>Unique id of the pending chunk (part of the snapshot rows' message ids).</summary>
    internal int ChunkSeq => _chunkSeq;
    private readonly string _attempt = Guid.NewGuid().ToString("N")[..16];
    /// <summary>Unique to the pending chunk's reading, over restarts and other loads of the same table.</summary>
    internal string ReadId => $"{_attempt}.{_chunkSeq}";
    /// <summary>Of this attempt's markers.</summary>
    internal string AttemptId => _attempt;
    /// <summary>The marker before its first row was acknowledged.</summary>
    internal bool Begun { get; set; }

    /// <summary>Begins tracking a freshly read chunk; null discards a pending chunk (it is re-read after a fault).</summary>
    internal void Start(SnapshotChunk? chunk)
    {
        _pending = chunk;
        _touched.Clear();
        _unknownTouched = false;
        EndTransaction();
        _transaction = default;
        _cameAndLeft.Clear();
        _readAgain = false;
        if (chunk is not null)
        {
            Table = chunk.Table;
            _chunkSeq++;
            ConsecutiveFailures = 0;
            if (chunk.Locked) LockedReads++;
        }
    }

    /// <summary>The pending chunk's reading cannot be used (<see cref="ReadAgainReason"/>): it is discarded and read again, at once the first time, then
    /// after a pause that doubles, and after <see cref="MaxReadsAgain"/> in a row under a shared lock on the table.</summary>
    internal void ReadAgain(string reason, DateTimeOffset now)
    {
        Start(null);
        ReadsAgain++;
        ReadsAgainInARow++;
        LastReadAgain = reason;
        if (ReadsAgainInARow >= 2 && !LockNextRead)
            RetryAt = now + TimeSpan.FromMilliseconds(Math.Min(RetryDelay.TotalMilliseconds * Math.Pow(2, ReadsAgainInARow - 2), 30_000));
    }

    /// <summary>The capture went back to its checkpoint (a fault): the pending chunk is read again, without the table's lock the first time. Before, the
    /// readings discarded in a row survived the fault, and every retry while the destination was down read the chunk under the lock, holding the
    /// table's writers up each time for a chunk nothing acknowledged (a review). If that reading is discarded too, the next one locks again.</summary>
    internal void AfterFault()
    {
        Start(null);
        if (ReadsAgainInARow >= MaxReadsAgain) ReadsAgainInARow = MaxReadsAgain - 1;
    }

    /// <summary>A chunk read failed (lock timeout, table dropped, ...): retry later, or give up after too many in a row.</summary>
    internal void ChunkFailed(Exception ex, DateTimeOffset now)
    {
        ConsecutiveFailures++;
        Error = $"{ex.GetType().Name}: {ex.Message}";
        if (ConsecutiveFailures >= (ex is System.Data.Common.DbException ? MaxConsecutiveServerFailures : MaxConsecutiveFailures)) { Failed = true; Done = true; return; }
        var delay = RetryDelay.TotalMilliseconds * Math.Pow(2, ConsecutiveFailures - 1);
        RetryAt = now + TimeSpan.FromMilliseconds(Math.Min(delay, 30_000));
    }

    /// <summary>The load cannot continue (e.g. its database was removed).</summary>
    public void Abandon(string reason)
    {
        if (Done) return;
        Error = reason;
        Failed = true;
        Done = true;
    }

    /// <summary>Called for every change the stream emits before H, in order: records keys committed inside [L, H).</summary>
    internal void Observe(Lsn commitLsn, TableLayout table, RowImage? before, RowImage? after)
    {
        if (_pending is null || table.ObjectId != Table.ObjectId || commitLsn < _pending.Low || commitLsn >= _pending.High) return;
        string? from = null, to = null;
        if (before is not null && (from = KeyOf(before)) is not null) _touched.Add(from);
        if (after is not null && (to = KeyOf(after)) is not null) _touched.Add(to);
        // some row of the chunk may have changed, and it cannot be told which
        if ((before is not null && from is null) || (after is not null && to is null)) { _unknownTouched = true; return; }
        if (commitLsn != _transaction)
        {
            EndTransaction();
            _transaction = commitLsn;
        }
        var moves = before is not null && after is not null && from != to;
        if (moves) _nonclustered = true;
        if (from is not null && (after is null || moves))
        {
            // a row leaves the key: one came onto it earlier in this transaction
            if (_came.GetValueOrDefault(from)) _transactionCameAndLeft.Add(from);
            _came[from] = false;
        }
        if (to is not null && (before is null || moves))
        {
            // a row comes onto the key: a second one before a row left it is a heap's (or a table clustered on other columns)
            if (_came.GetValueOrDefault(to)) _nonclustered = true;
            _came[to] = true;
        }
    }

    private void EndTransaction()
    {
        if (_transactionCameAndLeft.Count > 0)
        {
            if (_nonclustered) _readAgain = true;
            else _cameAndLeft.UnionWith(_transactionCameAndLeft);
        }
        _came.Clear();
        _transactionCameAndLeft.Clear();
        _nonclustered = false;
    }

    /// <summary>The pending chunk cannot be used: read it again.</summary>
    internal bool MustReadAgain => ReadAgainReason is not null;

    /// <summary>Why the pending chunk cannot be used, or null. Where the key is not the clustered index every transaction that brought a row onto a key
    /// and took one away counts, whatever the chunk read: a scan in physical order meets the row that comes and the row that leaves at two places, and
    /// may meet neither (a review of 40ff5e8; measured on the lab, LoadReadAgainTests: a MERGE that inserts a row alike the one it deletes, on a heap,
    /// left the chunk without the key, and a copy without the row).</summary>
    internal string? ReadAgainReason
    {
        get
        {
            EndTransaction();
            if (_unknownTouched) return "a change committed while it was read has a key that is not known";
            if (_readAgain || (_cameAndLeft.Count > 0 && (_pending is not { Table.KeyIsClustered: true } chunk || chunk.Rows.Any(r => KeyOf(r) is { } key && _cameAndLeft.Contains(key)))))
                return "a transaction committed while it was read brought a row onto a key and a row left that key";
            return null;
        }
    }

    /// <summary>Rows that survive (no commit to their key in [L, H)). Progress is NOT advanced here: only
    /// <see cref="Acknowledge"/> (after the sink acknowledged the rows) moves the resume key, so a failed send re-reads the chunk.</summary>
    internal (IReadOnlyList<RowImage> Rows, object?[]? LastKey, bool IsLast) Complete()
    {
        var chunk = _pending ?? throw new InvalidOperationException("no pending chunk");
        var rows = chunk.Rows.Where(r => KeyOf(r) is not { } key || !_touched.Contains(key)).ToList();
        _pending = null;
        return (rows, chunk.LastKey, chunk.LastKey is null || chunk.Rows.Count < ChunkSize);
    }

    internal void Acknowledge(object?[]? lastKey, bool isLast, int rowCount)
    {
        Chunks++;
        ReadsAgainInARow = 0;
        RowsEmitted += rowCount;
        NextAfterKey = lastKey;
        if (isLast) Done = true;
    }

    /// <summary>Equal exactly when every key value is: no two different keys look the same (fractions of a second, separators within strings,
    /// null and empty). Null when a key value is not known.</summary>
    internal static string? KeyOf(RowImage row)
    {
        var sb = new System.Text.StringBuilder();
        var ic = System.Globalization.CultureInfo.InvariantCulture;
        foreach (var k in row.Layout.Key)
        {
            var part = row.Values[row.Layout.VisibleIndex[k.ColumnId]] switch
            {
                null => "n",
                Unavailable => null,
                string s => "s" + s,
                RawText r => "r" + Convert.ToHexString(r.Bytes),
                byte[] b => "b" + Convert.ToHexString(b),
                DateTime d => "t" + d.Ticks.ToString(ic),
                DateTimeOffset d => "o" + d.Ticks.ToString(ic) + "/" + d.Offset.Ticks.ToString(ic),
                DateOnly d => "d" + d.DayNumber.ToString(ic),
                TimeSpan s => "i" + s.Ticks.ToString(ic),
                double d => "f" + BitConverter.DoubleToInt64Bits(d).ToString(ic),
                float f => "e" + BitConverter.SingleToInt32Bits(f).ToString(ic),
                IFormattable f => "v" + f.ToString(null, ic),
                var other => "x" + other,
            };
            if (part is null) return null;
            sb.Append(part.Length.ToString(ic)).Append(':').Append(part);
        }
        return sb.ToString();
    }
}
