using LogMiner.Events;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Rows;
using LogMiner.Schema;
using LogMiner.Sinks;
using LogMiner.Transactions;

namespace LogMiner.Capture;

public enum CaptureState { Idle, Running, Faulted }

/// <summary>
/// What the captures of one engine published, failed and recorded, counted where it happens. A capture that ends (its database was dropped, renamed or
/// restored) takes its own counts with it; these stay, so what is counted here never goes back. The engine counts here the gaps it records itself, too.
/// </summary>
public sealed class CaptureTotals
{
    private long _events, _gaps, _heartbeats, _heartbeatFailures, _chunksReadAgain, _chunksReadLocked;
    public long EventsPublished => Interlocked.Read(ref _events);
    /// <summary>Chunks of historical loads whose reading was discarded to read them again (<see cref="TableSnapshot.ReadAgain"/>).</summary>
    public long ChunksReadAgain => Interlocked.Read(ref _chunksReadAgain);
    /// <summary>Chunks of historical loads read under a shared lock on their table, after readings discarded in a row.</summary>
    public long ChunksReadLocked => Interlocked.Read(ref _chunksReadLocked);
    internal void ChunkReadAgain() => Interlocked.Increment(ref _chunksReadAgain);
    internal void ChunkReadLocked() => Interlocked.Increment(ref _chunksReadLocked);
    /// <summary>Gaps recorded (each durably, before its stream went on).</summary>
    public long Gaps => Interlocked.Read(ref _gaps);
    public long HeartbeatsSent => Interlocked.Read(ref _heartbeats);
    public long HeartbeatFailures => Interlocked.Read(ref _heartbeatFailures);
    internal void Published(long events) => Interlocked.Add(ref _events, events);
    /// <summary>A gap was recorded: by a capture, or by the engine (a restored database, a destination that lost what it acknowledged).</summary>
    public void GapRecorded() => Interlocked.Increment(ref _gaps);
    internal void Heartbeat(bool sent) => Interlocked.Increment(ref sent ? ref _heartbeats : ref _heartbeatFailures);
}

/// <summary>
/// Capture state of one database. Pumped by at most one worker at a time.
/// <para>Correctness rests on three rules, all exercised by the pipeline model test:</para>
/// <list type="number">
/// <item>Transactions are published in commit order and acknowledged in that order (an acknowledged prefix).</item>
/// <item>A checkpoint's restart LSN is at or before the first record of every transaction that is open or not yet
/// acknowledged, so re-reading from it rebuilds them completely; its commit LSN only covers acknowledged transactions.</item>
/// <item>Any failure (decode, sink, source) resets the stream to its last <i>durable</i> checkpoint - never forward.</item>
/// <item>A transaction is only published when every replicated record SQL Server counted at its commit was received. One that is not is read
/// again from its beginning; if that is gone, it is recorded as a gap; anything else stops the stream. No replicated commit is passed over.</item>
/// </list>
/// <para>The newest acknowledged transaction is not released: it is the bookmark that proves, after a truncation, that nobody else
/// released log beyond the checkpoint (<see cref="Checkpoint.Held"/>).</para>
/// </summary>
public sealed class DatabaseCapture
{
    /// <summary>A committed transaction (or a snapshot chunk) whose events are built and not yet acknowledged.</summary>
    private sealed record Ready(Lsn Begin, Lsn Commit, List<ChangeEvent> Events, bool IsSnapshot = false, Action? OnAcknowledged = null, TableSnapshot? Marker = null);
    private sealed class UnknownRowsetException(long rowsetId, Lsn lsn) : Exception($"rowset {rowsetId} at {lsn}")
    {
        public long RowsetId { get; } = rowsetId;
    }
    /// <summary>Records of the transaction are missing although the log should still have them: read it from its beginning.</summary>
    private sealed class IncompleteTransactionException(CommittedTransaction txn) : Exception($"{txn.RecordsSeen} of {txn.RecordsLogged} records of the transaction at {txn.CommitLsn}")
    {
        public CommittedTransaction Transaction { get; } = txn;
    }

    private readonly Lock _gate = new();
    private readonly List<Ready> _ready = [];
    /// <summary>Committed, being turned into events (which may take a catalog read): neither open any more nor ready yet.</summary>
    private readonly List<CommittedTransaction> _preparing = [];
    private Lsn _rereadFor;
    /// <summary>What was acknowledged when a transaction turned out not to be publishable: the retries start there, not before it.</summary>
    private Checkpoint? _progress;
    private readonly Queue<TableSnapshot> _snapshots = new();
    private TableSnapshot? _snapshot;
    private readonly StartPosition _start;
    private TransactionAssembler _assembler = NewAssembler();
    private DatabaseSchema? _schema;
    private bool _schemaStale = true;
    private Lsn? _scanFrom;
    private Lsn _lastLsn;
    private Lsn _skipThrough;
    private bool _silent;
    private Lsn _ackedCommit, _ackedBegin;
    /// <summary>The transaction acknowledged before the newest one (<see cref="_ackedCommit"/>), when there is one since the capture began or was rewound: what
    /// a durable position beyond it may release, when it is later than the durable position before (<see cref="MarkDurable"/>).</summary>
    private (Lsn Begin, Lsn Commit)? _ackedBefore;
    private bool _held;
    private readonly Lsn _holdFrom;
    private Lsn _fullRelease;
    /// <summary>Where reading went on after a truncation: a transaction that began before it may have lost records and is never published in part.</summary>
    private Lsn _resumedAt;
    /// <summary>The truncation at <see cref="_resumedAt"/> was recorded as a gap (transactions cut by it are part of that gap).</summary>
    private bool _resumedInGap;
    private bool _caughtUp;
    private IGapLog? _gapLog;
    private GapPolicy _onGap;
    private (Lsn Begin, Lsn Commit)? _releasable;
    private Checkpoint? _durable;
    /// <summary>
    /// Where a start without a position begins (a <see cref="StartPosition.Latest"/> one went live, an Earliest one is held by SQL Server). Nothing is
    /// published until it is durable: the start point of a "Latest" stream depends on when the catch-up ended, so a crash before it is saved would pick a
    /// different one - a gap after events already delivered, or older history delivered after newer events; and a run that ends or faults after it
    /// published something must read again from where it began, so that log which is gone since is noticed.
    /// </summary>
    private Checkpoint? _baseline;
    /// <summary>Where the first layouts of a run from a start point were read: they gave the stream its set of tables (zero: not such a run).</summary>
    private Lsn _tablesSetAt;

    private int _queued;
    private volatile bool _dirty = true;

    /// <summary>Scheduler state: new log activity was reported since the last pump started.</summary>
    public bool Dirty { get => _dirty; set => _dirty = value; }
    /// <summary>Scheduler state: marks the capture as queued; false when it already was.</summary>
    public bool TryMarkQueued()
    {
        if (Interlocked.CompareExchange(ref _queued, 1, 0) != 0) return false;
        QueuedAt = System.Diagnostics.Stopwatch.GetTimestamp();
        return true;
    }
    /// <summary>When the capture was last queued (Stopwatch timestamp), for queue-wait metrics.</summary>
    public long QueuedAt { get; private set; }
    /// <summary>When the pump that is running started (Stopwatch timestamp).</summary>
    public long PumpStarted { get; set; }
    public void ClearQueued() => Volatile.Write(ref _queued, 0);

    private bool _scanSettled; // _scanFrom ended a read that reached the end of the log on disk
    private Lsn _settledAt;
    private Lsn _bell; // the newest log block known to have been written
    private bool _written; // something was written, which block is not known
    private bool _unhardened;
    private int _bellRetries;
    internal const int MaxBellRetries = 40;
    /// <summary>Pushed blocks that could not be read for as long as it was tried (they are found by the audit, or by the sweep).</summary>
    public long BellsGivenUp { get; private set; }
    /// <summary>A log block was written (which one, if it is known): the next pump is expected to read it.</summary>
    public void Ring(Lsn block)
    {
        lock (_gate)
        {
            if (block > _bell) _bell = block;
            else if (block.IsZero) _written = true;
        }
    }

    /// <summary>
    /// After a pump: null when it reached the newest block that was pushed, otherwise when to try again: log is only read when it is on disk. The
    /// push may come before that (SQL Server on Linux announces a write before it is flushed: measured, 4 reads too early per flush, 8 % of them by
    /// more than 63 ms), and the poll notices a write when it is <i>issued</i>. Nobody else asks for the change before the next one or the sweep,
    /// so it is tried for as long as a disk may reasonably take (8 s). Then it is given up: a pump may have good reasons not to read (held for its
    /// start point).
    /// </summary>
    public TimeSpan? RetryForBell()
    {
        lock (_gate)
        {
            var issued = _written && _unhardened;
            var ahead = !_bell.IsZero && _lastLsn < _bell;
            if (!issued && !ahead || _bellRetries >= MaxBellRetries)
            {
                if (_bellRetries >= MaxBellRetries) (_bell, BellsGivenUp) = (default, BellsGivenUp + 1);
                _bellRetries = 0;
                _written = false;
                return null;
            }
            return TimeSpan.FromMilliseconds(Math.Min(250, 1 << Math.Min(8, _bellRetries++)));
        }
    }

    /// <param name="databaseId">Database id.</param>
    /// <param name="name">Database name.</param>
    /// <param name="incarnation">Identity of the database's history.</param>
    /// <param name="checkpoint">Durable position, if any. Of the same incarnation, it brings the stream's generation (<see cref="Incarnations"/>).</param>
    /// <param name="start">Where to start without a position.</param>
    /// <param name="holdFrom">Without a position: from where on SQL Server holds the log for the stream (the end of the log for a Latest start; for an Earliest
    /// one its oldest unreleased replicated transaction, or the end): transactions that began before this may have been released by someone else earlier.
    /// Given, it is the start point, saved before anything is published; not given (zero), an Earliest start publishes from wherever the log begins and
    /// promises nothing that outlives the capture before its first position is saved.</param>
    public DatabaseCapture(int databaseId, string name, string incarnation, Checkpoint? checkpoint, StartPosition start, Lsn holdFrom = default)
    {
        _start = start;
        _holdFrom = holdFrom;
        if (checkpoint is not null && !Incarnations.SameDatabase(checkpoint.Incarnation, incarnation))
        {
            DiscardedCheckpoint = checkpoint; // restored / re-created database: its LSNs belong to another history
            checkpoint = null;
        }
        // the durable position says under which generation the stream is published: never under one that is not durable
        Database = new DatabaseRef(databaseId, name, checkpoint?.Incarnation ?? incarnation);
        _durable = checkpoint;
        // a position from before there were receipts: what is published from here on can be published again from here
        _safe = checkpoint?.Safe ?? (checkpoint is { Receipt: null } c ? new SafePosition(c.RestartLsn, c.LastCommitLsn, c.LastBeginLsn, c.Held) : null);
        // Where SQL Server holds the log from is known: that is the start point (for Latest, not wherever a catch-up happens to end), and nothing is published
        // before it is durable. A run that ends or faults after it published something then reads again from there, and a log that no longer reaches back to
        // it is a truncation like any other. An Earliest start used to publish at once, from wherever the log began: a fault before its first position was
        // saved went back to wherever the log began by then, a new process to wherever SQL Server said then, and a delete that somebody else released and
        // that was backed up meanwhile was lost without a gap, behind its insert that the destination had (found with the pipeline model, shown on the lab).
        // Its start point is SQL Server's oldest unreleased transaction: an ordinary log backup never truncates beyond it (measured: after eight backups the
        // log began at that very record), while the record a read without a position begins with is gone after the first. What committed before it was
        // released already and is not published (it was, while the log still had it).
        if (checkpoint is null && !holdFrom.IsZero)
            _baseline = new Checkpoint(name, incarnation, default, holdFrom.Slot > 0 ? new Lsn(holdFrom.Vlf, holdFrom.Block, (ushort)(holdFrom.Slot - 1)) : holdFrom, default, DateTimeOffset.UtcNow);
        ResetToCheckpoint();
    }

    public DatabaseRef Database { get; }
    public int DatabaseId => Database.Id;
    public string Name => Database.Name;
    public string Incarnation => Database.Incarnation;
    /// <summary>Where what this capture publishes, fails and records is counted besides its own numbers (those end with it).</summary>
    public CaptureTotals? Totals { get; init; }
    /// <summary>The database was renamed, dropped, taken offline or restored: this capture is over, a new one starts from the durable state.</summary>
    public bool Superseded { get; private set; }
    /// <summary>A stored checkpoint that was ignored because it belongs to another incarnation of the database.</summary>
    public Checkpoint? DiscardedCheckpoint { get; }
    public CaptureState State { get; private set; }
    public string? Fault { get; private set; }
    public int ConsecutiveFaults { get; private set; }
    public DateTimeOffset RetryAt { get; private set; }
    public long EventsPublished { get; private set; }
    public long TransactionsPublished { get; private set; }
    public long RecordsRead { get; private set; }
    public long SchemaLoads { get; private set; }
    /// <summary>User tables of this database that are not CDC-enabled (not captured), from the last schema load.</summary>
    public IReadOnlyList<string> UntrackedTables => _schema?.UntrackedTables ?? [];
    /// <summary>Rows the last pump read from the source (including progress markers).</summary>
    public int LastPumpRows { get; private set; }
    /// <summary>Replicated records of tables that are someone else's (transactional replication); never of captured tables.</summary>
    public long SkippedForeignRecords { get; private set; }
    public DateTime? LastCommitTime { get; private set; }
    public DateTimeOffset LastPublishedAt { get; private set; }
    // the newest acknowledged batch's lag and when (UTC ticks), read from other threads: two numbers, nothing allocated on the way of a batch (a reading may
    // pair one batch's lag with the next one's time, which a metric does not mind)
    private long _publishLagTicks = -1, _publishedAtTicks;
    /// <summary>How long after its newest commit the newest acknowledged batch of changes was acknowledged (never below zero; null: none yet).</summary>
    public TimeSpan? PublishLag => Volatile.Read(ref _publishLagTicks) is var ticks and >= 0 ? TimeSpan.FromTicks(ticks) : null;
    /// <summary>When that batch was acknowledged.</summary>
    public DateTimeOffset? PublishLagAt => Volatile.Read(ref _publishLagTicks) < 0 ? null : new DateTimeOffset(Volatile.Read(ref _publishedAtTicks), TimeSpan.Zero);
    /// <summary>When this capture began (a database that has not sent a heartbeat for a while since is stale).</summary>
    public DateTimeOffset Started { get; } = DateTimeOffset.UtcNow;
    /// <summary>Heartbeats the destination acknowledged (none of them is an event).</summary>
    public long HeartbeatsSent { get { lock (_gate) return _heartbeatsSent; } }
    /// <summary>Heartbeats that failed. The stream does not fault for them: the data before each was acknowledged already.</summary>
    public long HeartbeatFailures { get { lock (_gate) return _heartbeatFailures; } }
    /// <summary>When the newest heartbeat was acknowledged.</summary>
    public DateTimeOffset? LastHeartbeatAt { get { lock (_gate) return _lastHeartbeatAt; } }
    /// <summary>Why the newest heartbeat that failed failed, and when.</summary>
    public string? HeartbeatError { get { lock (_gate) return _heartbeatError; } }
    public DateTimeOffset? HeartbeatErrorAt { get { lock (_gate) return _heartbeatErrorAt; } }
    // what became of the heartbeats: counted when the outcome comes, which is after the pump that sent one (it does not wait for it)
    private long _heartbeatsSent, _heartbeatFailures;
    private DateTimeOffset? _lastHeartbeatAt, _heartbeatErrorAt;
    private string? _heartbeatError;
    /// <summary>The heartbeat that was handed to the sink and is not answered yet: at most one per database.</summary>
    private Task? _heartbeat;
    private long? _heartbeatTried; // timestamp of the clock of heartbeats
    private long _heartbeatSentAt;
    /// <summary>The commit of the newest change the destination acknowledged (zero: none since the capture began).</summary>
    private Lsn _publishedCommit;
    public Lsn LastLsn { get { lock (_gate) return _lastLsn; } }
    public int OpenTransactions { get { lock (_gate) return _assembler.OpenTransactions; } }
    public long BufferedBytes { get { lock (_gate) return _assembler.BufferedBytes; } }
    public Lsn AcknowledgedCommit { get { lock (_gate) return _ackedCommit; } }
    /// <summary>False only during the initial catch-up of <see cref="StartPosition.Latest"/>, while existing log is skipped.</summary>
    public bool Live => !_silent;
    /// <summary>A start without a position holds publishing until its start point is durable (the next checkpoint).</summary>
    public bool HoldingForBaseline { get { lock (_gate) return _durable is null && _baseline is not null; } }

    /// <summary>A pump would send a heartbeat now, if it caught up: the engine pumps such a database whether its log was written or not. Not while the one
    /// before is unanswered (it would be pumped at every tick of the engine for nothing).</summary>
    public bool HeartbeatDue(CaptureSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        if (settings.HeartbeatInterval <= TimeSpan.Zero) return false;
        lock (_gate) return !Superseded && State != CaptureState.Faulted && !(_durable is null && _baseline is not null) && _heartbeat is not { IsCompleted: false } && IntervalPassed(settings);
    }

    /// <summary>Since the last heartbeat that was tried, so that a destination that refuses them is not asked at every pump. Caller holds _gate.</summary>
    private bool IntervalPassed(CaptureSettings settings) => _heartbeatTried is not { } tried || settings.Time.GetElapsedTime(tried) >= settings.HeartbeatInterval;

    private Lsn _releasedThrough;
    /// <summary>The newest transaction released (sp_repldone); what waited up to it does not wait any more.</summary>
    public Lsn ReleasedThrough
    {
        get => _releasedThrough;
        internal set
        {
            lock (_gate)
            {
                _releasedThrough = value;
                _unreleased.RemoveAll(u => u.Commit <= value);
            }
        }
    }

    internal const int MaxUnreleased = 64;
    /// <summary>
    /// What became releasable (acknowledged, durable, behind the bookmark) and is not released yet, with when it became so (the coordinator's clock, which
    /// only goes forward): the release lag is measured from the first. At most <see cref="MaxUnreleased"/>: when more wait, the newest takes the place of the
    /// last and keeps its time, so the first is never forgotten and the lag is never shorter than it is.
    /// </summary>
    private readonly List<(Lsn Commit, DateTimeOffset Since)> _unreleased = [];

    /// <summary>How long the oldest of what is releasable and not released has waited (null: nothing waits). Normally up to about two release intervals
    /// (one look makes a position safe, the next releases what lies behind it); longer while releasing is withheld or fails.</summary>
    public TimeSpan? ReleaseLag(DateTimeOffset now)
    {
        lock (_gate) return Superseded || _unreleased.Count == 0 ? null : now - _unreleased[0].Since;
    }

    /// <summary>Caller holds _gate.</summary>
    private void WaitsForRelease(Lsn commit, DateTimeOffset now)
    {
        if (commit <= _releasedThrough || (_unreleased.Count > 0 && _unreleased[^1].Commit >= commit)) return;
        if (_unreleased.Count < MaxUnreleased) _unreleased.Add((commit, now));
        else _unreleased[^1] = (commit, _unreleased[^1].Since);
    }
    public DateTimeOffset ReleasedAt { get; internal set; }
    /// <summary>After a release that failed.</summary>
    internal DateTimeOffset ReleaseRetryAt { get; set; }

    private SafePosition? _safe;
    private (Checkpoint Durable, (Lsn Begin, Lsn Commit)? Release)? _look;
    private (Lsn Begin, Lsn Commit)? _pendingRelease;

    /// <summary>Whether there is anything to look at (see <see cref="Look"/>) that was not looked at twice already.</summary>
    internal bool NeedsLook
    {
        get
        {
            lock (_gate)
                return !Superseded && _durable is { } d && !d.LastCommitLsn.IsZero && (_look is not { } l || l.Durable.LastCommitLsn != d.LastCommitLsn || l.Durable.Held != d.Held || l.Release != _releasable
                    || _safe is null || _safe.CommitLsn != d.LastCommitLsn || _safe.Held != d.Held);
        }
    }

    /// <summary>
    /// Called once per release interval, when the destination was seen to have what it acknowledged. The position that was durable at the last look is an
    /// interval old now, longer than the destination may take to have what it acknowledges on disk: it becomes the safe position. What was
    /// releasable then lies behind it, and is released as soon as that is durable itself - never before: until then the safe position that is
    /// stored may be the very transaction.
    /// </summary>
    internal void Look(DateTimeOffset now)
    {
        lock (_gate)
        {
            ReleasedAt = now;
            if (_durable is not { } durable) return;
            if (_look is { } last)
            {
                _safe = new SafePosition(last.Durable.RestartLsn, last.Durable.LastCommitLsn, last.Durable.LastBeginLsn, last.Durable.Held);
                _pendingRelease = last.Release;
            }
            _look = (durable, _releasable);
        }
    }

    /// <summary>What may be released now.</summary>
    internal (Lsn Begin, Lsn Commit)? ReleaseDue
    {
        get
        {
            lock (_gate)
                return !Superseded && _pendingRelease is { } r && r.Commit > ReleasedThrough && _durable?.Safe is { } s && (s.CommitLsn > r.Commit || (!s.Held && s.CommitLsn == r.Commit)) ? r : null;
        }
    }
    /// <summary>Transaction up to which the log may be released: acknowledged, behind a durable checkpoint, and (normally) not the newest.</summary>
    public (Lsn Begin, Lsn Commit)? Releasable { get { lock (_gate) return Superseded ? null : _releasable; } }
    /// <summary>Gaps detected since the capture started (each is recorded durably before the stream goes on).</summary>
    public int Gaps { get; private set; }
    private readonly System.Collections.Concurrent.ConcurrentQueue<CaptureGap> _unreported = new();
    private readonly System.Collections.Concurrent.ConcurrentQueue<string> _notices = new();
    private Lsn _switchesThrough;
    /// <summary>The next thing consumers have to know that is not in the stream (and was not reported yet).</summary>
    public bool TryTakeNotice([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out string? notice) => _notices.TryDequeue(out notice);
    /// <summary>The next detected gap that was not reported yet.</summary>
    public bool TryTakeGap([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out CaptureGap? gap) => _unreported.TryDequeue(out gap);

    // The source is pre-filtered to records of captured tables; everything is buffered and the table resolved at commit.
    private static TransactionAssembler NewAssembler() => new(_ => true);

    private void ResetToCheckpoint()
    {
        _assembler = NewAssembler();
        if (_changingObjects.Count > 0) _objectsChanged = true; // it may commit before where reading starts again
        _changingObjects.Clear();
        _ready.Clear();
        _preparing.Clear();
        _caughtUp = false;
        _lastLsn = default;
        _snapshot?.AfterFault(); // a chunk read before the fault is re-read later (rows already emitted are idempotent upserts), first without the table's lock
        var cp = _durable ?? _baseline;
        if (_progress is { } p && (cp is null || p.LastCommitLsn > cp.LastCommitLsn)) cp = p;
        if (cp is not null)
        {
            // Never behind the last acknowledged commit while the bookmark keeps it in the log: every later commit is then read again, and each
            // says by itself where it began and how many records it has. What may be lost no longer depends on the restart position.
            _scanFrom = cp.RestartLsn.IsZero ? null : cp.Held && cp.LastCommitLsn < cp.RestartLsn ? cp.LastCommitLsn : cp.RestartLsn;
            _scanSettled = cp.Settled && _scanFrom == cp.RestartLsn;
            _settledAt = _scanSettled ? cp.RestartLsn : default;
            _skipThrough = cp.LastCommitLsn;
            _ackedCommit = cp.LastCommitLsn;
            _ackedBegin = cp.LastBeginLsn;
            _ackedBefore = null;
            _held = cp.Held;
            if (cp.ResumedAt > _resumedAt) (_resumedAt, _resumedInGap) = (cp.ResumedAt, cp.ResumedInGap);
            // a start point whose truncation this capture dealt with already (a gap, or nothing lost): reading goes on from where it resumed, not from where
            // the log begins, which would find the same truncation again (see _resumedFor)
            if (_resumedFor is { } f && f == cp.LastCommitLsn && IsStartPoint(cp) && !_resumedAt.IsZero) (_scanFrom, _scanSettled, _settledAt) = (_resumedAt, false, default);
            _silent = false;
        }
        else
        {
            _scanFrom = null;
            _scanSettled = false;
            _settledAt = default;
            _skipThrough = default;
            _ackedCommit = _ackedBegin = default;
            _ackedBefore = null;
            _held = false;
            _silent = _start == StartPosition.Latest;
        }
    }

    /// <summary>
    /// The start point (its commit) whose truncation this capture recorded (ResumeAfterTruncationAsync). While nothing is acknowledged since a start point
    /// the position keeps its restart (<see cref="PendingCheckpoint"/>), and every fault or new process read from where the log begins, found it after the
    /// start point and recorded the same gap again, at the fault backoff for as long as the destination refused (found by a review). After the gap a reset
    /// to that start point reads on from where reading resumed, and the position saved restarts there. Memory only (a process that ends after the gap is
    /// recorded and before that position is saved leaves the start point stored, and the next one records the same gap once more: found by a review, pinned
    /// in CapturePipelineProperties, not changed: the gap is written first so that it is never skipped), and only for the start point the gap was
    /// recorded for: a stream that goes back to its start point later (a new capture, after the destination lost what it had) must find the log truncated
    /// past it again, or a change published before the gap is lost without one (found by a review of the first fix, which took a stored place of resuming as
    /// covering any position).
    /// </summary>
    private Lsn? _resumedFor;

    private static bool IsStartPoint(Checkpoint cp) => cp is { RestartLsn.IsZero: true, LastBeginLsn.IsZero: true, Held: false, LastCommitLsn.IsZero: false };

    /// <summary>Checkpoint covering everything acknowledged so far, or null when nothing changed since the last durable one.</summary>
    public Checkpoint? PendingCheckpoint()
    {
        lock (_gate)
        {
            if (Superseded) return null;                                // whatever was read last may be another database's
            if (_silent) return null;                                   // a "Latest" catch-up decides nothing until it ends
            if (_durable is null && _baseline is { } live) return live; // the start point is saved before anything is published
            if (_ackedCommit.IsZero && _durable is null && LoadsAcknowledged == 0) return null;
            var cp = Position();
            // Nothing acknowledged since the start point, and reading has neither caught up nor passed where the first layouts gave the stream its tables (a
            // transaction is not acknowledged yet: the destination is down, say): the restart stays the start point's, and everything after it is read again.
            // A later run compares the tables it finds with its position (ReloadSchemaAsync), and from a restart point behind those layouts it would take
            // tables that were there from the start for ones that are captured later: a gap and a load each, at every start while the destination is down.
            // Caught up, its last record is behind every table the stream knows of, and what is captured after it is captured later. Not once this capture
            // dealt with a truncation of the start point (_resumedFor): where reading resumed is the restart then, as before the clamp.
            if (_durable is { RestartLsn.IsZero: true, LastBeginLsn.IsZero: true, Held: false } start && cp.LastCommitLsn == start.LastCommitLsn && !cp.Settled && cp.RestartLsn < _tablesSetAt
                && _resumedFor != start.LastCommitLsn)
                cp = cp with { RestartLsn = default, Settled = false };
            if (_durable is { } d && d.LastCommitLsn == cp.LastCommitLsn && d.RestartLsn == cp.RestartLsn && d.Held == cp.Held && d.ResumedAt == cp.ResumedAt && d.ResumedInGap == cp.ResumedInGap && d.Settled == cp.Settled && d.Safe == cp.Safe) return null;
            return cp;
        }
    }

    /// <summary>What is acknowledged, and from where everything that is not must be read again.</summary>
    private Checkpoint Position()
    {
        var restart = _assembler.RestartLsn ?? (!_lastLsn.IsZero ? _lastLsn : _scanFrom ?? default);
        foreach (var t in _preparing) if (t.BeginLsn < restart) restart = t.BeginLsn;
        foreach (var r in _ready) if (!r.IsSnapshot && r.Begin < restart) restart = r.Begin; // built or in flight, not yet acknowledged
        return new Checkpoint(Name, Incarnation, restart, _ackedCommit, _ackedBegin, DateTimeOffset.UtcNow, _held && _fullRelease != _ackedCommit, _resumedAt, _resumedInGap,
            !restart.IsZero && restart == _settledAt, null, _safe);
    }

    /// <summary>The set of tables may have changed (CDC disabled on one, a new table): load the layouts again.</summary>
    public void RefreshSchema() { lock (_gate) _schemaStale = true; }

    private readonly HashSet<ulong> _changingObjects = []; // transactions that wrote to the catalog's table of objects and have not ended
    private bool _objectsChanged;

    // What committed before the layouts were read is in them (a start reads log that reaches back to when CDC was enabled).
    private void ObjectsMayHaveChanged(Lsn commit)
    {
        if (_schema is null || (!_schema.AsOf.IsZero && commit < _schema.AsOf)) return;
        _objectsChanged = true;
        _namesStale = true;
    }

    private bool _namesStale;

    /// <summary>Whether tables were created, dropped or renamed, or CDC was enabled or disabled, since the last call.</summary>
    public bool TakeObjectsChanged() { lock (_gate) { var changed = _objectsChanged; _objectsChanged = false; return changed; } }

    /// <summary>The database is published for transactional replication: its log is the Log Reader Agent's to release.</summary>
    public bool ReleasedByOthers { get; init; }

    /// <summary>
    /// Asks to release the newest transaction too (the log it holds has grown large and no captured change follows). It takes effect
    /// behind the next durable checkpoint, which says so; until the next captured change nothing is held back any more. Refused while the
    /// stream is behind: then later transactions hold the log anyway, and the bookmark is needed most.
    /// </summary>
    public bool RequestFullRelease()
    {
        lock (_gate)
        {
            if (!_held || !_caughtUp || _ready.Count > 0 || State == CaptureState.Faulted) return false;
            if (_ackedCommit.IsZero || _durable?.LastCommitLsn != _ackedCommit) return false;
            _fullRelease = _ackedCommit;
            return true;
        }
    }

    /// <param name="cp">The checkpoint that is durable now.</param>
    /// <param name="at">When (the coordinator's clock, by default): what it makes releasable waits from then.</param>
    public void MarkDurable(Checkpoint cp, DateTimeOffset? at = null)
    {
        ArgumentNullException.ThrowIfNull(cp);
        var now = at ?? CheckpointCoordinator.Now;
        lock (_gate)
        {
            if (_durable is null && _baseline is not null)
            {
                _dirty = true; // publishing was held for this: pump again
                _safe ??= new SafePosition(cp.RestartLsn, cp.LastCommitLsn, cp.LastBeginLsn, cp.Held); // nothing was published before it
            }
            // What lies behind this position may be released now; its newest transaction stays, as the bookmark, unless a full release was asked for. Only a
            // transaction can be released: sp_repldone refuses a position that is no commit ("The specified LSN ... for repldone log scan is not a
            // replicated commit record", measured), and a position written back to read a transaction again from its beginning (Reconciliation.AfterLoss:
            // its last acknowledged commit is the record before that transaction's commit) names none: made releasable, it was refused at every release
            // interval until the next transaction, and a quiet database kept its log held (found after the review of the reconciliation). So: the previous
            // position when it names a transaction, or the transaction acknowledged before the newest when this position is beyond it, whichever is later -
            // what positions saved after every transaction would have made releasable. With the previous position alone, a database that went quiet after a
            // catch-up saved in one checkpoint (after a takeover or a restart) kept the log of the catch-up until its next captured change (measured on the
            // lab: MonitoringTests).
            if (_durable is { } old && !old.LastCommitLsn.IsZero && old.LastCommitLsn < cp.LastCommitLsn)
            {
                (Lsn Begin, Lsn Commit)? release = !old.LastBeginLsn.IsZero ? (old.LastBeginLsn, old.LastCommitLsn) : null;
                // never the transaction this position is of, nor one beyond it: more may have been acknowledged while it was saved
                if (_ackedBefore is { } before && before.Commit < cp.LastCommitLsn && (release is not { } previous || before.Commit > previous.Commit)) release = before;
                if (release is { } r && (_releasable is not { } current || r.Commit > current.Commit))
                {
                    _releasable = r;
                    WaitsForRelease(r.Commit, now);
                }
            }
            if (cp.LastCommitLsn > _ackedCommit)
            {
                // the stream faulted and rewound to the previous checkpoint while this one was being saved: what it claims was acknowledged
                (_ackedCommit, _ackedBegin, _held) = (cp.LastCommitLsn, cp.LastBeginLsn, cp.Held);
                _skipThrough = cp.LastCommitLsn;
            }
            if (!cp.Held && !_fullRelease.IsZero && _fullRelease == cp.LastCommitLsn && !cp.LastBeginLsn.IsZero)
            {
                _releasable = (cp.LastBeginLsn, cp.LastCommitLsn);
                WaitsForRelease(cp.LastCommitLsn, now);
                if (_ackedCommit == cp.LastCommitLsn) _held = false;
            }
            _durable = cp;
        }
    }
    public Checkpoint? Durable { get { lock (_gate) return _durable; } }

    private long _loadsAcknowledged;
    /// <summary>Sends that held rows or markers of historical loads and were acknowledged.</summary>
    internal long LoadsAcknowledged => Interlocked.Read(ref _loadsAcknowledged);
    /// <summary>How many of them the receipt covers that is stored.</summary>
    internal long LoadsCovered { get; set; }
    /// <summary>A power failure of the destination that takes rows of the loads that ended would be noticed at the next start.</summary>
    public bool LoadsAreCovered => Superseded || LoadsCovered >= LoadsAcknowledged;

    /// <summary>Records a failure and rewinds to the last durable checkpoint (events after it are replayed; duplicates carry the same ids).</summary>
    public void SetFault(Exception ex)
    {
        lock (_gate)
        {
            State = CaptureState.Faulted;
            Fault = $"{ex.GetType().Name}: {ex.Message}";
            ConsecutiveFaults++;
            RetryAt = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(Math.Min(60, Math.Pow(2, Math.Min(ConsecutiveFaults, 6)) / 4));
            _schemaStale = true;
            ResetToCheckpoint();
        }
    }

    /// <summary>Queues a historical load of a table (needs a primary key or unique clustered index). Runs interleaved with the stream.</summary>
    public void RequestSnapshot(TableSnapshot snapshot)
    {
        if (snapshot.Table.Key.Count == 0) throw new InvalidOperationException($"{snapshot.Table}: a snapshot needs a primary key or unique clustered index");
        lock (_gate) _snapshots.Enqueue(snapshot);
    }

    /// <summary>The snapshot in progress, if any.</summary>
    public TableSnapshot? ActiveSnapshot { get { lock (_gate) return _snapshot; } }
    public int QueuedSnapshots { get { lock (_gate) return _snapshots.Count; } }
    /// <summary>Raised (on the pumping thread) after a snapshot chunk was acknowledged by the sink.</summary>
    public event Action<TableSnapshot>? SnapshotProgress;

    /// <summary>Layouts currently known for this database (null before the first pump).</summary>
    public DatabaseSchema? Schema { get { lock (_gate) return _schema; } }

    /// <summary>
    /// Reads new records, publishes committed transactions and due snapshot chunks, waits for their acknowledgements.
    /// Returns true when more work is pending (unread log or a historical load in progress).
    /// </summary>
    public async Task<bool> PumpAsync(ILogSource source, EventEncoder encoder, ISink sink, CaptureSettings settings, CancellationToken ct,
                                      ISnapshotSource? snapshots = null, IGapLog? gaps = null)
    {
        try { return await PumpCoreAsync(source, encoder, sink, settings, snapshots, gaps, ct); }
        catch (DatabaseChangedException)
        {
            Supersede();
            throw;
        }
        catch (LogTruncatedException ex)
        {
            await ResumeAfterTruncationAsync(source, settings, gaps, ex, ct);
            return true;
        }
        catch (IncompleteTransactionException ex)
        {
            lock (_gate)
            {
                _rereadFor = ex.Transaction.CommitLsn;
                ResetToCheckpoint();
                if (_scanFrom is null || ex.Transaction.BeginLsn < _scanFrom) (_scanFrom, _scanSettled) = (ex.Transaction.BeginLsn, false);
                _schemaStale = true; // the layouts must reach back as far
            }
            return true;
        }
    }

    /// <summary>Ends this capture: it is not pumped again, and nothing more is saved or released for it.</summary>
    public void Supersede() { lock (_gate) Superseded = true; }

    /// <summary>
    /// The log no longer reaches back to where this stream must continue. If the held-back transaction is still unreleased, the truncated
    /// part held no captured change that was not already acknowledged, and reading goes on at the oldest record. Otherwise captured changes
    /// may be gone: that is recorded durably before the stream moves on - never skipped silently.
    /// </summary>
    private async Task ResumeAfterTruncationAsync(ILogSource source, CaptureSettings settings, IGapLog? gaps, LogTruncatedException truncated, CancellationToken ct)
    {
        Checkpoint position;
        bool published;
        lock (_gate)
        {
            published = !_silent;
            ResetToCheckpoint();
            position = _progress is { } p && p.LastCommitLsn > (_durable?.LastCommitLsn ?? default) ? p
                     : _durable ?? _baseline ?? new Checkpoint(Name, Incarnation, default, _ackedCommit, _ackedBegin, DateTimeOffset.UtcNow);
        }
        // nothing was promised yet (and SQL Server was not holding log for us either): start again
        if (_durable is null && _baseline is null && _progress is null && _rereadFor.IsZero && (!published || EventsPublished == 0) && (_holdFrom.IsZero || truncated.Oldest <= _holdFrom))
        {
            lock (_gate) _safe = null;
            return;
        }
        var (continuity, detail) = await source.CheckContinuityAsync(Database, position, ct);
        if (continuity != LogContinuity.Intact)
        {
            var gap = new CaptureGap(Name, Incarnation, position.LastCommitLsn, truncated.Oldest, continuity, detail, DateTimeOffset.UtcNow);
            if (gaps is not null) await gaps.RecordAsync(gap, settings.OnGap == GapPolicy.Resync, ct);
            Gaps++;
            Totals?.GapRecorded();
            _unreported.Enqueue(gap);
        }
        lock (_gate)
        {
            _scanFrom = truncated.Oldest;
            _scanSettled = false;
            _resumedAt = truncated.Oldest;
            _resumedInGap = continuity != LogContinuity.Intact;
            if (IsStartPoint(position) && (ReferenceEquals(position, _durable) || ReferenceEquals(position, _baseline))) _resumedFor = position.LastCommitLsn;
            if (_resumedInGap) _held = false; // the bookmark is gone; the next captured change becomes the new one
            _schemaStale = true;
        }
    }

    private async Task<bool> PumpCoreAsync(ILogSource source, EventEncoder encoder, ISink sink, CaptureSettings settings, ISnapshotSource? snapshots, IGapLog? gaps, CancellationToken ct)
    {
        lock (_gate)
        {
            if (Superseded) return false;
            if (_durable is null && _baseline is not null) return false; // held until the start point is durable (MarkDurable re-arms)
            State = CaptureState.Running;
        }
        _gapLog = gaps;
        _onGap = settings.OnGap;
        // a "Latest" catch-up decodes nothing: layouts are loaded when it ends, without the history of the log it skipped
        if (!_silent && (_schemaStale || _schema is null)) await ReloadSchemaAsync(source, null, ct);
        if (snapshots is not null && !_silent) await StartChunkAsync(snapshots, ct);
        var committed = new List<CommittedTransaction>();
        var rows = 0;
        var readyEvents = 0;
        var readAt = settings.Time.GetUtcNow(); // a read that reaches the end of the log has every change that was on disk by then
        await foreach (var r in source.ReadAsync(Database, _scanFrom, settings.MaxRowsPerRead, ct, _scanSettled))
        {
            rows++;
            // Only the start point is durable, and the read began wherever the log begins now. The log has no holes, so it must reach back to that
            // point; otherwise somebody else released it before the first read.
            if (rows == 1 && _scanFrom is null && _skipThrough.IsZero && !_silent)
                lock (_gate) if (_durable is null && _baseline is null) _safe ??= new SafePosition(r.Lsn, default, default, false); // this is where the stream begins
            if (rows == 1 && _scanFrom is null && !_skipThrough.IsZero && r.Lsn > new Lsn(_skipThrough.Vlf, _skipThrough.Block, (ushort)(_skipThrough.Slot + 1)))
                throw new LogTruncatedException(_skipThrough, r.Lsn);
            lock (_gate)
            {
                if (r.Operation == LogOperation.ObjectsChanged)
                {
                    _changingObjects.Add(r.TransactionId);
                    _lastLsn = r.Lsn;
                    continue;
                }
                // the first record of a read may be the last of the one before: its transaction is not in the set any more
                if (_changingObjects.Count > 0 && r.Operation is LogOperation.CommitXact or LogOperation.AbortXact && _changingObjects.Remove(r.TransactionId) && r.Operation == LogOperation.CommitXact)
                    ObjectsMayHaveChanged(r.Lsn);
                if (r.Lsn == _lastLsn) continue; // a read starts with the last record of the one before (anything older: out of order, an error)
                _assembler.Process(r, committed);
                _lastLsn = r.Lsn;
                _preparing.AddRange(committed); // not for a moment out of sight: a checkpoint taken now must not claim it
            }
            RecordsRead++;
            if (_assembler.BufferedBytes > settings.MaxBufferedBytes)
                throw new InvalidOperationException($"{Name}: {_assembler.BufferedBytes} bytes of uncommitted row images buffered (limit {settings.MaxBufferedBytes})");
            foreach (var txn in committed)
            {
                // the stream reached the chunk's high watermark: the surviving chunk rows go out before this transaction
                if (_snapshot?.Pending is { } chunk && txn.CommitLsn >= chunk.High) readyEvents += CompleteChunk();
                try { readyEvents += await PrepareAsync(source, txn, ct); }
                catch (Exception ex) when (ex is not (DatabaseChangedException or LogWentBackException) && !ct.IsCancellationRequested)
                {
                    // what committed before it does not wait for it (for ever, if it stays like that), nor is it lost if it is given up (not when the log went
                    // back: then nothing more is published before the destination was asked what it holds)
                    if (_ready.Count > 0)
                    {
                        await source.VerifyAsync(Database, ct);
                        await SendReadyAsync(encoder, sink, settings, ct);
                        lock (_gate) if (!_ackedCommit.IsZero && (_durable is not null || _baseline is null)) _progress = Position();
                    }
                    throw;
                }
            }
            committed.Clear();
            if (readyEvents >= settings.MaxBatchEvents)
            {
                await source.VerifyAsync(Database, ct); // the read itself only says so at its end
                await SendReadyAsync(encoder, sink, settings, ct);
                readyEvents = 0;
            }
        }
        if (rows < settings.MaxRowsPerRead && _snapshot?.Pending is not null) readyEvents += CompleteChunk(); // caught up past H
        await SendReadyAsync(encoder, sink, settings, ct);
        LastPumpRows = rows;
        lock (_gate) _unhardened = source.Unhardened;
        var caughtUp = rows < settings.MaxRowsPerRead;
        lock (_gate)
        {
            if (!_lastLsn.IsZero) (_scanFrom, _scanSettled) = (_lastLsn, caughtUp);
            if (caughtUp) _settledAt = _lastLsn;
        }
        if (caughtUp && _silent) await ReloadSchemaAsync(source, null, ct);
        bool snapshotWork;
        lock (_gate)
        {
            if (caughtUp && _silent)
            {
                // StartPosition.Latest: the catch-up is done. Publishing starts once this point is durable.
                _silent = false;
                var restart = _assembler.RestartLsn ?? (!_lastLsn.IsZero ? _lastLsn : _scanFrom ?? default);
                _baseline = new Checkpoint(Name, Incarnation, restart, _ackedCommit, _ackedBegin, DateTimeOffset.UtcNow, _held);
            }
            // a load in progress keeps the pump going, except while a failed chunk read waits for its retry
            snapshotWork = !_silent && (_snapshot is { } a ? a.Pending is not null || a.RetryAt <= DateTimeOffset.UtcNow : _snapshots.Count > 0);
            _caughtUp = caughtUp;
            State = CaptureState.Idle; ConsecutiveFaults = 0; Fault = null;
        }
        if (caughtUp && HeartbeatWanted(settings)) SendHeartbeat(encoder, sink, settings, readAt, ct);
        return !caughtUp || snapshotWork;
    }

    /// <summary>
    /// After a pump that reached the end of the log: whether a heartbeat says the truth now, and one is due. Its claim: the log was read through the last
    /// record this read returned, and every change committed up to there that is published at all was acknowledged before it. Not while a "Latest" start
    /// decides where it begins (nothing is promised before its start point is durable), not with anything read and not acknowledged (ready, or being
    /// prepared), not before anything was read, not while the one before is unanswered, and not more often than the interval.
    /// </summary>
    private bool HeartbeatWanted(CaptureSettings settings)
    {
        if (settings.HeartbeatInterval <= TimeSpan.Zero) return false;
        lock (_gate)
            return !Superseded && !_silent && !(_durable is null && _baseline is not null) && _ready.Count == 0 && _preparing.Count == 0 && !_lastLsn.IsZero
                && _heartbeat is not { IsCompleted: false } && IntervalPassed(settings);
    }

    /// <summary>
    /// Hands a heartbeat to the sink, on a key of its own (<see cref="EventEncoder.HeartbeatKey"/>), and does not wait for its acknowledgement: what it
    /// speaks of was acknowledged before it was made, so nothing that happens to it (a destination that refuses it, or never answers) may hold up or fail
    /// the database's changes. At most one is unanswered at a time; what became of it is counted when that comes. A stream that is stuck or faulted sends
    /// none: their absence is the alarm.
    /// </summary>
    private void SendHeartbeat(EventEncoder encoder, ISink sink, CaptureSettings settings, DateTimeOffset readAt, CancellationToken ct)
    {
        Lsn through, commit;
        lock (_gate)
        {
            (through, commit) = (_lastLsn, _publishedCommit);
            _heartbeatTried = settings.Time.GetTimestamp();
        }
        // its id: another for every heartbeat of the database, also when the clock goes back (the destination's de-duplication would drop it)
        var sentAt = Math.Max(settings.Time.GetUtcNow().ToUnixTimeMilliseconds(), _heartbeatSentAt + 1);
        _heartbeatSentAt = sentAt;
        var message = encoder.EncodeHeartbeat(Name, Incarnation, through, readAt, commit, settings.HeartbeatInterval, sentAt);
        Task outcome;
        try { outcome = HeartbeatOutcomeAsync(sink.SendAsync([message], ct), settings, ct); } // handed over here, on the pump's thread
        catch (Exception ex)
        {
            HeartbeatFailed(ex, settings, ct);
            return;
        }
        lock (_gate) _heartbeat = outcome;
    }

    private async Task HeartbeatOutcomeAsync(ValueTask<Task> handedOver, CaptureSettings settings, CancellationToken ct)
    {
        try
        {
            var acknowledged = await handedOver.AsTask().WaitAsync(ct);
            await acknowledged.WaitAsync(ct);
            lock (_gate) (_heartbeatsSent, _lastHeartbeatAt) = (_heartbeatsSent + 1, settings.Time.GetUtcNow());
            Totals?.Heartbeat(sent: true);
        }
        catch (Exception ex) { HeartbeatFailed(ex, settings, ct); }
    }

    private void HeartbeatFailed(Exception ex, CaptureSettings settings, CancellationToken ct)
    {
        if (ct.IsCancellationRequested) return; // stopping: that is not the heartbeat's failure
        lock (_gate) (_heartbeatFailures, _heartbeatError, _heartbeatErrorAt) = (_heartbeatFailures + 1, $"{ex.GetType().Name}: {ex.Message}", settings.Time.GetUtcNow());
        Totals?.Heartbeat(sent: false);
    }

    /// <summary>DDL that committed before the layouts were read is already in them, and records from before it are decoded with the
    /// layout history (no reload; this also makes catch-up through old DDL - e.g. CDC being enabled - free: measured ~120 ms per
    /// catalog read).</summary>
    private bool IsNewerThanSchema(CommittedTransaction txn) => _schema is null || _schema.AsOf.IsZero || txn.CommitLsn >= _schema.AsOf;

    /// <summary>Loads layouts valid for every record that may still be decoded: those of open transactions, of the transaction being
    /// prepared, and everything after the scan position.</summary>
    private async Task ReloadSchemaAsync(ILogSource source, CommittedTransaction? preparing, CancellationToken ct, IReadOnlySet<long>? unresolved = null)
    {
        Lsn? from;
        lock (_gate)
        {
            from = preparing is null ? _scanFrom : _lastLsn;
            if (_assembler.RestartLsn is { } open && from is { } f && open < f) from = open;
            if (preparing is { Changes.Count: > 0 } && from is { } g && preparing.Changes[0].Lsn < g) from = preparing.Changes[0].Lsn;
            if (preparing is { HasSchemaChange: true } && from is { } d && preparing.BeginLsn < d) from = preparing.BeginLsn; // what the DDL did to the catalog
        }
        var schema = await source.LoadSchemaAsync(Database, from, unresolved ?? new HashSet<long>(), ct);
        SchemaLoads++;
        DatabaseSchema? previous;
        Checkpoint? durable;
        Lsn acknowledged;
        lock (_gate) (previous, durable, acknowledged) = (_schema, _durable, _ackedCommit);
        if (previous is not null || durable is not null)
        {
            var position = durable is null ? default : durable.LastCommitLsn > durable.RestartLsn ? durable.LastCommitLsn : durable.RestartLsn;
            // The first layouts of a run from a start point give the stream its set of tables, as at a start without a position: nothing was published before
            // it. Compared with the start point of an Earliest start (SQL Server's oldest unreleased transaction, which may be days old), every table whose
            // capture began after it would be one that is captured later: a gap and a load each, at the first start of every database (seen on the lab: in a
            // database set up as the integration tests do, CDC is enabled on the table after the transaction DBCC OPENTRAN names). A position read on from a
            // start point with nothing acknowledged is saved only once its read caught up or passed these layouts (PendingCheckpoint), so a later run's
            // comparison with it is what it was. A Latest start point is the end of the log: there this differs only for a table whose capture began between
            // the start and its first layouts, or before a run that starts from the start point again (nothing was acknowledged, and no read caught up).
            if (previous is null && durable is { RestartLsn.IsZero: true, LastBeginLsn.IsZero: true, Held: false })
                lock (_gate) _tablesSetAt = Lsn.Max(_tablesSetAt, schema.AsOf);
            else
                foreach (var (table, start, known) in schema.CapturedLater(previous, position)) await CapturedLaterAsync(table, start, known, ct);
            foreach (var (table, at) in schema.Switched(previous, Lsn.Max(acknowledged, _switchesThrough)))
            {
                await RecordGapAsync(new CaptureGap(Name, Incarnation, acknowledged, at, LogContinuity.Switched,
                    "rows came into or went out of the table by ALTER TABLE ... SWITCH; none of them is in the log", DateTimeOffset.UtcNow, $"{table.Schema}.{table.Table}"), ct);
            }
            foreach (var (table, at, was) in schema.Renamed(previous, position))
                await RecordGapAsync(new CaptureGap(Name, Incarnation, acknowledged, at, LogContinuity.Renamed, $"the table was called {was}: its rows, and changes from before, were published under that name", DateTimeOffset.UtcNow,
                    $"{table.Schema}.{table.Table}"), ct);
            if (schema.History.Moves.Count > 0) _switchesThrough = Lsn.Max(_switchesThrough, schema.History.Moves.Max(m => m.At));
            foreach (var what in schema.Rewritten(previous)) _notices.Enqueue(what + ". Consumers have to follow the DDL, or load the table again: rows nobody wrote are not published.");
            foreach (var t in schema.NoLongerCaptured(previous)) _notices.Enqueue($"{t} is NOT captured any more (dropped, or CDC was disabled)");
        }
        lock (_gate) { _schema = schema; _schemaStale = _namesStale = false; }
    }

    /// <summary>Recorded before the new layouts are used; a failure to record faults the stream and is tried again.</summary>
    private async Task CapturedLaterAsync(TableLayout table, Lsn start, bool known, CancellationToken ct)
    {
        Lsn acked;
        lock (_gate) acked = _ackedCommit;
        var gap = new CaptureGap(Name, Incarnation, acked, start, known ? LogContinuity.Broken : LogContinuity.NewTable,
            known ? "CDC was disabled on the table and enabled again: changes in between were not captured"
                  : $"the table is captured from {start} on: rows and changes from before (or while CDC was disabled) were not published",
            DateTimeOffset.UtcNow, $"{table.Schema}.{table.Table}");
        await RecordGapAsync(gap, ct);
    }

    private async Task RecordGapAsync(CaptureGap gap, CancellationToken ct)
    {
        if (_gapLog is not null) await _gapLog.RecordAsync(gap, _onGap == GapPolicy.Resync, ct);
        Gaps++;
        Totals?.GapRecorded();
        _unreported.Enqueue(gap);
    }

    /// <summary>Decodes a committed transaction into the ready list (no events when skipped). Returns its event count.</summary>
    private async Task<int> PrepareAsync(ILogSource source, CommittedTransaction txn, CancellationToken ct)
    {
        List<ChangeEvent> events;
        var skipped = txn.CommitLsn <= _skipThrough || _silent;
        var cut = !skipped && !txn.Complete && txn.BeginLsn < _resumedAt && txn.RecordsSeen < txn.RecordsLogged;
        if (cut && !_resumedInGap)
        {
            // the log was truncated up to the bookmark, which should have kept this transaction whole - but its beginning is gone
            await RecordGapAsync(new CaptureGap(Name, Incarnation, _ackedCommit, _resumedAt, LogContinuity.Unknown,
                $"transaction {Log.LogRecord.FormatTransactionId(txn.TransactionId)} (commit {txn.CommitLsn}) began at {txn.BeginLsn}, before the oldest record that is still in the log", DateTimeOffset.UtcNow), ct);
            _resumedInGap = true;
        }
        if (!skipped && !cut && !txn.Complete)
        {
            if (_rereadFor != txn.CommitLsn && txn.RecordsSeen < txn.RecordsLogged) throw new IncompleteTransactionException(txn);
            throw new UndecodableChangeException($"{Name}: SQL Server logged {txn.RecordsLogged} replicated records for transaction {Log.LogRecord.FormatTransactionId(txn.TransactionId)} " +
                                                 $"(begin {txn.BeginLsn}, commit {txn.CommitLsn}), but {txn.RecordsSeen} were read");
        }
        if (skipped || cut)
        {
            // published before a restart (or before the "Latest" start point, or cut by a gap): acknowledged in order, nothing published
            if (txn.HasSchemaChange && IsNewerThanSchema(txn)) _schemaStale = true;
            events = [];
        }
        else
        {
            // a transaction that changed the schema may also have changed rows before and after the DDL: load first, then each
            // record finds the layout that was valid at its own LSN
            if (_schemaStale || _namesStale || (txn.HasSchemaChange && IsNewerThanSchema(txn))) await ReloadSchemaAsync(source, txn, ct);
            events = await BuildAsync(source, txn, ct);
        }
        // rows read with the layout from before this DDL would be missing (or misreading) columns: read that chunk again
        if (txn.HasSchemaChange && _snapshot?.Pending is not null) _snapshot.Start(null);
        if (_snapshot?.Pending is not null)
            foreach (var e in events) _snapshot.Observe(txn.CommitLsn, e.Table, e.Before, e.After);
        lock (_gate)
        {
            _ready.Add(new Ready(txn.BeginLsn, txn.CommitLsn, events));
            _preparing.Remove(txn);
            if (_rereadFor == txn.CommitLsn) _rereadFor = default;
        }
        return events.Count;
    }

    /// <summary>Reads the next chunk of the active (or next queued) snapshot, unless one is pending.</summary>
    private async Task StartChunkAsync(ISnapshotSource snapshots, CancellationToken ct)
    {
        TableSnapshot? s;
        lock (_gate)
        {
            if (_snapshot is { Done: true }) _snapshot = null;
            if (_snapshot is null && _snapshots.Count > 0) _snapshot = _snapshots.Dequeue();
            s = _snapshot;
        }
        if (s is null || s.Pending is not null || s.Done || s.RetryAt > DateTimeOffset.UtcNow) return;
        var layout = _schema?.FindTable(s.Table.ObjectId);
        SnapshotChunk chunk;
        var locked = s.LockNextRead;
        try
        {
            if (layout is null) throw new InvalidOperationException($"{s.Table} is no longer captured (dropped, or CDC disabled)");
            // before the first chunk is read: what is committed while it is read comes behind the marker
            if (!s.Begun)
                lock (_gate)
                    if (!_ready.Any(r => ReferenceEquals(r.Marker, s)))
                        _ready.Add(new Ready(default, default, [new ChangeEvent { Table = layout, Op = ChangeOp.LoadBegin, Lsn = _lastLsn, CommitLsn = _lastLsn, Sequence = 0, SnapshotId = s.SnapshotId, SnapshotRead = s.AttemptId, Incarnation = Incarnation }],
                            IsSnapshot: true, OnAcknowledged: () => s.Begun = true, Marker: s));
            if (locked && !s.LockNoted)
            {
                // said apart from the lines about readings read again, which come at most once a minute: the lock holds the table's writers up
                s.LockNoted = true;
                _notices.Enqueue($"{Name}: historical load {s.SnapshotId}: a chunk of {s.Table.Schema}.{s.Table.Table} is read under a shared lock on the table, as " +
                                 $"{s.ReadsAgainInARow} reading(s) of it in a row were discarded ({s.LastReadAgain}): its writers wait for that reading, up to 1 s for the lock; " +
                                 "said once for this load and table (logminer_load_chunks_read_locked_total counts each)");
            }
            chunk = await snapshots.ReadChunkAsync(layout, s.NextAfterKey, s.ChunkSize, locked, ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            // a failing table read must not fault the stream: the load retries with backoff and fails on its own after a few tries
            var now = DateTimeOffset.UtcNow;
            s.ChunkFailed(ex, now);
            // said the first time in a row and every tenth: before, nothing was, and a reading that waits for the table's lock behind a long transaction
            // held its writers up at every attempt for half an hour while the counters stood still (a review)
            if (s.ConsecutiveFailures == 1 || s.ConsecutiveFailures % 10 == 0 || s.Done)
                _notices.Enqueue($"{Name}: historical load {s.SnapshotId}: reading a chunk of {s.Table.Schema}.{s.Table.Table}{(locked ? " under a shared lock on the table" : "")} failed, " +
                                 $"{s.ConsecutiveFailures} time(s) in a row: {s.Error}; " + (s.Done ? "the load of the table has failed"
                                     : string.Create(System.Globalization.CultureInfo.InvariantCulture, $"it is read again in {(s.RetryAt - now).TotalSeconds:0.#} s{(locked ? ", under the lock again: each attempt holds the table's writers up for up to 1 s" : "")}")));
            if (s.Done)
            {
                lock (_gate) if (ReferenceEquals(_snapshot, s)) _snapshot = null;
                SnapshotProgress?.Invoke(s);
            }
            return;
        }
        s.Start(chunk);
        if (chunk.Locked) Totals?.ChunkReadLocked();
    }

    /// <summary>Emits the surviving rows of the pending chunk as snapshot reads (op "r").</summary>
    private int CompleteChunk()
    {
        var s = _snapshot!;
        if (s.ReadAgainReason is { } why)
        {
            s.ReadAgain(why, DateTimeOffset.UtcNow);
            ChunksReadAgain++;
            Totals?.ChunkReadAgain();
            NoteReadAgain(s, why);
            return 0;
        }
        var high = s.Pending!.High;
        var read = s.ReadId;
        var (rows, lastKey, isLast) = s.Complete();
        var events = new List<ChangeEvent>(rows.Count);
        foreach (var row in rows)
            events.Add(new ChangeEvent
            {
                Table = row.Layout, Op = ChangeOp.Read, After = row, Lsn = high, CommitLsn = high, Sequence = events.Count,
                TransactionSize = rows.Count, SnapshotId = s.SnapshotId, SnapshotRead = read, Incarnation = Incarnation,
            });
        var count = events.Count;
        if (isLast)
            events.Add(new ChangeEvent { Table = s.Table, Op = ChangeOp.LoadEnd, Lsn = high, CommitLsn = high, Sequence = 0, SnapshotId = s.SnapshotId, SnapshotRead = s.AttemptId, Incarnation = Incarnation, LoadRows = s.RowsEmitted + count });
        lock (_gate) _ready.Add(new Ready(high, high, events, IsSnapshot: true, OnAcknowledged: () => AcknowledgeChunk(s, lastKey, isLast, count)));
        return events.Count;
    }

    /// <summary>Chunks of historical loads whose reading was discarded to read them again (<see cref="TableSnapshot.ReadAgain"/>).</summary>
    public long ChunksReadAgain { get; private set; }

    /// <summary>A chunk read again says so in the log, but not for every reading of a busy table: the first at once, then at most one line a minute per
    /// load and table, with how many readings were discarded since (the counters count them all). Before, nothing said it: a table where such
    /// transactions commit during every reading held its load, and every load queued behind it, with nothing to see but a request staying "running" (a
    /// review of 40ff5e8). The limit was per database, so a second table of it read again within the minute was never named (a review).</summary>
    private void NoteReadAgain(TableSnapshot s, string why)
    {
        var now = System.Diagnostics.Stopwatch.GetTimestamp();
        if (s.ReadAgainNotedAt != 0 && System.Diagnostics.Stopwatch.GetElapsedTime(s.ReadAgainNotedAt, now) < TimeSpan.FromMinutes(1)) { s.ReadAgainUnnoted++; return; }
        var more = s.ReadAgainUnnoted;
        (s.ReadAgainNotedAt, s.ReadAgainUnnoted) = (now, 0);
        _notices.Enqueue($"{Name}: historical load {s.SnapshotId}: a chunk of {s.Table.Schema}.{s.Table.Table} is read again, as {why}: {s.ReadsAgainInARow} reading(s) of it " +
                         $"discarded in a row, {s.ReadsAgain} in this load, {more} more of this load since the last such line; " +
                         (s.LockNextRead ? "the next reading takes a shared lock on the table, and its writers wait for that one chunk"
                                         : $"after {s.MaxReadsAgain} in a row a reading takes a shared lock on the table"));
    }

    /// <summary>The sink acknowledged a chunk's rows: move the snapshot's resume key; a finished snapshot frees the slot for the next.</summary>
    private void AcknowledgeChunk(TableSnapshot s, object?[]? lastKey, bool isLast, int rows)
    {
        s.Acknowledge(lastKey, isLast, rows);
        lock (_gate) if (s.Done && ReferenceEquals(_snapshot, s)) _snapshot = null;
        SnapshotProgress?.Invoke(s);
    }

    /// <summary>
    /// Publishes every ready transaction and waits for its acknowledgement before returning: at most one unacknowledged call per database,
    /// so nothing can overtake a failed batch. A failed acknowledgement throws (the stream faults and rewinds to its durable checkpoint).
    /// A transaction of any size is sent in calls of a bounded size; it counts as acknowledged when all of them are.
    /// </summary>
    private async Task SendReadyAsync(EventEncoder encoder, ISink sink, CaptureSettings settings, CancellationToken ct)
    {
        List<Ready> batch;
        lock (_gate) batch = [.. _ready];
        if (batch.Count == 0) return;
        foreach (var events in batch.SelectMany(r => r.Events).Chunk(Math.Max(1, settings.MaxBatchEvents)))
        {
            // stopping does not wait for a destination that does not answer: nothing unacknowledged is ever counted as delivered
            var ack = await sink.SendAsync(encoder.Encode(events, sink.MaxPayloadBytes), ct).AsTask().WaitAsync(ct);
            await ack.WaitAsync(ct);
            EventsPublished += events.Length;
            Totals?.Published(events.Length);
            LastCommitTime = events[^1].CommitTime ?? LastCommitTime;
            LastPublishedAt = DateTimeOffset.UtcNow;
            if (events[^1].CommitTime is { Kind: DateTimeKind.Utc } committed) // rows of a load have none
            {
                // the server's clock against this host's: below zero is a clock that runs behind, not a change acknowledged before it was made
                var lag = LastPublishedAt - new DateTimeOffset(committed);
                if (lag < TimeSpan.Zero) lag = TimeSpan.Zero;
                Volatile.Write(ref _publishedAtTicks, LastPublishedAt.UtcTicks);
                Volatile.Write(ref _publishLagTicks, lag.Ticks);
                settings.OnPublished?.Invoke(lag);
            }
        }
        TransactionsPublished += batch.Count(r => r.Events.Count > 0);
        if (batch.Any(r => r.IsSnapshot)) Interlocked.Increment(ref _loadsAcknowledged); // before the load counts as ended
        foreach (var r in batch) r.OnAcknowledged?.Invoke(); // snapshot progress moves only behind acknowledgements
        lock (_gate)
        {
            _ready.RemoveRange(0, batch.Count);
            if (batch.LastOrDefault(r => !r.IsSnapshot) is { } lastTxn) // snapshot rows never move the stream position
            {
                // re-reading behind the restart point passes over what was published before: that must not take the position back
                if (lastTxn.Commit > _ackedCommit)
                {
                    // the transaction acknowledged before the new newest one: of this batch, or the newest before it (not a position that names none)
                    var before = batch.LastOrDefault(r => !r.IsSnapshot && r.Commit < lastTxn.Commit);
                    if (before is not null) _ackedBefore = (before.Begin, before.Commit);
                    else if (!_ackedBegin.IsZero && !_ackedCommit.IsZero) _ackedBefore = (_ackedBegin, _ackedCommit);
                    _held = lastTxn.Begin >= _holdFrom; // a new newest transaction: not released by us
                    _ackedCommit = lastTxn.Commit;
                    _ackedBegin = lastTxn.Begin;
                }
            }
            // for heartbeats: the newest commit of which a consumer has a change (the position may be a transaction that published nothing)
            if (batch.LastOrDefault(r => !r.IsSnapshot && r.Events.Count > 0) is { } published && published.Commit > _publishedCommit) _publishedCommit = published.Commit;
        }
    }

    /// <summary>With layouts loaded again as often as they turn out to lack something new. Whatever still cannot be attributed to a layout then
    /// stops the stream: nothing is ever skipped silently.</summary>
    private async Task<List<ChangeEvent>> BuildAsync(ILogSource source, CommittedTransaction txn, CancellationToken ct)
    {
        var unresolved = new HashSet<long>();
        var reloaded = false;
        while (true)
        {
            try { return Build(txn); }
            catch (UnknownRowsetException ex) when (unresolved.Add(ex.RowsetId)) { }
            catch (SchemaMismatchException) when (!reloaded) { reloaded = true; }
            catch (Exception ex) when (ex is UnknownRowsetException or SchemaMismatchException)
            {
                throw new UndecodableChangeException($"{Name}: transaction {Log.LogRecord.FormatTransactionId(txn.TransactionId)} (commit {txn.CommitLsn}) changed a row " +
                                                     $"whose layout cannot be determined: {ex.Message}", ex);
            }
            await ReloadSchemaAsync(source, txn, ct, unresolved);
        }
    }

    private List<ChangeEvent> Build(CommittedTransaction txn)
    {
        var layouts = new TableLayout?[txn.Changes.Count];
        var size = 0;
        for (var i = 0; i < layouts.Length; i++)
        {
            var c = txn.Changes[i];
            layouts[i] = _schema?.Find(c.PartitionId, c.Lsn);
            if (layouts[i] is not null) size++;
            else if (_schema?.IsNotCaptured(c.PartitionId) != true) throw c.Kind == ChangeKind.Unknown
                ? new UndecodableChangeException($"{Name}: {c.Description} in transaction {Log.LogRecord.FormatTransactionId(txn.TransactionId)} (commit {txn.CommitLsn})")
                : new UnknownRowsetException(c.PartitionId, c.Lsn);
        }
        SkippedForeignRecords += layouts.Length - size;
        var events = new List<ChangeEvent>(size);
        for (var i = 0; i < layouts.Length; i++)
        {
            var c = txn.Changes[i];
            if (layouts[i] is not { } layout) continue;
            if (c.Kind == ChangeKind.Unknown) throw new UndecodableChangeException($"{layout}: {c.Description} in transaction {Log.LogRecord.FormatTransactionId(txn.TransactionId)} (commit {txn.CommitLsn})");
            if (layout.UnsupportedReason is { } why) throw new NotSupportedException($"{layout}: {why}");
            if (c.Kind == ChangeKind.PartialUpdate)
                throw new NotSupportedException($"{layout}: partial update image (table not CDC-enabled); enable CDC on the table or use the lookup policy");
            var before = c.Before is { Length: > 0 } && c.Kind is ChangeKind.Delete or ChangeKind.Update ? RowDecoder.Decode(c.Before, layout, c.PossiblyTruncated) : null;
            var after = c.After is { Length: > 0 } && c.Kind is ChangeKind.Insert or ChangeKind.Update ? RowDecoder.Decode(c.After, layout, c.PossiblyTruncated) : null;
            events.Add(new ChangeEvent
            {
                Table = layout,
                Op = c.Kind switch { ChangeKind.Insert => ChangeOp.Create, ChangeKind.Delete => ChangeOp.Delete, _ => ChangeOp.Update },
                Before = before,
                After = after,
                Lsn = c.Lsn,
                CommitLsn = txn.CommitLsn,
                BeginLsn = txn.BeginLsn,
                CommitTime = txn.CommitTime,
                TransactionId = txn.TransactionId,
                Sequence = i, // the position among all changes the log has: it does not depend on what is (still) captured when it is read
                TransactionSize = size,
                Incarnation = Incarnation,
            });
        }
        return events;
    }

    public override string ToString() => $"{Name} ({DatabaseId})";
}

/// <summary>Persists advanced checkpoints, then - strictly behind durable checkpoints - lets the source release its log.</summary>
public static class CheckpointCoordinator
{
    public static async Task FlushAsync(IReadOnlyCollection<DatabaseCapture> captures, ICheckpointStore store, ILogReleaser? releaser,
        TimeSpan releaseInterval, Action<DatabaseCapture, Exception>? onReleaseError, CancellationToken ct, Func<string, string?>? receiptOf = null, DateTimeOffset? now = null)
    {
        await SaveAsync(captures, store, ct, receiptOf);
        if (releaser is not null) await ReleaseAsync(captures, releaser, releaseInterval, onReleaseError, ct, now);
    }

    /// <param name="captures">Those whose positions are saved, if they changed.</param>
    /// <param name="store">Where.</param>
    /// <param name="ct">Cancels.</param>
    /// <param name="receiptOf">The destination's receipt for the newest message of a database: asked after the position was taken, so never older.</param>
    public static async Task SaveAsync(IReadOnlyCollection<DatabaseCapture> captures, ICheckpointStore store, CancellationToken ct, Func<string, string?>? receiptOf = null)
    {
        var batch = new List<(DatabaseCapture Capture, Checkpoint Cp, long Loads)>();
        foreach (var c in captures)
        {
            var loads = c.LoadsAcknowledged;
            var pending = c.PendingCheckpoint();
            // rows of a load do not move the position, but they are acknowledged messages, too, that the destination may lose
            if (pending is null && loads != c.LoadsCovered && !c.Superseded && c.Durable is { } durable) pending = durable with { UpdatedAt = DateTimeOffset.UtcNow };
            if (pending is null) continue;
            batch.Add((c, pending with { Receipt = receiptOf?.Invoke(c.Name) ?? c.Durable?.Receipt }, loads)); // nothing acknowledged since the start: the old one still stands
        }
        if (batch.Count > 0)
        {
            await store.SaveAsync(batch.Select(b => b.Cp).ToArray(), ct);
            foreach (var (c, cp, loads) in batch) { c.MarkDurable(cp); c.LoadsCovered = loads; }
        }
    }

    /// <summary>Time that only goes forward, whatever is done to the clock: an interval is waited for, not set.</summary>
    public static DateTimeOffset Now => Started + System.Diagnostics.Stopwatch.GetElapsedTime(StartedTicks);
    private static readonly DateTimeOffset Started = DateTimeOffset.UtcNow;
    private static readonly long StartedTicks = System.Diagnostics.Stopwatch.GetTimestamp();

    /// <summary>
    /// Strictly behind what <see cref="SaveAsync"/> made durable, and not before it has been that for <paramref name="releaseInterval"/>: an
    /// acknowledgement may mean no more than that the destination has the event in memory (JetStream between two syncs). What it loses when its
    /// host loses power is then still in SQL Server's log, behind a stored position to go back to (<see cref="Checkpoint.Safe"/>).
    /// </summary>
    public static async Task ReleaseAsync(IReadOnlyCollection<DatabaseCapture> captures, ILogReleaser releaser, TimeSpan releaseInterval,
        Action<DatabaseCapture, Exception>? onReleaseError, CancellationToken ct, DateTimeOffset? at = null)
    {
        foreach (var c in captures)
        {
            var now = at ?? Now; // of this database: a release that waits in another one must not make its position look older than it is
            if (now < c.ReleaseRetryAt) continue;
            (Lsn Begin, Lsn Commit) target;
            if (releaseInterval > TimeSpan.Zero)
            {
                if (now - c.ReleasedAt >= releaseInterval && c.NeedsLook) c.Look(now);
                if (c.ReleasedByOthers || c.ReleaseDue is not { } due) continue;
                target = due;
            }
            else
            {
                if (c.ReleasedByOthers || c.Releasable is not { } newest || newest.Commit <= c.ReleasedThrough) continue;
                target = newest;
            }
            try
            {
                await releaser.ReleaseAsync(c.Database, target.Begin, target.Commit, ct);
                c.ReleasedThrough = target.Commit;
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                c.ReleaseRetryAt = (at ?? Now) + releaseInterval;
                onReleaseError?.Invoke(c, ex);
            }
        }
    }

    /// <summary>Those <see cref="ReleaseAsync"/> would do something for (the destination is asked about them first).</summary>
    public static IReadOnlyList<DatabaseCapture> Due(IReadOnlyCollection<DatabaseCapture> captures, TimeSpan releaseInterval, DateTimeOffset now) =>
        captures.Where(c => now >= c.ReleaseRetryAt && (releaseInterval > TimeSpan.Zero ? (!c.ReleasedByOthers && c.ReleaseDue is not null) || (now - c.ReleasedAt >= releaseInterval && c.NeedsLook)
            : !c.ReleasedByOthers && c.Releasable is { } r && r.Commit > c.ReleasedThrough)).ToList();
}
