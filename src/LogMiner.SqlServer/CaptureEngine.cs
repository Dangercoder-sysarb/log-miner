using System.Collections.Concurrent;
using System.Threading.Channels;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace LogMiner.SqlServer;

public sealed class CaptureOptions
{
    public required string ConnectionString { get; init; }
    public CaptureScope Scope { get; init; } = CaptureScope.CdcTrackedTables;
    public CaptureSettings Settings { get; init; } = new();
    /// <summary>Concurrent log readers (one SQL connection each). Databases are multiplexed over them.</summary>
    public int Workers { get; init; } = 8;
    public TimeSpan CheckpointInterval { get; init; } = TimeSpan.FromSeconds(1);
    /// <summary>How often each database's log is released with sp_repldone (always behind durable checkpoints).</summary>
    public TimeSpan ReleaseInterval { get; init; } = TimeSpan.FromSeconds(10);
    public bool ReleaseLog { get; init; } = true;
    /// <summary>Safety net: every database is re-read at this interval even without a signal.</summary>
    public TimeSpan SweepInterval { get; init; } = TimeSpan.FromSeconds(30);
    public TimeSpan DatabaseRefreshInterval { get; init; } = TimeSpan.FromSeconds(60);
    /// <summary>Include filter on database names (null = all CDC-enabled user databases).</summary>
    public Func<string, bool>? DatabaseFilter { get; init; }
    /// <summary>On-demand historical loads from logminer.dbo.snapshot_requests (null = API only).</summary>
    public SnapshotRequests? SnapshotRequests { get; init; }
    /// <summary>Durable record of gaps (null = log only).</summary>
    public IGapLog? Gaps { get; init; }
    /// <summary>The newest captured transaction of every database is held back as a bookmark. When the log it holds grows beyond this
    /// (heavy activity on tables that are not captured), it is released too.</summary>
    public int MaxHeldLogMb { get; init; } = 64;
    /// <summary>How often the held log's size and the bookmarks (someone else releasing the log) are checked.</summary>
    public TimeSpan HoldCheckInterval { get; init; } = TimeSpan.FromSeconds(60);
    /// <summary>Where the hold check's reading of every database's log goes (who holds how much, how full, the last log backup); null: nowhere.</summary>
    public LogHolds? LogHolds { get; init; }
    /// <summary>A statement run in every captured database once per <see cref="HeartbeatActionInterval"/> (Debezium's heartbeat.action.query); null: none.</summary>
    public string? HeartbeatActionQuery { get; init; }
    public TimeSpan HeartbeatActionInterval { get; init; }
    /// <summary>How long the statement may take in one database.</summary>
    public TimeSpan HeartbeatActionTimeout { get; init; } = TimeSpan.FromSeconds(10);
}

/// <summary>
/// Multiplexes every database of an instance over a small pool of log readers. A database is (re)queued when the activity
/// signal reports log writes for it, when a read returned a full batch, after a fault's back-off, or on the periodic sweep.
/// </summary>
public sealed class CaptureEngine(CaptureOptions options, ILogActivitySignal signal, EventEncoder encoder, ISink sink, ICheckpointStore checkpoints, ILogger? logger = null) : IAsyncDisposable
{
    private readonly ILogger _log = logger ?? NullLogger.Instance;
    private readonly ConcurrentDictionary<int, DatabaseCapture> _captures = new();
    private readonly Channel<DatabaseCapture> _queue = Channel.CreateUnbounded<DatabaseCapture>();
    private readonly SqlLogReleaser _releaser = new(options.ConnectionString);
    private readonly SqlSnapshotSource _snapshotSource = new(options.ConnectionString);
    private readonly ConcurrentDictionary<long, ActiveRequest> _activeRequests = new();
    private readonly ConcurrentDictionary<string, string> _notOpened = new();
    private readonly ConcurrentDictionary<string, byte> _notCompared = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _notComparedWhy = new(StringComparer.Ordinal); // logged once per run and database
    private readonly ConcurrentDictionary<string, byte> _receiptNotCheckedTold = new(StringComparer.Ordinal); // logged once per run and database, apart
    private long _serverStarted; // ticks of SQL Server's start when the run began (0: not known yet): a server that started again may have come back from older disks
    private readonly ConcurrentDictionary<string, DateTimeOffset> _missing = new(); // captured before, gone or closed now: looked for more often for a while
    private readonly ConcurrentDictionary<string, DatabaseCapture> _pumping = new(); // by name: what identifies a stream at the destination
    private CancellationTokenSource? _cts;
    private Task? _run;
    private readonly TaskCompletionSource _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile bool _refreshWanted;

    public IReadOnlyCollection<DatabaseCapture> Captures => _captures.Values.ToArray();
    /// <summary>What this engine's captures published, failed and recorded, also those that ended; and the gaps the engine records itself.</summary>
    public CaptureTotals Totals { get; } = new();
    public long SignalFailures { get; private set; }
    /// <summary>Reads that did not reach the log block they were started for (and were repeated).</summary>
    public long BellRetries { get; private set; }
    /// <summary>Databases whose log was released by someone else (last check). Changes will be lost if that goes on while the miner is behind.</summary>
    public IReadOnlyCollection<string> ForeignReleases { get; private set; } = [];
    /// <summary>Recent (queue wait, pump duration) samples in milliseconds, for diagnostics.</summary>
    public ConcurrentQueue<(double QueueMs, double PumpMs, int Rows, long SchemaLoads, string Db)> Samples { get; } = new();
    public ISink Sink => sink;
    /// <summary>Why no log is released at the moment: the destination does not hold what it acknowledged.</summary>
    public string? AuditProblem { get; private set; }
    /// <summary>Databases that were taken over without being compared with the destination (it could not tell, or holds nothing of the stream any more): a
    /// position that went back with the server is not noticed for them (<see cref="Reconciliation.ReconcileAsync"/>).</summary>
    public IReadOnlyCollection<string> NotCompared => _notCompared.Keys.ToArray();
    /// <summary>Databases that should be captured and cannot be opened (name, reason). They are tried again; SQL Server keeps their log.</summary>
    public IReadOnlyCollection<(string Database, string Reason)> NotOpened => _notOpened.Select(x => (x.Key, x.Value)).ToArray();
    /// <summary>Databases the filter includes that cannot be captured as they are (offline, read-only, CDC not enabled), as of the last refresh, and whether
    /// their CDC is enabled (sys.databases says so without opening the database: *measured*, also of one that is OFFLINE, RESTORING or READ_ONLY).</summary>
    public IReadOnlyCollection<(string Database, string Reason, bool CdcEnabled)> NotCapturable { get; private set; } = [];
    /// <summary>The reason in <see cref="NotCapturable"/> of a database whose CDC is not enabled (the others: its state, READ_ONLY, SNAPSHOT).</summary>
    public const string CdcNotEnabled = "CDC is not enabled";
    /// <summary>The longest a read-and-publish has been running: a destination or a server that does not answer.</summary>
    public (string Database, TimeSpan Since)? LongestPump =>
        _pumping.IsEmpty ? null : _pumping.Values.Select(c => (c.Name, System.Diagnostics.Stopwatch.GetElapsedTime(c.PumpStarted))).OrderByDescending(x => x.Item2).Select(x => ((string, TimeSpan)?)x).FirstOrDefault();
    /// <summary>Faults when a part of the engine has stopped that must not stop: the rest would go on without it and nobody would notice
    /// (no checkpoints, no retries, no doorbell). Never completes otherwise.</summary>
    public Task Failure => _failure.Task;
    /// <summary>Runs of the heartbeat action query (one per database and interval), and of them those that failed.</summary>
    public long HeartbeatActionRuns { get; private set; }
    public long HeartbeatActionFailures { get; private set; }
    /// <summary>The newest failure of the heartbeat action query (database: why), and when.</summary>
    public string? HeartbeatActionError { get; private set; }
    public DateTimeOffset? HeartbeatActionErrorAt { get; private set; }

    public async Task StartAsync(CancellationToken ct)
    {
        if (options.Scope != CaptureScope.CdcTrackedTables) // rows a page split moves are logged by a transaction of its own: they would be published as inserts, committed or not
            throw new NotSupportedException("only tables with CDC enabled can be captured");
        if (options.Workers < 1 || options.Settings.MaxRowsPerRead < 2 || options.Settings.MaxBatchEvents < 1 || options.Settings.MaxBufferedBytes < 1)
            throw new ArgumentException("Workers and MaxBatchEvents must be at least 1, MaxRowsPerRead at least 2 (a read starts with the last record of the one before)");
        if (options.CheckpointInterval <= TimeSpan.Zero || options.SweepInterval <= TimeSpan.Zero || options.HoldCheckInterval <= TimeSpan.Zero || options.DatabaseRefreshInterval <= TimeSpan.Zero)
            throw new ArgumentException("intervals must be positive");
        await sink.StartAsync(ct);
        if (encoder.DestinationsShared)
            _log.LogWarning("The destination template {Template} gives databases no destinations of their own: the destination cannot tell one database's changes from another's by where they are, " +
                            "so whether a server went back to an earlier state is told from the log alone (a position that went back with it is not noticed). Give {{db}} a part of its own", encoder.Options.DestinationTemplate);
        await RefreshDatabasesAsync(ct);
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = _cts.Token;
        var tasks = new List<Task>
        {
            SuperviseAsync("the doorbell", SignalLoopAsync, token),
            SuperviseAsync("checkpointing", CheckpointLoopAsync, token),
            SuperviseAsync("releasing log", ReleaseLoopAsync, token),
            SuperviseAsync("housekeeping", HousekeepingLoopAsync, token),
            SuperviseAsync("finding databases", RefreshLoopAsync, token),
            SuperviseAsync("historical load requests", SnapshotRequestLoopAsync, token),
            SuperviseAsync("the held log check", HoldLoopAsync, token),
            SuperviseAsync("the heartbeat action query", HeartbeatActionLoopAsync, token),
        };
        for (var i = 0; i < options.Workers; i++)
        {
            var id = i;
            tasks.Add(SuperviseAsync($"worker {id}", t => WorkerLoopAsync(id, t), token));
        }
        _run = Task.WhenAll(tasks);
    }

    /// <summary>Every loop handles the errors it expects and goes on. One that ends all the same takes the engine down loudly.</summary>
    private async Task SuperviseAsync(string what, Func<CancellationToken, Task> loop, CancellationToken ct)
    {
        Exception? error = null;
        try { await Task.Run(() => loop(ct), CancellationToken.None); }
        catch (Exception ex) { error = ex; }
        if (ct.IsCancellationRequested) return;
        _log.LogCritical(error, "{What} stopped; capture cannot go on without it", what);
        _failure.TrySetException(error ?? new InvalidOperationException($"{what} stopped"));
    }

    public async Task StopAsync()
    {
        if (_cts is null) return;
        await _cts.CancelAsync();
        // cancelling in-flight SqlClient commands surfaces as SqlException/InvalidOperationException, not only as
        // OperationCanceledException: after cancellation every loop exit is a clean stop
        try { if (_run is not null) await _run; }
        catch (Exception ex) when (_cts.IsCancellationRequested) { _log.LogDebug(ex, "loop ended during shutdown"); }
        try { await FlushAsync(releaseLog: false, CancellationToken.None); }
        catch (Exception ex) { _log.LogWarning(ex, "the final checkpoint could not be saved; what was published since the last one is published again"); }
        _cts.Dispose();
        _cts = null;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        await _releaser.DisposeAsync();
    }

    private void MarkDirty(DatabaseCapture c)
    {
        c.Dirty = true;
        if (c.TryMarkQueued()) _queue.Writer.TryWrite(c);
    }

    private bool IsCurrent(DatabaseCapture c) => _captures.TryGetValue(c.DatabaseId, out var current) && ReferenceEquals(current, c);

    /// <summary>The database was renamed, dropped, taken offline or restored. Whatever has its id or its name now is found by the next refresh.</summary>
    private void Superseded(DatabaseCapture c, Exception why)
    {
        c.Supersede();
        if (!_captures.TryRemove(KeyValuePair.Create(c.DatabaseId, c))) return;
        _missing[c.Name] = DateTimeOffset.UtcNow;
        _log.LogWarning("{Why}; looking for it again", why.Message);
        _refreshWanted = true;
    }

    private async Task SignalLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await foreach (var changed in signal.WatchAsync(ct))
                {
                    if (changed.Count == 0) { foreach (var c in _captures.Values) MarkDirty(c); continue; }
                    foreach (var (id, block) in changed)
                    {
                        if (!_captures.TryGetValue(id, out var c)) continue;
                        c.Ring(block);
                        MarkDirty(c);
                    }
                }
            }
            catch (Exception) when (ct.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                // Never degrade silently to the slow sweep: log loudly and restart the signal.
                SignalFailures++;
                _log.LogError(ex, "activity signal failed; restarting it (until then only the {Sweep} sweep detects changes)", options.SweepInterval);
                try { await Task.Delay(TimeSpan.FromSeconds(1), ct); } catch (OperationCanceledException) { return; }
            }
        }
    }

    private async Task WorkerLoopAsync(int id, CancellationToken ct)
    {
        SqlConnection? conn = null;
        try
        {
            await foreach (var c in _queue.Reader.ReadAllAsync(ct))
            {
                if (_failure.Task.IsCompleted) { c.ClearQueued(); continue; } // the run is ending: nothing more is read (a log that went back may not be the only one)
                var more = false;
                // one stream, one pump: a capture that was replaced may still be finishing its last one
                if (!_pumping.TryAdd(c.Name, c))
                {
                    c.ClearQueued();
                    _ = Task.Delay(50, ct).ContinueWith(_ => MarkDirty(c), ct, TaskContinuationOptions.OnlyOnRanToCompletion, TaskScheduler.Default);
                    continue;
                }
                c.PumpStarted = System.Diagnostics.Stopwatch.GetTimestamp();
                try
                {
                    if (!IsCurrent(c) || (c.State == CaptureState.Faulted && DateTimeOffset.UtcNow < c.RetryAt)) continue;
                    var started = System.Diagnostics.Stopwatch.GetTimestamp();
                    var queueMs = System.Diagnostics.Stopwatch.GetElapsedTime(c.QueuedAt, started).TotalMilliseconds;
                    c.Dirty = false;
                    if (conn is null || conn.State != System.Data.ConnectionState.Open)
                    {
                        var broken = conn;
                        conn = null;
                        if (broken is not null) await broken.DisposeAsync();
                        conn = new SqlConnection(options.ConnectionString);
                        await conn.OpenAsync(ct);
                        if (!await SameServerAsync(conn, ct)) continue; // the run ends: nothing more is read
                    }
                    var loadsBefore = c.SchemaLoads;
                    more = await c.PumpAsync(new EngineLogSource(conn, options.ConnectionString, options.Scope, Interlocked.Read(ref _serverStarted)), encoder, sink, options.Settings, ct, _snapshotSource, options.Gaps);
                    ReportGap(c);
                    if (c.SchemaLoads != loadsBefore && c.UntrackedTables.Count > 0)
                        _log.LogWarning("{Database}: {Count} user table(s) are NOT CDC-enabled and their changes are NOT captured: {Tables}. Enable CDC on them (or exclude the database).",
                            c.Name, c.UntrackedTables.Count, string.Join(", ", c.UntrackedTables.Take(20)));
                    if (c.SchemaLoads != loadsBefore)
                        foreach (var t in c.Schema?.Tables.Where(t => t.UnsupportedReason is not null).DistinctBy(t => t.ObjectId) ?? [])
                            _log.LogError("{Table} cannot be captured: {Why}. The first change to it will stop this database's stream.", t, t.UnsupportedReason);
                    Samples.Enqueue((queueMs, System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds, c.LastPumpRows, c.SchemaLoads - loadsBefore, c.Name));
                    while (Samples.Count > 200_000) Samples.TryDequeue(out _);
                }
                catch (Exception) when (ct.IsCancellationRequested) { return; } // shutdown, not a fault: the checkpoint is untouched
                catch (DatabaseChangedException ex)
                {
                    ReportGap(c);
                    Superseded(c, ex);
                }
                catch (LogWentBackException ex)
                {
                    // Its log ends before what it read: the database went back without a new incarnation (a whole-server restore), and the others may have gone
                    // back with it. Nothing more is published before the destination was asked what it holds: the run ends, and the next one compares every
                    // database before anything is sent (TakeOverAsync)
                    ReportGap(c);
                    c.SetFault(ex);
                    _log.LogCritical("{Database}: {Why}. The run ends; the next one compares every database with the destination before anything is sent", c.Name, ex.Message);
                    _failure.TrySetException(ex);
                }
                catch (Exception ex)
                {
                    _log.LogError(ex, "worker {Worker}: {Database} faulted; rewinding to its last durable checkpoint", id, c.Name);
                    ReportGap(c);
                    c.SetFault(ex);
                    if (ex is SqlException or InvalidOperationException && conn is not null)
                    {
                        try { await conn.DisposeAsync(); }
                        catch (Exception e) when (e is SqlException or InvalidOperationException) { _log.LogDebug(e, "closing a broken connection"); }
                        conn = null;
                    }
                }
                finally
                {
                    _pumping.TryRemove(c.Name, out _);
                    c.ClearQueued();
                    if (!IsCurrent(c)) { }
                    else if ((more || c.Dirty) && c.State != CaptureState.Faulted) MarkDirty(c);
                    else if (c.State != CaptureState.Faulted && c.RetryForBell() is { } wait)
                    {
                        BellRetries++;
                        _ = Task.Delay(wait, ct).ContinueWith(_ => MarkDirty(c), ct, TaskContinuationOptions.OnlyOnRanToCompletion, TaskScheduler.Default);
                    }
                }
            }
        }
        finally { if (conn is not null) await conn.DisposeAsync(); }
    }

    /// <summary>
    /// False when SQL Server started again since the run began (<see cref="EngineLogReader.ServerStartedSql"/>): it may have come back from
    /// older disks (a whole-server restore, a snapshot put back), and nothing may be read or released before every database was compared with the destination
    /// again. The run ends, and the next one compares (<see cref="TakeOverAsync"/>). Asked on every connection a worker opens, before a release, and at every
    /// refresh; every read says it, too (<see cref="EngineLogReader"/>: a connection the client opened again by itself is no new connection). Otherwise a
    /// capture that outlives the restore reads on from its position as soon as the log has grown past it.
    /// </summary>
    private async Task<bool> SameServerAsync(SqlConnection conn, CancellationToken ct)
    {
        await using var cmd = new SqlCommand($"SELECT {EngineLogReader.ServerStartedSql};", conn);
        var started = ((DateTime)(await cmd.ExecuteScalarAsync(ct))!).Ticks;
        var before = Interlocked.CompareExchange(ref _serverStarted, started, 0);
        if (before == 0 || before == started) return true;
        var ex = new LogWentBackException($"SQL Server started again since this run began (it started at {new DateTime(started):O}; when the run began, at {new DateTime(before):O}): " +
                                          "it may have come back from older disks");
        if (_failure.TrySetException(ex)) _log.LogCritical("{Why}. The run ends; the next one compares every database with the destination before anything is read or sent", ex.Message);
        return false;
    }

    private void ReportGap(DatabaseCapture c)
    {
        while (c.TryTakeNotice(out var notice)) _log.LogWarning("{Notice}", notice);
        while (c.TryTakeGap(out var gap))
        {
            if (gap.Continuity == LogContinuity.NewTable)
                _log.LogWarning("{Database}.{Table}: {Reason}. Policy: {Policy}.", c.Name, gap.Table, gap.Reason, options.Settings.OnGap);
            else
                _log.LogCritical("{Database} {Table}: CAPTURED CHANGES MAY BE MISSING after {After} (resumed at {Resumed}): {Reason}. Policy: {Policy}.",
                    c.Name, gap.Table, gap.AfterCommit, gap.ResumedAt, gap.Reason, options.Settings.OnGap);
        }
    }

    /// <summary>
    /// Keeps the bookmarks honest: releases one whose held log grew too large, and reports databases where somebody else (a CDC capture
    /// job, a Log Reader Agent, a manual sp_repldone) releases log behind the miner's back - while there is still time to stop it.
    /// </summary>
    private async Task HoldLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(options.HoldCheckInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                try { await CheckHoldsAsync(ct); }
                catch (Exception ex) when (!ct.IsCancellationRequested) { _log.LogWarning(ex, "checking the held log failed"); }
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    /// <summary>
    /// Debezium's heartbeat.action.query: a statement in every captured database once per interval, so that quiet databases have changes, too (it has to
    /// change a CDC-enabled table for that), which also keeps their bookmarks fresh. On a connection of its own, never a reader's; in the database's
    /// context with its identity checked as for every statement there, with a command timeout. A failure is counted and logged once a minute at most,
    /// and ends nothing. The statement never leaves a transaction open for the next database: an error ends it (XACT_ABORT), one it leaves open without an
    /// error is rolled back and counted as a failure, and after any failure the connection is given up (it is not pooled, so its session ends, and with it
    /// whatever a timeout left open).
    /// </summary>
    private async Task HeartbeatActionLoopAsync(CancellationToken ct)
    {
        if (options.HeartbeatActionQuery is not { } query || options.HeartbeatActionInterval <= TimeSpan.Zero)
        {
            try { await Task.Delay(Timeout.Infinite, ct); } catch (OperationCanceledException) { }
            return;
        }
        using var timer = new PeriodicTimer(options.HeartbeatActionInterval);
        var connectionString = new SqlConnectionStringBuilder(options.ConnectionString) { Pooling = false }.ConnectionString;
        SqlConnection? conn = null;
        async Task GiveUpAsync()
        {
            var broken = conn;
            conn = null;
            if (broken is null) return;
            try { await broken.DisposeAsync(); }
            catch (Exception e) when (e is SqlException or InvalidOperationException) { _log.LogDebug(e, "closing the heartbeat action query's connection"); }
        }
        var (reported, unreported) = (DateTimeOffset.MinValue, 0);
        try
        {
            do
            {
                foreach (var c in _captures.Values.ToArray())
                {
                    if (ct.IsCancellationRequested) return;
                    if (!IsCurrent(c) || c.Superseded) continue; // only for what is captured now
                    try
                    {
                        if (conn is not { State: System.Data.ConnectionState.Open })
                        {
                            await GiveUpAsync();
                            conn = new SqlConnection(connectionString);
                            await conn.OpenAsync(ct);
                        }
                        await using var cmd = DatabaseIdentity.Inside(conn, c.Database, query);
                        cmd.CommandText = "SET XACT_ABORT ON; " + cmd.CommandText +
                                          " IF @@TRANCOUNT > 0 BEGIN ROLLBACK; THROW 50006, N'the heartbeat action query left a transaction open: it was rolled back', 1; END";
                        cmd.CommandTimeout = Math.Max(1, (int)Math.Ceiling(options.HeartbeatActionTimeout.TotalSeconds));
                        await cmd.ExecuteNonQueryAsync(ct);
                        HeartbeatActionRuns++;
                    }
                    catch (SqlException ex) when (!ct.IsCancellationRequested && ex.Number is DatabaseIdentity.ChangedError or DatabaseIdentity.BusyError)
                    {
                        // another database by now, or one in single-user mode that the miner stays out of: not run, and its capture says so
                        await GiveUpAsync();
                    }
                    catch (Exception ex) when (!ct.IsCancellationRequested)
                    {
                        await GiveUpAsync();
                        HeartbeatActionRuns++;
                        HeartbeatActionFailures++;
                        var now = DateTimeOffset.UtcNow;
                        (HeartbeatActionError, HeartbeatActionErrorAt) = ($"{c.Name}: {ex.Message}", now);
                        if (now - reported < TimeSpan.FromMinutes(1)) { unreported++; continue; }
                        _log.LogWarning(ex, "the heartbeat action query failed in {Database} ({More} more failure(s) since the last report, {Failures} in all); capturing goes on", c.Name, unreported, HeartbeatActionFailures);
                        (reported, unreported) = (now, 0);
                    }
                }
            } while (await timer.WaitForNextTickAsync(ct));
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
        finally { await GiveUpAsync(); }
    }

    public async Task CheckHoldsAsync(CancellationToken ct)
    {
        await using var conn = new SqlConnection(options.ConnectionString);
        await conn.OpenAsync(ct);
        // one statement for every database's log: the metrics' sample, and the bookmarks that hold more than they may
        var logs = await LogHolds.QueryAsync(conn, ct);
        options.LogHolds?.Sample(logs, DateTimeOffset.UtcNow);
        var large = logs.Where(l => l.Wait == 6 && l.ActiveMb > options.MaxHeldLogMb && l.Min is not null).Select(l => (Id: l.DatabaseId, Min: l.Min!.Value)).ToList();
        foreach (var (id, min) in large)
        {
            if (!options.ReleaseLog || !_captures.TryGetValue(id, out var c)) continue;
            // SQL Server names one reason only: while log backups fail it may still say REPLICATION (measured). Unless the log begins at the bookmark
            // (in its VLF: truncation goes by VLF), something older holds it, and releasing the bookmark would free nothing - it would only leave a later
            // truncation unverifiable.
            if (c.Durable is { Held: true } held && min.Vlf < held.LastBeginLsn.Vlf) continue;
            if (c.RequestFullRelease())
                _log.LogInformation("{Database}: releasing the held-back transaction too (its log exceeds {Mb} MB and no captured change follows)", c.Name, options.MaxHeldLogMb);
        }

        var foreign = new List<string>();
        foreach (var c in _captures.Values)
        {
            var held = c.Durable;
            Lsn? oldest;
            try
            {
                // CDC disabled on one table, or a table that was never enabled: nothing that is captured says so
                if (c.TakeObjectsChanged()) { c.RefreshSchema(); MarkDirty(c); }
                if (c.Durable is not { Held: true }) continue;
                oldest = await ReplDoneClient.OldestUnreleasedAsync(conn, c.Database, ct);
            }
            catch (DatabaseChangedException ex) { Superseded(c, ex); continue; }
            catch (SqlException ex) when (conn.State == System.Data.ConnectionState.Open) { _log.LogWarning(ex, "{Database}: the bookmark cannot be checked", c.Name); continue; }
            if (held is not { Held: true } || ReplDoneClient.Explain(oldest, held) is not { } why || c.Durable != held) continue; // moved on meanwhile: check again next time
            foreign.Add(c.Name);
            _log.LogError("{Database}: {Why}. Changes will be lost if log is truncated before the miner reads it.", c.Name, why);
        }
        ForeignReleases = foreign;
    }

    private async Task CheckpointLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(options.CheckpointInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                try { await FlushAsync(releaseLog: false, ct); }
                catch (Exception) when (ct.IsCancellationRequested) { return; }
                catch (Exception ex)
                {
                    _log.LogError(ex, "checkpoint flush failed; the log is retained until it succeeds");
                }
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    /// <summary>Apart from the checkpoints: a release that has to wait in one database must not keep every database's position from being saved.</summary>
    private async Task ReleaseLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(options.CheckpointInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                // the run is ending: a position of a database that went back would release what the log holds of another history
                if (!options.ReleaseLog || _failure.Task.IsCompleted) continue;
                try
                {
                    // the point of no return: not on the strength of the acknowledgements alone
                    var due = CheckpointCoordinator.Due(Captures, options.ReleaseInterval, CheckpointCoordinator.Now);
                    if (due.Count == 0) continue;
                    // a position of a server that came back from older disks would release log of another history
                    await using (var conn = new SqlConnection(options.ConnectionString))
                    {
                        await conn.OpenAsync(ct);
                        if (!await SameServerAsync(conn, ct)) continue;
                    }
                    var problems = await sink.AuditAsync(due.Select(c => c.Name).ToHashSet(StringComparer.Ordinal), ct);
                    AuditProblem = problems.Count == 0 ? null : $"{problems.Count} database(s), e.g. {problems.First().Key}: {problems.First().Value}";
                    if (AuditProblem is not null)
                        _log.LogCritical("THE LOG OF {Count} DATABASE(S) IS NOT RELEASED, e.g. {Database}: {Problem}. SQL Server keeps everything since the last release; consumers may have lost events.", problems.Count, problems.First().Key, problems.First().Value);
                    await ReleaseAsync(due.Where(c => !problems.ContainsKey(c.Name)).ToList(), ct);
                    if (problems.Count > 0) await Task.Delay(TimeSpan.FromSeconds(5), ct);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested) { _log.LogError(ex, "releasing log failed; it is retained until it succeeds"); }
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    private Task ReleaseAsync(IReadOnlyCollection<DatabaseCapture> captures, CancellationToken ct) => CheckpointCoordinator.ReleaseAsync(captures, _releaser, options.ReleaseInterval,
        (c, ex) =>
        {
            if (ex is DatabaseChangedException) Superseded(c, ex);
            else _log.LogWarning(ex, "sp_repldone failed for {Database} (is a CDC capture job or Log Reader Agent running?)", c.Name);
        }, ct);

    private readonly SemaphoreSlim _flushing = new(1, 1); // two saves at a time could take a position back

    public async Task FlushAsync(bool releaseLog, CancellationToken ct)
    {
        await _flushing.WaitAsync(ct);
        try { await CheckpointCoordinator.SaveAsync(Captures, checkpoints, ct, sink.ReceiptOf); }
        finally { _flushing.Release(); }
        if (releaseLog) await ReleaseAsync(Captures, ct);
        foreach (var c in Captures) if (c.Dirty) MarkDirty(c); // e.g. a "Latest" start whose start point just became durable
    }

    private async Task HousekeepingLoopAsync(CancellationToken ct)
    {
        var tick = TimeSpan.FromMilliseconds(250);
        var sweepIndex = 0;
        var sweepDue = 0.0; // databases due since the last tick that swept one (fractions add up)
        var heartbeats = new HeartbeatSchedule();
        using var timer = new PeriodicTimer(tick);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                var now = DateTimeOffset.UtcNow;
                foreach (var c in _captures.Values)
                    if (c.State == CaptureState.Faulted && now >= c.RetryAt) MarkDirty(c);
                var all = _captures.Values.ToArray();
                // a quiet database is read when its heartbeat is due, not only at the sweep (an incremental read costs ~0.09 ms), spread as the sweep is
                foreach (var c in heartbeats.Due(all, options.Settings, tick)) MarkDirty(c);
                // Safety-net sweep, spread over the interval: a few databases per tick, so it never parks real changes behind
                // a queue of 1,200 no-op reads (measured: an all-at-once sweep pushed p99 latency from ~130 ms to ~420 ms).
                sweepDue += all.Length * tick.TotalMilliseconds / Math.Max(tick.TotalMilliseconds, options.SweepInterval.TotalMilliseconds);
                for (; sweepDue >= 1 && all.Length > 0; sweepDue--) MarkDirty(all[sweepIndex = (sweepIndex + 1) % all.Length]);
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    /// <summary>
    /// Finds databases to take over, and those that are over, apart from the housekeeping: a take-over asks the destination and the log (up to a minute per
    /// database on JetStream, two on SQL Server), and every tick that waited for it was a tick without heartbeats, the sweep and the retry of faulted
    /// databases (found by a review: one database the destination could not be asked about made every refresh one such ask, five seconds apart, and the
    /// heartbeats of every quiet database went stale). The wait is from the end of the refresh: a slow destination is not asked again at once.
    /// </summary>
    private async Task RefreshLoopAsync(CancellationToken ct)
    {
        var lastRefresh = DateTimeOffset.UtcNow;
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(250));
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                var now = DateTimeOffset.UtcNow;
                // sooner when one is known to have changed, or could not be opened
                foreach (var (name, since) in _missing) if (now - since > TimeSpan.FromMinutes(10)) _missing.TryRemove(name, out _);
                var wait = _refreshWanted ? TimeSpan.FromSeconds(1) : _notOpened.IsEmpty && _missing.IsEmpty ? options.DatabaseRefreshInterval : TimeSpan.FromSeconds(5);
                if (now - lastRefresh < (wait < options.DatabaseRefreshInterval ? wait : options.DatabaseRefreshInterval)) continue;
                _refreshWanted = false;
                try { await RefreshDatabasesAsync(ct); }
                catch (Exception ex) when (!ct.IsCancellationRequested) { _log.LogWarning(ex, "database refresh failed"); }
                lastRefresh = DateTimeOffset.UtcNow;
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    /// <summary>
    /// Queues a historical load of one table (schema.table) or, with <paramref name="table"/> null, of every captured table of the
    /// database. Runs interleaved with the live stream; returns the queued table snapshots.
    /// </summary>
    public IReadOnlyList<TableSnapshot> RequestSnapshot(string database, string? table, int chunkSize = 5000, string? snapshotId = null)
    {
        var c = FindCapture(database) ?? throw new InvalidOperationException($"{database} is not captured");
        if (c.Schema is null) throw new InvalidOperationException($"{database}: layouts not loaded yet (retry after its first read)");
        var id = snapshotId ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        var (queued, problems) = QueueSnapshots(c, table, chunkSize, id);
        if (queued.Count == 0) throw new InvalidOperationException(problems.Count > 0 ? string.Join("; ", problems) : $"{database}: no captured table {table}");
        return queued;
    }

    private DatabaseCapture? FindCapture(string database) =>
        _captures.Values.FirstOrDefault(x => string.Equals(x.Name, database, StringComparison.OrdinalIgnoreCase));

    private (List<TableSnapshot> Queued, List<string> Problems) QueueSnapshots(DatabaseCapture c, string? table, int chunkSize, string id)
    {
        var queued = new List<TableSnapshot>();
        var problems = new List<string>();
        var layouts = c.Schema!.Tables.GroupBy(l => l.ObjectId).Select(g => g.First())
            .Where(l => table is null || string.Equals($"{l.Schema}.{l.Table}", table, StringComparison.OrdinalIgnoreCase));
        foreach (var l in layouts)
        {
            if (l.Key.Count == 0) { problems.Add($"{l}: no primary key or unique clustered index"); continue; }
            var s = new TableSnapshot(l, $"{id}.{l.Schema}.{l.Table}", chunkSize);
            c.RequestSnapshot(s);
            queued.Add(s);
        }
        if (queued.Count > 0) MarkDirty(c);
        return (queued, problems);
    }

    /// <summary>A claimed snapshot_requests row: databases still to queue (layouts not loaded yet) and the queued table loads.</summary>
    private sealed class ActiveRequest(SnapshotRequest request)
    {
        public SnapshotRequest Request { get; } = request;
        public DateTimeOffset Claimed { get; } = DateTimeOffset.UtcNow;
        public HashSet<string> PendingDatabases { get; } = new(StringComparer.OrdinalIgnoreCase);
        public List<(DatabaseCapture Capture, TableSnapshot Snapshot)> Tables { get; } = [];
        public List<string> Problems { get; } = [];
    }

    private async Task SnapshotRequestLoopAsync(CancellationToken ct)
    {
        if (options.SnapshotRequests is not { } requests)
        {
            try { await Task.Delay(Timeout.Infinite, ct); } catch (OperationCanceledException) { }
            return;
        }
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        var ready = false;
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                try
                {
                    if (!ready) { await requests.EnsureSchemaAsync(ct); ready = true; } // retried until the state database answers
                    await ProcessSnapshotRequestsAsync(requests, ct);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    if (ready) _log.LogWarning(ex, "snapshot request polling failed");
                    else _log.LogWarning(ex, "snapshot requests table unavailable (retrying)");
                }
            }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }

    private async Task ProcessSnapshotRequestsAsync(SnapshotRequests requests, CancellationToken ct)
    {
        foreach (var req in await requests.ClaimAsync(ct))
        {
            var a = new ActiveRequest(req);
            if (req.Database == "*") foreach (var c in _captures.Values) a.PendingDatabases.Add(c.Name);
            else a.PendingDatabases.Add(req.Database);
            _activeRequests[req.Id] = a;
            _log.LogInformation("historical load {Id}: {Table} in {Dbs} database(s)", req.Id, req.Table ?? "all captured tables", a.PendingDatabases.Count);
        }
        foreach (var (id, a) in _activeRequests)
        {
            var all = a.Request.Database == "*";
            foreach (var db in a.PendingDatabases.ToArray())
            {
                var c = FindCapture(db);
                if (c is null)
                {
                    // it may be about to be captured again (a gap's resync is requested before that), or come back from maintenance
                    if (DateTimeOffset.UtcNow - a.Claimed < TimeSpan.FromMinutes(10)) continue;
                    if (!all) a.Problems.Add($"{db}: not captured");
                    a.PendingDatabases.Remove(db);
                    continue;
                }
                if (c.Schema is null) continue; // not read yet: queued on a later tick
                var (queued, problems) = QueueSnapshots(c, a.Request.Table, a.Request.ChunkSize, $"req{id}");
                a.Tables.AddRange(queued.Select(s => (c, s)));
                a.Problems.AddRange(problems);
                if (queued.Count == 0 && problems.Count == 0 && !all) a.Problems.Add($"{db}: no captured table {a.Request.Table}");
                a.PendingDatabases.Remove(db);
            }
            foreach (var (c, s) in a.Tables)
                if (!s.Done && !(_captures.TryGetValue(c.DatabaseId, out var current) && ReferenceEquals(current, c)))
                    s.Abandon("the database was removed or re-created during the load");
            var rows = a.Tables.Sum(t => t.Snapshot.RowsEmitted);
            // not before the stored receipts cover its last rows: what the destination loses of it after that is noticed at the next start
            var finished = a.PendingDatabases.Count == 0 && a.Tables.All(t => t.Snapshot.Done && (t.Snapshot.Failed || t.Capture.LoadsAreCovered));
            var problemsNow = a.Problems.Concat(a.Tables.Where(t => t.Snapshot.Failed).Select(t => $"{t.Capture.Name}.{t.Snapshot.Table.Schema}.{t.Snapshot.Table.Table}: {t.Snapshot.Error}")).ToList();
            string? status = !finished ? null
                : a.Tables.Count == 0 || a.Tables.All(t => t.Snapshot.Failed) ? "failed"
                : problemsNow.Count > 0 ? "partial" : "done";
            if (finished && a.Tables.Count == 0 && problemsNow.Count == 0) problemsNow.Add($"no captured table {a.Request.Table} in any database");
            var error = problemsNow.Count == 0 ? null : string.Join("; ", problemsNow);
            if (error is { Length: > 2000 }) error = error[..1990] + " ...";
            await requests.ReportAsync(id, rows, status, error, ct);
            if (finished)
            {
                _activeRequests.TryRemove(id, out _);
                if (status == "done") _log.LogInformation("historical load {Id} done: {Rows} rows from {Tables} table(s)", id, rows, a.Tables.Count);
                else _log.LogError("historical load {Id} {Status}: {Rows} rows from {Tables} table(s) - {Problems}. Consumers do NOT have all rows: request it again.", id, status, rows, a.Tables.Count, error);
            }
        }
    }

    /// <summary>
    /// No usable checkpoint: if the database has replicated transactions that were never released with sp_repldone it was being
    /// captured before (checkpoint lost, or a new host), so start from the oldest of them - SQL Server kept that log for us and
    /// nothing is skipped. Otherwise start at the end of the log. Also returns from where on transactions are known to be unreleased: the start point, which
    /// <see cref="DatabaseCapture"/> saves before it publishes anything (what committed before it was released already). Static for the tests that show it.
    /// </summary>
    internal static async Task<(StartPosition Start, Lsn HoldFrom)> ResolveStartAsync(SqlConnection conn, DatabaseRef database, StartPosition start, ILogger log, CancellationToken ct)
    {
        if (start != StartPosition.Latest && await ReplDoneClient.OldestUnreleasedAsync(conn, database, ct) is { } oldest)
        {
            if (start == StartPosition.Auto) log.LogInformation("{Database}: no checkpoint, resuming from SQL Server's oldest unreleased replicated transaction {Lsn}", database.Name, oldest);
            return (start == StartPosition.Auto ? StartPosition.Earliest : start, oldest);
        }
        await using var cmd = DatabaseIdentity.Held(conn, database, "SELECT log_end_lsn FROM sys.dm_db_log_stats(@dbid);");
        string? end;
        try { end = await cmd.ExecuteScalarAsync(ct) as string; }
        catch (SqlException ex) when (DatabaseIdentity.IsChanged(ex)) { throw new DatabaseChangedException(database, ex); }
        return (start == StartPosition.Auto ? StartPosition.Latest : start, end is null ? default : Lsn.Parse(end));
    }

    /// <summary>The record the database's log begins with now (log_min_lsn): where a read without a position starts.</summary>
    private static async Task<Lsn> OldestAsync(SqlConnection conn, DatabaseRef database, CancellationToken ct)
    {
        await using var cmd = DatabaseIdentity.Held(conn, database, "SELECT log_min_lsn FROM sys.dm_db_log_stats(@dbid);");
        string? oldest;
        try { oldest = await cmd.ExecuteScalarAsync(ct) as string; }
        catch (SqlException ex) when (DatabaseIdentity.IsChanged(ex)) { throw new DatabaseChangedException(database, ex); }
        return oldest is null ? throw new InvalidOperationException($"{database}: where its log begins is not known (is it offline?)") : Lsn.Parse(oldest);
    }

    /// <summary>
    /// Before anything is sent: does the destination still have what these positions stand for? It may have acknowledged messages it had in memory
    /// only and lost power (with or without this host), or have been restored from an older backup. Then the stream goes back, durably, and publishes from
    /// there again (<see cref="Reconciliation.AfterLoss"/>): to its safe position, or further back, to the newest change the destination still holds.
    /// </summary>
    /// <param name="positions">The stored positions of the databases that are taken over, by name; those that go back are replaced.</param>
    /// <param name="incarnations">Their incarnations now.</param>
    /// <param name="oldestOf">The record a database's log begins with now (log_min_lsn).</param>
    /// <param name="rewritten">Where those whose positions were written anew are added.</param>
    /// <param name="notChecked">Where those are added whose receipt the destination could not check (<see cref="ReceiptState.NotChecked"/>): they go on from
    /// their positions, not compared.</param>
    /// <param name="ct">Cancels.</param>
    /// <returns>Those that cannot be taken over now (name, why): their positions must not be used as they are, and nothing was written for them. Where
    /// their log begins could not be read, or their destination lost what it acknowledged and cannot be asked now how much.</returns>
    private async Task<Dictionary<string, string>> CheckReceiptsAsync(Dictionary<string, Checkpoint> positions, Dictionary<string, string> incarnations, Func<string, Task<Lsn>> oldestOf,
                                                                      HashSet<string> rewritten, List<string> notChecked, CancellationToken ct)
    {
        var notNow = new Dictionary<string, string>(StringComparer.Ordinal);
        var receipts = positions.Where(p => p.Value.Receipt is not null && incarnations.TryGetValue(p.Key, out var now) && Incarnations.SameDatabase(now, p.Value.Incarnation))
            .ToDictionary(p => p.Key, p => p.Value.Receipt!, StringComparer.Ordinal);
        if (receipts.Count == 0) return notNow;
        var states = await sink.VerifyAsync(receipts, ct);
        notChecked.AddRange(states.Where(s => s.Value == ReceiptState.NotChecked).Select(s => s.Key));
        var back = new List<Checkpoint>();
        var lastSaved = receipts.Keys.ToDictionary(name => name, name => positions[name].UpdatedAt, StringComparer.Ordinal);
        // how far back a destination went that lost what it acknowledged: its receipt says that it did, its newest change of the stream how far
        var lostReceipts = states.Where(s => s.Value == ReceiptState.Lost).Select(s => s.Key).ToList();
        var held = lostReceipts.Count == 0 ? new Dictionary<string, StreamHolding>()
            : await sink.NewestChangesAsync(lostReceipts.ToDictionary(name => name, name => encoder.QueryOf(name, positions[name].Incarnation, positions[name].Receipt, positions[name].LastCommitLsn) with { Lost = true },
                StringComparer.Ordinal), ct);
        var loadsSince = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
        foreach (var (name, state) in states.Where(s => s.Value is ReceiptState.Lost or ReceiptState.OtherDestination))
        {
            var cp = positions[name];
            var told = held.TryGetValue(name, out var holding);
            if (state == ReceiptState.Lost && holding?.Failure is { } failure)
            {
                // how much it lost cannot be asked now: going back to the safe position could leave what it lost before that unpublished
                notNow[name] = $"{sink.Name} does not have what it acknowledged, and how much it lost cannot be asked now: {failure}";
                continue;
            }
            var decision = state == ReceiptState.Lost ? Reconciliation.AfterLoss(cp, told, holding, encoder.Options.PartitionKey != PartitionKeyMode.Database) : new AfterLossDecision(cp.Rewound());
            // Where its log begins is read before anything is written for it: a database that cannot be looked at now (single-user, dropped, restored
            // since it was listed) is left for the next refresh, which writes its gap then, once, and the others are taken over all the same.
            Lsn oldest = default;
            if (decision.Position is null)
            {
                try { oldest = await oldestOf(name); }
                catch (Exception ex) when (ex is DatabaseChangedException or SqlException or InvalidOperationException && !ct.IsCancellationRequested)
                {
                    notNow[name] = ex.Message;
                    continue;
                }
            }
            if (state == ReceiptState.OtherDestination)
            {
                var why = $"the destination ({sink.Name}) is not the one this database was published to: what was published before is not there";
                _log.LogCritical("{Database}: {Why}", name, why);
                if (options.Gaps is not null)
                    await options.Gaps.RecordAsync(new CaptureGap(name, cp.Incarnation, cp.LastCommitLsn, cp.Safe?.CommitLsn ?? cp.LastCommitLsn, LogContinuity.Broken, why, DateTimeOffset.UtcNow), options.Settings.OnGap == GapPolicy.Resync, ct);
                Totals.GapRecorded();
            }
            if (decision.Position is { } earlier)
            {
                var safe = cp.Safe is { } s && earlier.LastCommitLsn == s.CommitLsn && earlier.RestartLsn == (s.Held ? s.CommitLsn : s.RestartLsn);
                var stays = earlier.LastCommitLsn == cp.LastCommitLsn && earlier.RestartLsn == cp.RestartLsn;
                _log.LogCritical("{Database}: {Sink} does not have what it acknowledged; publishing again from {Back}{How} (the position was {Position})", name, sink.Name, earlier.LastCommitLsn,
                    safe ? ", the safe position" : stays ? ", the position: it still holds every change up to it (its newest change of the stream is newer)"
                    : $", the transaction of the newest change it still has (it lost more than what was published since the safe position {cp.Safe?.CommitLsn.ToString() ?? "(none)"}), read again from {earlier.RestartLsn}", cp.LastCommitLsn);
                if (decision.Gap is { } extent)
                {
                    var why = $"the destination ({sink.Name}) lost what it had acknowledged, and {extent}";
                    _log.LogCritical("{Database}: CAPTURED CHANGES MAY BE MISSING: {Why}. Policy: {Policy}.", name, why, options.Settings.OnGap);
                    if (options.Gaps is not null)
                        await options.Gaps.RecordAsync(new CaptureGap(name, cp.Incarnation, default, earlier.RestartLsn, LogContinuity.Unknown, why, DateTimeOffset.UtcNow), options.Settings.OnGap == GapPolicy.Resync, ct);
                    Totals.GapRecorded();
                }
                else if (!safe && !stays && holding?.Newest is { } newest)
                {
                    // back further than the safe position, the log still reaching back: rows of loads are not in the log, and those that ended after the newest
                    // change it still has may be among what it lost (what ended before was stored before that change)
                    loadsSince[name] = ChangeFacts.Of(newest.Payload)?.CommitTime is { } t && DateTimeOffset.TryParse(t, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var at)
                        ? at - options.ReleaseInterval * 2 - TimeSpan.FromMinutes(1) : DateTimeOffset.MinValue;
                }
                positions[name] = earlier;
                back.Add(earlier);
                rewritten.Add(name);
            }
            else
            {
                // what began before the record the log begins with now may be gone (released by somebody else, also behind the position): the gap reaches
                // up to it, and reading starts there, so that a truncation before the first read is noticed, too
                var none = cp.Safe is not null || told; // it told: it holds no change of the stream any more
                var why = none ? "it holds no change of the stream any more" : "there is no safe position yet";
                _log.LogCritical("{Database}: {Sink} does not have what it acknowledged, and {Why}; publishing everything again that SQL Server still holds, from {Oldest}", name, sink.Name, why, oldest);
                if (options.Gaps is not null)
                    await options.Gaps.RecordAsync(new CaptureGap(name, cp.Incarnation, default, oldest, LogContinuity.Unknown,
                        none ? $"the destination ({sink.Name}) lost every change of the stream that it had acknowledged" : $"the destination ({sink.Name}) lost what it had acknowledged before there was a position to go back to", DateTimeOffset.UtcNow),
                        options.Settings.OnGap == GapPolicy.Resync, ct);
                Totals.GapRecorded();
                positions[name] = cp.StartingOver(oldest);
                back.Add(positions[name]);
                rewritten.Add(name);
            }
        }
        // the loads first: once the positions are saved nothing says any more that anything was lost
        var lost = states.Where(s => s.Value == ReceiptState.Lost && !notNow.ContainsKey(s.Key)).Select(s => s.Key).ToList();
        if (options.SnapshotRequests is { } requests && lost.Count > 0)
        {
            // what it lost it had got shortly before the last position was saved, or after; how long nothing ran since does not matter
            await requests.EnsureTableAsync(ct);
            await requests.RequestAgainAsync(lost, lost.Min(name => lastSaved[name]) - options.ReleaseInterval * 2 - TimeSpan.FromMinutes(1), ct);
            foreach (var (name, since) in loadsSince) await requests.RequestAgainAsync([name], since, ct);
        }
        if (back.Count > 0) await checkpoints.SaveAsync(back, ct);
        return notNow;
    }

    /// <summary>Adds captures for new (e.g. newly created tenant) databases and drops captures of removed ones.
    /// A database whose incarnation changed (restored / re-created) gets a fresh capture. One that cannot be opened (single-user, being
    /// restored, an unreadable replica) is tried again later and does not keep the others waiting.</summary>
    public async Task RefreshDatabasesAsync(CancellationToken ct)
    {
        var listed = new List<(int Id, string Name, string Created, bool Published)>();
        var found = new Dictionary<int, (string Name, string Incarnation, bool Published)>();
        var notCapturable = new List<(string, string, bool)>();
        var closed = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var conn = new SqlConnection(options.ConnectionString))
        {
            await conn.OpenAsync(ct);
            if (!await SameServerAsync(conn, ct)) return; // the run ends; the next one takes every database over again
            // only what is known about a database without touching it
            await using var cmd = new SqlCommand("""
                SELECT d.database_id, d.name, '-' + CONVERT(char(17), d.create_date, 121),
                       CASE WHEN d.state <> 0 THEN d.state_desc WHEN d.is_read_only = 1 THEN N'READ_ONLY' WHEN d.source_database_id IS NOT NULL THEN N'SNAPSHOT'
                            WHEN d.is_cdc_enabled = 0 THEN N'CDC is not enabled' END, CONVERT(bit, d.is_published | d.is_merge_published), CONVERT(bit, ISNULL(d.is_cdc_enabled, 1))
                FROM sys.databases d
                WHERE d.database_id > 4
                """, conn);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                var name = r.GetString(1);
                if (name == SelfTest.DatabaseName || !(options.DatabaseFilter?.Invoke(name) ?? true)) continue;
                if (!r.IsDBNull(3)) { if (options.DatabaseFilter is not null || r.GetString(3) != CdcNotEnabled) notCapturable.Add((name, r.GetString(3), r.GetBoolean(5))); }
                else listed.Add((r.GetInt32(0), name, r.GetString(2).Replace(" ", "", StringComparison.Ordinal), r.GetBoolean(4)));
            }
        }
        NotCapturable = notCapturable;
        SqlConnection? open = null;
        async Task<SqlConnection> OpenAsync()
        {
            if (open is { State: System.Data.ConnectionState.Open }) return open;
            if (open is not null) await open.DisposeAsync();
            open = new SqlConnection(options.ConnectionString);
            await open.OpenAsync(ct); // the server itself is gone: the whole refresh fails
            return open;
        }
        try
        {
            foreach (var (id, name, created, published) in listed)
            {
                // a capture that is running proves its recovery fork with every read (a restore in place shows there, not here); its generation is the stream's
                if (_captures.TryGetValue(id, out var c) && c.Name == name && Incarnations.Base(c.Incarnation).EndsWith(created, StringComparison.Ordinal)) { found[id] = (name, Incarnations.Base(c.Incarnation), published); continue; }
                var conn = await OpenAsync();
                try
                {
                    if (await DatabaseIdentity.RecoveryForkAsync(conn, id, name, ct) is { } fork) found[id] = (name, fork + created, published);
                    else closed[name] = "not started: it has no recovery fork to identify it by";
                }
                catch (Exception ex) when (ex is DatabaseChangedException or SqlException && !ct.IsCancellationRequested) { closed[name] = ex.Message; }
            }
            await TakeOverAsync(found, notCapturable, closed, OpenAsync, ct);
        }
        finally { if (open is not null) await open.DisposeAsync(); }
    }

    private async Task TakeOverAsync(Dictionary<int, (string Name, string Incarnation, bool Published)> found, List<(string, string, bool)> notCapturable, Dictionary<string, string> closed,
                                     Func<Task<SqlConnection>> openAsync, CancellationToken ct)
    {
        // first whatever is over: a stale capture must not save a position under a name that belongs to another database now
        foreach (var (id, c) in _captures.ToArray())
        {
            if (found.TryGetValue(id, out var now) && now.Name == c.Name && Incarnations.SameDatabase(now.Incarnation, c.Incarnation)) continue;
            c.Supersede();
            if (!_captures.TryRemove(KeyValuePair.Create(id, c))) continue;
            _missing[c.Name] = DateTimeOffset.UtcNow;
            if (found.ContainsKey(id)) _log.LogWarning("{Database}: the database was restored, re-created or renamed", c.Name);
            else _log.LogError("{Database} is NOT captured any more: {Why}", c.Name, notCapturable.FirstOrDefault(x => x.Item1 == c.Name).Item2 ?? "the database is gone, or excluded");
        }
        foreach (var name in _notOpened.Keys.Where(n => !closed.ContainsKey(n) && found.Values.All(f => f.Name != n)).ToArray()) _notOpened.TryRemove(name, out _);
        foreach (var (name, why) in closed)
        {
            if (_notOpened.TryAdd(name, why)) _log.LogError("{Database}: cannot be opened ({Why}), so it is NOT captured yet; trying again (SQL Server keeps its log meanwhile)", name, why);
            _notOpened[name] = why;
        }
        var positions = new Dictionary<string, Checkpoint>(StringComparer.Ordinal);
        foreach (var (id, (name, incarnation, _)) in found)
            if (!_captures.ContainsKey(id) && await checkpoints.LoadAsync(name, ct) is { } position) positions[name] = position;
        var refs = found.ToDictionary(f => f.Value.Name, f => new DatabaseRef(f.Key, f.Value.Name, f.Value.Incarnation), StringComparer.Ordinal);
        // before anything is sent: did a database go back without a new incarnation (a whole-server restore)? Then it goes on as a new generation of its
        // stream, saved before anything is published under it. One whose log cannot be asked is not started now: it may have gone back
        var (went, notChecked, notCompared) = await Reconciliation.ReconcileAsync(positions, refs.Where(r => positions.ContainsKey(r.Key)).ToDictionary(r => r.Key, r => r.Value, StringComparer.Ordinal),
            sink, cp => encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), new EngineLogHistory(options.ConnectionString), checkpoints, options.Gaps, options.Settings.OnGap, ct, options.Workers, Totals);
        var wentBack = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (name, why) in went)
        {
            _log.LogCritical("{Database}: IT WENT BACK TO AN EARLIER STATE, recorded as a gap: {Why}. Policy: {Policy}.", name, why, options.Settings.OnGap);
            wentBack.Add(name);
        }
        var held = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, error) in notChecked)
        {
            positions.Remove(name);
            held[name] = error.Message;
            if (_notOpened.TryAdd(name, error.Message)) _log.LogError(error, "{Database}: it cannot be told whether it went back to an earlier state, so it is NOT captured yet; trying again (SQL Server keeps its log meanwhile)", name);
            _notOpened[name] = error.Message;
        }
        var compared = positions.Keys.ToList();
        var rewritten = new HashSet<string>(StringComparer.Ordinal);
        var receiptsNotChecked = new List<string>();
        foreach (var (name, why) in await CheckReceiptsAsync(positions, found.Values.ToDictionary(f => f.Name, f => f.Incarnation, StringComparer.Ordinal), async name => await OldestAsync(await openAsync(), refs[name], ct), rewritten,
                     receiptsNotChecked, ct))
        {
            // its destination does not have what its position names, and where to go on from could not be read, or how much it lost cannot be asked: not
            // from that position, ever
            positions.Remove(name);
            held[name] = why;
            if (_notOpened.TryAdd(name, why)) _log.LogError("{Database}: cannot be taken over now ({Why}), so it is NOT captured yet; trying again (SQL Server keeps its log meanwhile)", name, why);
            _notOpened[name] = why;
        }
        // Not one whose position the receipts' check wrote anew (another destination, or one that lost what it acknowledged): it goes on from there, with a
        // gap when it lost more than it can publish again, and what the destination holds then is compared at the next start (found by a review: after a
        // switch to another sink every database was NOT COMPARED for the life of the process, "although it acknowledged messages", which that one never had).
        // Nor one that is not taken over now. Also one whose receipt the destination could not check, since it removes messages by itself (a stream that is not
        // supported): it goes on from its position, and a loss of the destination's is not noticed for it (found by a review: that was said nowhere, while
        // docs/nats.md promised NOT COMPARED).
        foreach (var name in compared) _notCompared.TryRemove(name, out _);
        var receiptsUnchecked = receiptsNotChecked.Where(n => positions.ContainsKey(n) && !rewritten.Contains(n)).ToList();
        var uncompared = notCompared.Where(n => positions.ContainsKey(n.Database) && !rewritten.Contains(n.Database)).ToList();
        foreach (var name in receiptsUnchecked) _notCompared[name] = 0;
        foreach (var (name, _) in uncompared) _notCompared[name] = 0;
        // Once per run and database, the first few by name and the rest counted, in two lists: first those whose receipt the destination could not check, as a
        // loss of the destination's is not noticed for them; then those it said nothing comparable of, whatever the reason (after a while without changes every
        // database of a stream with a MaxAge is among these: a database with a rarer reason past the first five is only counted, the health line says so). Found by a review: the first were named only while fewer than five of the others were not compared in the
        // same take-over, and one in both lists only with the other reason.
        var fresh = receiptsUnchecked.Where(n => _receiptNotCheckedTold.TryAdd(n, 0)).ToList();
        foreach (var name in fresh.Take(5))
            _log.LogWarning("{Database}: NOT COMPARED with the destination: {Sink} does not hold the message of its receipt any more and removes messages by itself, so whether it lost what it acknowledged " +
                            "cannot be told; it goes on from its position, and a loss of the destination's is not noticed for it", name, sink.Name);
        if (fresh.Count > 5)
            _log.LogWarning("{Count} database(s) in all were not compared with the destination, as it does not hold the message of their receipts any more and removes messages by itself (the first ones above; " +
                            "NotCompared in health): a loss of the destination's is not noticed for them", fresh.Count);
        var freshOthers = uncompared.Where(n => _notComparedWhy.TryAdd(n.Database, n.Why)).ToList();
        foreach (var (name, why) in freshOthers.Take(5))
            _log.LogWarning("{Database}: NOT COMPARED with the destination: {Why}; whether the server went back to an earlier state is told from the log alone (a position that went back with it is not noticed)", name, why);
        if (freshOthers.Count > 5)
            _log.LogWarning("{Count} database(s) in all were not compared with the destination, as it said nothing comparable of them (the first ones above; NotCompared in health): a position that went back with the server " +
                            "is not noticed for them", freshOthers.Count);
        foreach (var (id, (name, incarnation, published)) in found)
        {
            if (_captures.ContainsKey(id) || held.ContainsKey(name)) continue;
            var database = new DatabaseRef(id, name, incarnation);
            var cp = positions.GetValueOrDefault(name);
            StartPosition start;
            Lsn holdFrom;
            if (cp is not null && Incarnations.SameDatabase(cp.Incarnation, incarnation))
            {
                (start, holdFrom) = (options.Settings.StartPosition, default);
                // it went back: it reads what its log still has, and what began before SQL Server's oldest unreleased transaction may have been released
                // (by the miner, before the restore): not held, as without a position
                if (wentBack.Contains(name))
                {
                    try { holdFrom = await ReplDoneClient.OldestUnreleasedAsync(await openAsync(), database, ct) ?? default; }
                    catch (Exception ex) when (ex is DatabaseChangedException or SqlException && !ct.IsCancellationRequested) { _log.LogWarning(ex, "{Database}: SQL Server's oldest unreleased transaction cannot be read", name); }
                }
            }
            else
            {
                var open = await openAsync();
                try { (start, holdFrom) = await ResolveStartAsync(open, database, options.Settings.StartPosition, _log, ct); }
                catch (Exception ex) when (ex is DatabaseChangedException or SqlException && !ct.IsCancellationRequested)
                {
                    if (_notOpened.TryAdd(name, ex.Message)) _log.LogError(ex, "{Database}: cannot be opened, so it is NOT captured yet; trying again (SQL Server keeps its log meanwhile)", name);
                    _notOpened[name] = ex.Message;
                    continue;
                }
            }
            if (_notOpened.TryRemove(name, out _)) _log.LogInformation("{Database}: opened", name);
            if (published) _log.LogError("{Database} is published for replication: its log is the Log Reader Agent's to release, so the miner does not release it and cannot keep it either", name);
            var c = new DatabaseCapture(id, name, incarnation, cp, start, holdFrom) { ReleasedByOthers = published, Totals = Totals };
            if (c.DiscardedCheckpoint is { } old)
            {
                _log.LogCritical("{Database}: ignoring checkpoint of incarnation {Old} (now {New}): the database was restored or re-created, its contents no longer follow from the published events. " +
                                 "Capture restarts at {Start}; policy: {Policy}.", name, old.Incarnation, incarnation, start, options.Settings.OnGap);
                if (options.Gaps is not null)
                    await options.Gaps.RecordAsync(new CaptureGap(name, incarnation, old.LastCommitLsn, default, LogContinuity.Broken,
                        $"the database was restored or re-created (was {old.Incarnation})", DateTimeOffset.UtcNow), options.Settings.OnGap == GapPolicy.Resync, ct);
                Totals.GapRecorded(); // (counted in no capture: /metrics and the health line read the totals)
            }
            _captures[id] = c;
            _missing.TryRemove(name, out _);
            MarkDirty(c);
        }
    }
}
