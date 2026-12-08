using System.Text.RegularExpressions;
using LogMiner.Capture;
using LogMiner.Hosting;
using LogMiner.Pipeline;
using LogMiner.Sinks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace LogMiner.SqlServer;

/// <summary>The SQL Server source ("sqlserver", the default): every included database of one instance, read from its transaction log.</summary>
public sealed class SqlServerSourceProvider : ISourceProvider
{
    private LogHolds? _holds;
    private TimeSpan _holdCheck;
    private AvailabilityGroupCheck? _availability;

    public string Type => "sqlserver";

    /// <summary>What would lose events or never work, whatever the state of the world.</summary>
    public string? Problem(SourceContext context)
    {
        var s = Settings(context);
        if (s.State.Type == StateStoreType.SqlServer && context.AcknowledgedLocally)
            return "State=SqlServer with Spool.AckOn=Spooled would release SQL Server's log behind a local-only copy: losing this host's disk could lose events. Use Spool.AckOn=Delivered, or State=File for host-local mode.";
        if (s.Scope != CaptureScope.CdcTrackedTables) return $"Scope {s.Scope} is not supported: only tables with CDC enabled can be captured";
        if (s.Workers < 1 || s.MaxRowsPerRead < 2) return "Workers must be at least 1 and MaxRowsPerRead at least 2";
        if (s.CheckpointIntervalMs < 1 || s.SweepIntervalSeconds < 1 || s.ReleaseIntervalMs < 0) return "CheckpointIntervalMs and SweepIntervalSeconds must be positive, ReleaseIntervalMs not negative";
        if (s.HoldCheckIntervalSeconds < 1) return "HoldCheckIntervalSeconds must be at least 1";
        if (s.Signal.FullPollIntervalMs < 1 || s.Signal.HotPollIntervalMs < 1) return "the doorbell's poll intervals must be positive";
        if (string.IsNullOrWhiteSpace(s.ServerName)) return "ServerName is not set: set LogMiner__ServerName, the same in every instance (pod) that captures this SQL Server (it names the lease, the positions and the subjects)";
        if (EventEncoder.TemplateProblem(s.Routing.DestinationTemplate) is { } template) return template;
        if (HeartbeatProblem(s) is { } heartbeat) return heartbeat;
        _ = SqlTarget.Resolve(s, OperatingSystem.IsWindows()); // an ArgumentException names the setting that is wrong
        return null;
    }

    public const int MaxHeartbeatIntervalSeconds = 3600;

    /// <summary>Only what is used is checked: with heartbeats off (the default) a template of four parts for tables is as good as before.</summary>
    private static string? HeartbeatProblem(SqlServerSourceSettings s)
    {
        var h = s.Heartbeat;
        if (h.IntervalSeconds < 0) return "Heartbeat:IntervalSeconds must not be negative (0: no heartbeats)";
        // more than a dead man's switch can use; and the action query's timer would end the engine above 49 days
        if (h.IntervalSeconds > MaxHeartbeatIntervalSeconds) return $"Heartbeat:IntervalSeconds must be at most {MaxHeartbeatIntervalSeconds} (an hour)";
        if (h.IntervalSeconds == 0)
            return string.IsNullOrWhiteSpace(h.ActionQuery) ? null : "Heartbeat:ActionQuery runs once per Heartbeat:IntervalSeconds, which is 0 (off): set an interval, or remove the query";
        if (h.ActionQueryTimeoutSeconds < 1) return "Heartbeat:ActionQueryTimeoutSeconds must be at least 1";
        return EventEncoder.HeartbeatTemplateProblem(h.DestinationTemplate, s.Routing.DestinationTemplate) is { } why ? $"Heartbeat:DestinationTemplate: {why}" : null;
    }

    public string? Describe(SourceContext context) => $"SQL Server: {SqlTarget.Describe(SqlTarget.Resolve(Settings(context), OperatingSystem.IsWindows()))}";

    public ISource Create(SourceContext context)
    {
        var s = Settings(context);
        // one for the process: how long a database has been held does not start over with a run (settings are read once)
        var holds = LazyInitializer.EnsureInitialized(ref _holds, () =>
        {
            _holdCheck = TimeSpan.FromSeconds(Math.Max(1, s.HoldCheckIntervalSeconds));
            return new LogHolds(s.MaxHeldLogMb, SqlServerSource.BuildFilter(s.Databases, s.ExcludeDatabases));
        });
        var target = SqlTarget.Resolve(s, OperatingSystem.IsWindows());
        // one for the process too: a database in an availability group is said once per process, not per run
        var availability = LazyInitializer.EnsureInitialized(ref _availability, () => AvailabilityGroupCheck.ForServer(target));
        return new SqlServerSource(s, target, context, holds, availability);
    }

    /// <summary>The log of the databases, from the newest sample of the process (every run samples it as it starts, the standby while it waits, the engine while
    /// it captures): in every phase, also while a run starts over with nothing captured, when the log may grow most.</summary>
    public IReadOnlyList<SourceMetric> Metrics(SourceContext context) =>
        SqlServerSource.Fresh(Volatile.Read(ref _holds), _holdCheck) is { } log ? SqlServerSource.LogMetrics(log) : [];

    /// <summary>The settings, from the top of the section "LogMiner". A value that cannot be converted raises the binder's InvalidOperationException,
    /// which names the setting.</summary>
    public static SqlServerSourceSettings Settings(SourceContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return context.Settings.Get<SqlServerSourceSettings>() ?? new();
    }
}

/// <summary>
/// One run of the SQL Server source: the state store and its lease (or a file), the self-test, the doorbell and the capture engine over every
/// included database of the instance. The engine starts the sink once the lease is held. The log of the included databases is sampled from the start of
/// the run, also while it waits for the lease: the standby says who holds the log while the active instance is gone or stuck. Once the engine has taken the
/// databases over, whether one of them is in an availability group, or the instance is a failover cluster instance, is asked, and again every few minutes while
/// the run lasts (<paramref name="availability"/>).
/// </summary>
public sealed class SqlServerSource(SqlServerSourceSettings settings, string connectionString, SourceContext context, LogHolds? holds = null, AvailabilityGroupCheck? availability = null) : ISource
{
    private readonly ILogger _log = context.Log;
    private readonly LogHolds _holds = holds ?? new LogHolds(settings.MaxHeldLogMb, BuildFilter(settings.Databases, settings.ExcludeDatabases));
    private readonly AvailabilityGroupCheck _availability = availability ?? AvailabilityGroupCheck.ForServer(connectionString);
    /// <summary>The check of availability groups this run makes (the provider gives every run of the process the same one).</summary>
    internal AvailabilityGroupCheck Availability => _availability;
    private readonly TimeSpan _holdCheck = TimeSpan.FromSeconds(Math.Max(1, settings.HoldCheckIntervalSeconds));
    private CaptureEngine? _engine;
    private DoorbellSignal? _signal;
    private ICheckpointStore? _checkpoints;
    private SqlStateStore? _sqlState;
    private TimeSpan _heartbeats;
    private DateTimeOffset? _leaseAcquired;
    private CancellationTokenSource? _sampling;
    /// <summary>Ends the run's checks of availability groups.</summary>
    private CancellationTokenSource? _watching;
    /// <summary>Databases of logminer's in an availability group at this run's last check; -1: none has answered in this run, or the last one did not (a count
    /// of the run before, the check being the process's, would say more than is known: found by a review).</summary>
    private int _inGroup = -1;
    /// <summary>The destination of the run, for the health line.</summary>
    private ISink? _sink;

    public async Task<int?> StartAsync(ISink sink, ISourceHost host, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(host);
        // for the whole run: while this waits for the lease and while it starts it is what says how the log is; while the engine captures it fills in for the
        // engine's hold check. Not linked to ct, so it holds no registration and has nothing to dispose; a start that does not capture ends it at once
        var sampling = _sampling = new CancellationTokenSource();
        _ = SampleLogAsync(sampling.Token, ct);
        var capturing = false;
        try
        {
            var exit = await StartCoreAsync(sink, host, ct);
            capturing = exit is null;
            return exit;
        }
        finally
        {
            // ends the waiting between samples, not a sample under way: that one finishes by itself (it writes only the process's LogHolds), so neither does
            // a run that fails at once lose it nor does a start (a takeover) wait for it
            if (!capturing) sampling.Cancel();
        }
    }

    /// <summary>
    /// One statement of master per hold check interval (what the hold check asks): never fails the run. While this run does not capture (it waits for the
    /// lease, it starts) nobody else names the worst databases in the log, so this writes the log's part of the health line. While the engine captures, its
    /// hold check samples, and this only fills in when that has not happened for an interval (a round of bookmark checks that takes long, with many
    /// databases), so that the sample does not go stale and the log's series do not go away. <paramref name="stop"/> ends the waiting, not a sample under way:
    /// a run that fails at once (NATS gone) must not cancel the only sample it took. <paramref name="ct"/>: the process stops.
    /// </summary>
    private async Task SampleLogAsync(CancellationToken stop, CancellationToken ct)
    {
        var failing = false;
        var health = TimeSpan.FromSeconds(Math.Max(1, settings.HealthLogIntervalSeconds));
        try
        {
            using var timer = new PeriodicTimer(_holdCheck);
            do
            {
                var capturing = _engine is not null;
                if (capturing && _holds.Latest is { } latest && DateTimeOffset.UtcNow - latest.At < _holdCheck) continue; // the hold check sampled
                try
                {
                    var log = await _holds.SampleAsync(connectionString, ct);
                    failing = false;
                    if (!capturing && _holds.HealthDue(log.At, health)) LogTheLog(log, release: null);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    if (!failing) _log.LogWarning("the log of the databases cannot be sampled (who holds it, how much): {Error}; trying again every {Seconds} s", ex.Message, _holdCheck.TotalSeconds);
                    failing = true;
                }
            } while (await timer.WaitForNextTickAsync(stop));
        }
        catch (Exception) when (stop.IsCancellationRequested || ct.IsCancellationRequested) { } // stopping: whatever a cancelled command throws
    }

    private async Task<int?> StartCoreAsync(ISink sink, ISourceHost host, CancellationToken ct)
    {
        var s = settings;
        IGapLog gaps = new FileGapLog(Path.Combine(Path.GetDirectoryName(Path.GetFullPath(s.State.File))!, "gaps.jsonl"));
        if (s.State.Type == StateStoreType.SqlServer)
        {
            var stateCs = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = s.State.Database, ApplicationName = "logminer-state" }.ConnectionString;
            _checkpoints = _sqlState = new SqlStateStore(stateCs, s.ServerName);
            await _sqlState.EnsureSchemaAsync(ct);
            var gapLog = new SqlGapLog(stateCs, s.ServerName);
            await gapLog.EnsureSchemaAsync(ct);
            await new SnapshotRequests(stateCs, s.ServerName).EnsureTableAsync(ct); // a gap's resync is requested there
            gaps = gapLog;
            var selfTests = new SelfTestLog(stateCs, s.ServerName);
            await selfTests.EnsureSchemaAsync(ct);
            _log.LogInformation("waiting for the lease {Resource} (another instance may be active)", _sqlState.Resource);
            await _sqlState.AcquireLeaseAsync(() =>
            {
                host.Standby();
                _log.LogDebug("standby: lease held by another instance");
            }, ct);
            _leaseAcquired = DateTimeOffset.UtcNow;
            host.Starting("lease acquired, starting");
            _log.LogInformation("lease acquired: this instance is active");
            if (await VerifyServerAsync(selfTests, ct) is { } exit) return exit; // under the lease: only one instance uses the scratch database
        }
        else
        {
            if (await VerifyServerAsync(null, ct) is { } exit) return exit;
            _checkpoints = new FileCheckpointStore(s.State.File);
        }
        var onGap = s.OnGap;
        if (_sqlState is null && onGap == GapPolicy.Resync)
        {
            onGap = GapPolicy.Continue; // there is nowhere to request it
            _log.LogWarning("positions are kept in a file, so a gap cannot request a historical load by itself (OnGap: Resync): load the tables again when one is reported");
        }
        if (s.Routing.PartitionKey != PartitionKeyMode.Database)
            _log.LogWarning("messages are in order per {Key} only: consumers cannot compare positions (commit_lsn, seq) of a whole database, and historical loads cannot be verified", s.Routing.PartitionKey);
        var interval = TimeSpan.FromSeconds(Math.Max(0, s.Heartbeat.IntervalSeconds));
        var actionQuery = string.IsNullOrWhiteSpace(s.Heartbeat.ActionQuery) ? null : s.Heartbeat.ActionQuery;
        _heartbeats = interval;
        if (interval > TimeSpan.Zero && context.AcknowledgedLocally)
        {
            // the acknowledgement of what came before would only mean "on this host's disk": the heartbeat's claim would be false at the destination
            _heartbeats = TimeSpan.Zero;
            _log.LogWarning("heartbeats are off: the spool acknowledges what is on this host's disk (Sink:Spool:AckOn=Spooled), and a heartbeat would claim that the destination has it{Action}",
                actionQuery is null ? "" : " (the heartbeat action query still runs)");
        }
        var encoder = new EventEncoder(new EncoderOptions
        {
            ServerName = s.ServerName, DestinationTemplate = s.Routing.DestinationTemplate, PartitionKey = s.Routing.PartitionKey, HeartbeatDestinationTemplate = s.Heartbeat.DestinationTemplate,
        });
        _signal = new DoorbellSignal(new DoorbellOptions
        {
            ConnectionString = connectionString,
            Push = s.Signal.Push,
            DispatchInterval = TimeSpan.FromMilliseconds(Math.Max(1, s.Signal.DispatchIntervalMs)),
            SessionName = s.Signal.EventSession is { Length: > 0 } name ? name : DoorbellOptions.DefaultSessionName(s.ServerName),
            AuditInterval = TimeSpan.FromMilliseconds(Math.Max(100, s.Signal.AuditIntervalMs)),
            FullPollInterval = TimeSpan.FromMilliseconds(s.Signal.FullPollIntervalMs),
            HotPollInterval = TimeSpan.FromMilliseconds(s.Signal.HotPollIntervalMs),
            HotWindow = TimeSpan.FromSeconds(s.Signal.HotWindowSeconds),
        }, context.Loggers.CreateLogger<DoorbellSignal>());
        _engine = new CaptureEngine(new CaptureOptions
        {
            ConnectionString = connectionString,
            Scope = s.Scope,
            Settings = new CaptureSettings
            {
                StartPosition = s.StartPosition, MaxRowsPerRead = s.MaxRowsPerRead, MaxBufferedBytes = Math.Max(1, s.MaxBufferedMb) * 1024L * 1024, OnGap = onGap, HeartbeatInterval = _heartbeats,
                OnPublished = host.Published,
            },
            HeartbeatActionQuery = actionQuery,
            HeartbeatActionInterval = interval,
            HeartbeatActionTimeout = TimeSpan.FromSeconds(Math.Max(1, s.Heartbeat.ActionQueryTimeoutSeconds)),
            Gaps = gaps,
            MaxHeldLogMb = s.MaxHeldLogMb,
            HoldCheckInterval = _holdCheck,
            LogHolds = _holds,
            Workers = s.Workers,
            CheckpointInterval = TimeSpan.FromMilliseconds(s.CheckpointIntervalMs),
            ReleaseInterval = TimeSpan.FromMilliseconds(s.ReleaseIntervalMs),
            ReleaseLog = s.ReleaseLog,
            SweepInterval = TimeSpan.FromSeconds(s.SweepIntervalSeconds),
            DatabaseFilter = BuildFilter(s.Databases, s.ExcludeDatabases),
            SnapshotRequests = s.State.Type == StateStoreType.SqlServer
                ? new SnapshotRequests(new SqlConnectionStringBuilder(connectionString) { InitialCatalog = s.State.Database }.ConnectionString, s.ServerName)
                : null,
        }, _signal, encoder, sink, _checkpoints!, context.Loggers.CreateLogger<CaptureEngine>());

        _log.LogInformation("logminer starting: server {Server}, sink {Sink}, scope {Scope}, start {Start}", s.ServerName, sink.Name, s.Scope, s.StartPosition);
        await _engine.StartAsync(ct);
        _log.LogInformation("capturing {Count} databases", _engine.Captures.Count);
        // A destination that removes messages by itself (a JetStream stream with interest or work-queue retention or a limit per subject) is not supported: said at
        // every start and in every health line, as of the last time its configuration was read (found by a review: it was accepted without a word).
        _sink = sink;
        if (sink.UnsupportedRetention is { } removes) _log.LogError("{Sink}: {Unsupported}", sink.Name, removes);
        // Availability groups and failover cluster instances are not supported yet, and that must not be found out in production: asked after the take-over and
        // every few minutes while the run lasts (a database joins a group, or comes online in one, without SQL Server starting again), as a task of its own with
        // a timeout of its own that cannot fail, delay or block the run (docs/design.md). It changes nothing of the capture.
        var state = s.State.Type == StateStoreType.SqlServer ? s.State.Database : null;
        var (engine, watching) = (_engine, _watching = new CancellationTokenSource());
        _ = Task.Run(() => _availability.WatchAsync(() => Included(engine), state, _log, n => Volatile.Write(ref _inGroup, n ?? -1), watching.Token, ct), CancellationToken.None);
        if (_heartbeats > TimeSpan.Zero)
        {
            _log.LogInformation("heartbeats: one per database every {Seconds} s when its stream has caught up, on {Template}", s.Heartbeat.IntervalSeconds, s.Heartbeat.DestinationTemplate);
            if (sink.HeartbeatRetention is { } kept)
            {
                // measured: a heartbeat of a database with a name of a usual length takes 518 bytes in a JetStream stream (file storage, nats-server 2.15.3)
                var perDay = 86400.0 / s.Heartbeat.IntervalSeconds;
                _log.LogWarning("heartbeats: {Retention}. With {Databases} databases that is about {Megabytes:F0} MB a day ({PerDay:F0} heartbeats of ~520 bytes per database)",
                    kept, _engine.Captures.Count, _engine.Captures.Count * perDay * 520 / 1e6, perDay);
            }
        }
        if (actionQuery is not null) _log.LogInformation("heartbeat action query: run in every captured database every {Seconds} s", s.Heartbeat.IntervalSeconds);
        return null;
    }

    public async Task CheckAsync(CancellationToken ct)
    {
        if (_engine is { Failure.IsFaulted: true } engine) await engine.Failure; // half an engine must not go on looking healthy
        // fencing: another instance may take over now; checkpoint writes are refused anyway
        if (_sqlState is not null && !await _sqlState.CheckLeaseAsync(ct)) throw new InvalidOperationException("the lease is lost: another instance may be active");
    }

    /// <summary>
    /// The databases a run captures or should capture, as the check of availability groups counts them: captured, not opened now, and included but not online
    /// (recovering, restoring, offline, read-only) whose CDC is enabled. Left out, a database still recovering when the run began (after SQL Server started
    /// again, or a failover) was captured minutes later and never checked (found by a review). Not one whose CDC is not enabled, whatever its state: it is not
    /// captured (found by the review of that: a read-only archive without CDC in a group would have been reported, and counted, as one of logminer's). sys.databases says
    /// whether CDC is enabled without opening the database (*measured*: also of one that is OFFLINE, RESTORING or READ_ONLY).
    /// </summary>
    internal static string[] Included(CaptureEngine engine) =>
        [.. engine.Captures.Select(c => c.Name), .. engine.NotOpened.Select(n => n.Database),
         .. engine.NotCapturable.Where(n => n.CdcEnabled && n.Reason != CaptureEngine.CdcNotEnabled).Select(n => n.Database)];

    /// <summary>The engine saves what was acknowledged; if it waits for the destination, the host's disposing the sink releases it.</summary>
    public async Task StopAsync()
    {
        _sampling?.Cancel();
        _watching?.Cancel();
        if (_engine is { } engine) await engine.DisposeAsync();
    }

    /// <summary>The state store last: the lease ends with it.</summary>
    public async ValueTask DisposeAsync()
    {
        _sampling?.Cancel();
        _watching?.Cancel();
        switch (_checkpoints)
        {
            case IAsyncDisposable a: await a.DisposeAsync(); break;
            case IDisposable d: d.Dispose(); break;
        }
    }

    /// <summary>The log's format is not a documented interface: prove once per server version and miner build that it is understood. An exit code
    /// when it is not.</summary>
    private async Task<int?> VerifyServerAsync(SelfTestLog? remembered, CancellationToken ct)
    {
        if (settings.SelfTest == SelfTestMode.Off) return null;
        var version = await SelfTest.VersionAsync(connectionString, ct);
        if (remembered is not null && await remembered.IsVerifiedAsync(version, ct)) return null;
        _log.LogInformation("self-test: verifying SQL Server {Version} with this build in a scratch database", version);
        var result = await SelfTest.RunAsync(connectionString, ct);
        if (remembered is not null) await remembered.SaveAsync(result, ct);
        if (result.DoorbellProblem is { } bell) _log.LogWarning("self-test: log flushes are not pushed on SQL Server {Version} ({Problem}); the doorbell will poll", result.ProductVersion, bell);
        if (result.Passed)
        {
            _log.LogInformation("self-test: SQL Server {Version} verified in {Seconds:F1} s", result.ProductVersion, result.Elapsed.TotalSeconds);
            return null;
        }
        foreach (var p in result.Problems) _log.LogCritical("self-test: {Problem}", p);
        if (settings.SelfTest == SelfTestMode.Warn) return null;
        _log.LogCritical("self-test FAILED on SQL Server {Version}: not capturing (the log is retained; set LogMiner:SelfTest to Warn to override)", result.ProductVersion);
        return 4;
    }

    public SourceStatus Status
    {
        get
        {
            var (engine, signal) = (_engine, _signal);
            if (engine is null) return SourceStatus.None; // (what the log looks like meanwhile, the provider says: SqlServerSourceProvider.Metrics)
            var captures = engine.Captures;
            var (beats, now) = (_heartbeats, DateTimeOffset.UtcNow);
            var streams = captures.Select(c => new StreamStatus(c.Name, c.State switch { CaptureState.Running => StreamState.Running, CaptureState.Faulted => StreamState.Faulted, _ => StreamState.Idle },
                c.Fault, c.State == CaptureState.Faulted ? c.RetryAt : null, c.EventsPublished, c.LastPublishedAt == default ? null : c.LastPublishedAt, c.Gaps, c.OpenTransactions,
                c.HeartbeatsSent, c.HeartbeatFailures, c.LastHeartbeatAt, c.HeartbeatError, c.HeartbeatErrorAt,
                HeartbeatStale: beats > TimeSpan.Zero && now - (c.LastHeartbeatAt ?? c.Started) > 3 * beats, PublishLag: c.PublishLag, PublishLagAt: c.PublishLagAt)).ToArray();
            var numbers = new EngineNumbers(engine.NotOpened.Count, captures.Count(c => c.UntrackedTables.Count > 0), engine.ForeignReleases.Count, engine.AuditProblem is not null,
                settings.Signal.Push ? signal is { Pushing: true } : null, signal?.Pushed, signal?.FoundByAudit, engine.BellRetries, settings.ReleaseLog ? LongestReleaseWait(captures)?.Lag ?? TimeSpan.Zero : null,
                _leaseAcquired, engine.LongestPump?.Since ?? TimeSpan.Zero, engine.NotCompared.Count, Volatile.Read(ref _inGroup) is var inGroup and >= 0 ? inGroup : null,
                engine.Totals.ChunksReadAgain, engine.Totals.ChunksReadLocked);
            var metrics = EngineMetrics(numbers);
            // with spooled acknowledgements there are no heartbeat messages, but the action query runs all the same
            var actions = settings.Heartbeat.IntervalSeconds > 0 && !string.IsNullOrWhiteSpace(settings.Heartbeat.ActionQuery);
            var heartbeats = beats <= TimeSpan.Zero && !actions ? null
                : new HeartbeatStatus(beats, engine.HeartbeatActionRuns, engine.HeartbeatActionFailures, engine.HeartbeatActionError, engine.HeartbeatActionErrorAt);
            var totals = engine.Totals;
            return new SourceStatus(streams, metrics, heartbeats, new StreamTotals(totals.EventsPublished, totals.Gaps, totals.HeartbeatsSent, totals.HeartbeatFailures));
        }
    }

    /// <summary>
    /// The newest sample of the log, unless it is older than three hold checks, and two minutes (the checks failed meanwhile: better nothing than an old number).
    /// A run that starts over samples at every attempt, which come at most 30 s apart.
    /// </summary>
    internal static LogHoldSample? Fresh(LogHolds? holds, TimeSpan holdCheck) =>
        holds?.Latest is { } log && DateTimeOffset.UtcNow - log.At <= (3 * holdCheck > TimeSpan.FromMinutes(2) ? 3 * holdCheck : TimeSpan.FromMinutes(2)) ? log : null;

    /// <summary>Of the databases whose log the miner releases, the one whose releasable log has waited longest.</summary>
    private static (string Database, TimeSpan Lag)? LongestReleaseWait(IEnumerable<DatabaseCapture> captures)
    {
        var now = CheckpointCoordinator.Now;
        (string Database, TimeSpan Lag)? longest = null;
        foreach (var c in captures)
            if (!c.ReleasedByOthers && c.ReleaseLag(now) is { } lag && (longest is null || lag > longest.Value.Lag)) longest = (c.Name, lag);
        return longest;
    }

    /// <summary>The engine's numbers /metrics shows, at one reading.</summary>
    /// <param name="Pushing">SQL Server pushes log flushes; null: push is off by setting (Signal:Push=false), so it never will.</param>
    /// <param name="StreamWait">The longest a database's read and publish has been under way (null: not known).</param>
    /// <param name="NotCompared">Captured databases the destination said nothing comparable of at their take-over (<see cref="CaptureEngine.NotCompared"/>).</param>
    /// <param name="InAvailabilityGroup">Databases of logminer's in an availability group at the run's last check (<see cref="AvailabilityGroupCheck"/>): those it
    /// captures or should capture, and the state database; null: no check has answered in this run, or the last one did not.</param>
    /// <param name="LoadChunksReadAgain">Chunks of historical loads whose reading was discarded to read them again, in this run (<see cref="CaptureTotals"/>).</param>
    /// <param name="LoadChunksReadLocked">Chunks of historical loads read under a shared lock on their table, in this run.</param>
    internal sealed record EngineNumbers(int NotOpened, int Untracked, int ForeignReleases, bool ReleaseBlocked, bool? Pushing, long? Pushed, long? FoundByAudit, long EarlyReads,
                                         TimeSpan? ReleaseLag, DateTimeOffset? LeaseAcquired, TimeSpan? StreamWait = null, int NotCompared = 0, int? InAvailabilityGroup = null,
                                         long LoadChunksReadAgain = 0, long LoadChunksReadLocked = 0);

    /// <summary>The engine's metrics, as /metrics names them, while it captures.</summary>
    internal static List<SourceMetric> EngineMetrics(EngineNumbers e)
    {
        var metrics = new List<SourceMetric>();
        metrics.Add(new("databases_not_opened", MetricType.Gauge, "included databases that cannot be opened or taken over and are not captured", e.NotOpened, MetricPlace.Streams, "{database}"));
        metrics.Add(new("databases_not_compared", MetricType.Gauge, "captured databases the destination said nothing comparable of at their take-over: a whole-server restore is noticed for them from the log alone "
            + "(or, on a destination that removes messages by itself, a loss of the destination's is not noticed)",
            e.NotCompared, MetricPlace.Streams, "{database}"));
        // only with a count: before a check has answered, and after one that did not, a number from before would claim more than is known
        if (e.InAvailabilityGroup is { } inGroup)
            metrics.Add(new("databases_in_availability_group", MetricType.Gauge, "databases logminer captures, should capture or keeps its state in that are in an availability group at the last check (every few minutes), which logminer does not support yet",
                inGroup, MetricPlace.Streams, "{database}"));
        metrics.Add(new("databases_with_untracked_tables", MetricType.Gauge, "captured databases with tables that are not CDC-enabled", e.Untracked, MetricPlace.Streams, "{database}"));
        metrics.Add(new("foreign_releases", MetricType.Gauge, "databases whose log somebody else releases", e.ForeignReleases, MetricPlace.Publishing, "{database}"));
        metrics.Add(new("release_blocked", MetricType.Gauge, "1 while no log is released because the destination does not have what it acknowledged", e.ReleaseBlocked ? 1 : 0, MetricPlace.Publishing));
        // not with push off by setting: polling is what was asked for there, and a standing 0 would only keep the polling alert firing
        if (e.Pushing is { } pushing) metrics.Add(new("doorbell_pushing", MetricType.Gauge, "1 while SQL Server pushes log flushes (0: polling, higher latency)", pushing ? 1 : 0));
        if (e.Pushed is { } pushed) metrics.Add(new("doorbell_flushes_total", MetricType.Counter, "pushed log flushes", pushed, Unit: "{flush}"));
        if (e.FoundByAudit is { } found) metrics.Add(new("doorbell_found_by_audit_total", MetricType.Counter, "log writes the audit found before the push", found, Unit: "{write}"));
        metrics.Add(new("early_reads_total", MetricType.Counter, "reads repeated because a pushed block was not on disk yet", e.EarlyReads, Unit: "{read}"));
        // a load whose chunks are read again and again says so here and in the log (before, only a request staying "running" did); no label per database or
        // table, as for every number here: the log line names them
        metrics.Add(new("load_chunks_read_again_total", MetricType.Counter, "chunks of historical loads read again: a transaction committed while the chunk was read brought a row onto a key "
            + "and took one away, or changed a row whose key is not known", e.LoadChunksReadAgain, Unit: "{chunk}"));
        metrics.Add(new("load_chunks_read_locked_total", MetricType.Counter, "chunks of historical loads read under a shared lock on their table after readings discarded in a row: "
            + "the table's writers waited for that reading", e.LoadChunksReadLocked, Unit: "{chunk}"));
        if (e.ReleaseLag is { } lag)
            metrics.Add(new("release_lag_max_seconds", MetricType.Gauge, "the longest a saved position the miner made releasable has waited to be released (normally up to two release intervals)",
                lag.TotalSeconds, Unit: "s"));
        if (e.LeaseAcquired is { } acquired)
            metrics.Add(new("lease_acquired_timestamp_seconds", MetricType.Gauge, "when this instance acquired the lease", acquired.ToUnixTimeMilliseconds() / 1000.0, Unit: "s"));
        // what the publish lag cannot show, being of acknowledged batches: a destination that never acknowledges, a read that does not come back
        if (e.StreamWait is { } wait)
            metrics.Add(new("stream_wait_max_seconds", MetricType.Gauge, "the longest a database's read and publish has not come back: a destination or a server that does not answer (0: none under way)",
                wait.TotalSeconds, Unit: "s"));
        return metrics;
    }

    /// <summary>The log's metrics from a sample, as /metrics names them. Aggregates only: with 1,200 databases there is no label per database (the health line
    /// names the worst).</summary>
    internal static List<SourceMetric> LogMetrics(LogHoldSample log)
    {
        const double Megabyte = 1024 * 1024;
        var metrics = new List<SourceMetric>();
        metrics.Add(new("log_replication_held_bytes", MetricType.Gauge, "active log of the included databases whose log waits on REPLICATION, together (the bookmark makes that the usual reason; the size tells)",
            log.ReplicationMb * Megabyte, Unit: "By"));
        metrics.Add(new("log_replication_held_max_bytes", MetricType.Gauge, "the most active log one included database has while its log waits on REPLICATION",
            log.MostReplicationMb * Megabyte, Unit: "By"));
        foreach (var reason in LogHolds.Reasons)
            metrics.Add(new("log_wait_databases", MetricType.Gauge, "included databases by what their log waits on to be truncated (sys.databases.log_reuse_wait)", log.ByWait[reason],
                Unit: "{database}", Labels: [new("reason", reason)]));
        metrics.Add(new("log_used_max_ratio", MetricType.Gauge, "the largest part of its log files an included database's active log fills (of their size now, not of what they may grow to)",
            log.FullestRatio, Unit: "1"));
        if (log.OldestBackupDb is not null)
            metrics.Add(new("log_backup_age_max_seconds", MetricType.Gauge, "since the oldest last log backup of an included database in FULL or BULK_LOGGED recovery (a full backup counts; one that never had a backup needs none)",
                log.OldestBackupSeconds, Unit: "s"));
        metrics.Add(new("log_held_over_limit_max_seconds", MetricType.Gauge, "the longest an included database has held more than MaxHeldLogMb of active log waiting on REPLICATION, sampled without a break",
            log.HeldLongest.TotalSeconds, Unit: "s"));
        // the age starts over with the process; this says it from a new process's first sample, so a rule can take the hour from Prometheus' history
        metrics.Add(new("log_held_over_limit_databases", MetricType.Gauge, "included databases that hold more than MaxHeldLogMb of active log waiting on REPLICATION, as the age counts them",
            log.HeldOverLimit, Unit: "{database}"));
        return metrics;
    }

    /// <summary>The log's part of the health line: the worst database of each number (/metrics has no label per database). <paramref name="release"/>: the
    /// longest wait for a release, which only a capturing engine knows (null: this instance does not capture).</summary>
    private void LogTheLog(LogHoldSample log, (string Database, TimeSpan Lag)? release)
    {
        if (release is { } wait)
            _log.LogInformation("health: log of {Databases} database(s): REPLICATION holds {ReplicationMb:F0} MB, the most {MostMb:F0} MB in {MostDb}; over {Limit} MB for the longest: {HeldDb} ({HeldMinutes:F0} min); "
                + "the fullest: {FullDb} ({FullPercent:F0} % of its files); the oldest log backup: {BackupDb} ({BackupHours:F1} h ago); the longest wait for a release: {ReleaseDb} ({ReleaseSeconds:F0} s)",
                log.Databases, log.ReplicationMb, log.MostReplicationMb, log.MostReplicationDb ?? "-", settings.MaxHeldLogMb, log.HeldLongestDb ?? "-", log.HeldLongest.TotalMinutes,
                log.FullestDb ?? "-", log.FullestRatio * 100, log.OldestBackupDb ?? "-", log.OldestBackupSeconds / 3600.0, wait.Database, wait.Lag.TotalSeconds);
        else
            _log.LogInformation("health: log of {Databases} database(s), sampled while this instance does not capture: REPLICATION holds {ReplicationMb:F0} MB, the most {MostMb:F0} MB in {MostDb}; "
                + "over {Limit} MB for the longest: {HeldDb} ({HeldMinutes:F0} min); the fullest: {FullDb} ({FullPercent:F0} % of its files); the oldest log backup: {BackupDb} ({BackupHours:F1} h ago)",
                log.Databases, log.ReplicationMb, log.MostReplicationMb, log.MostReplicationDb ?? "-", settings.MaxHeldLogMb, log.HeldLongestDb ?? "-", log.HeldLongest.TotalMinutes,
                log.FullestDb ?? "-", log.FullestRatio * 100, log.OldestBackupDb ?? "-", log.OldestBackupSeconds / 3600.0);
    }

    public void LogHealth()
    {
        if (_engine is not { } engine) return;
        var captures = engine.Captures;
        if (Fresh(_holds, _holdCheck) is { } log) LogTheLog(log, LongestReleaseWait(captures) ?? ("-", TimeSpan.Zero));
        if (engine.AuditProblem is { } audit) _log.LogCritical("health: no log is released: {Problem}", audit);
        if (engine.LongestPump is { } pump && pump.Since > TimeSpan.FromSeconds(60)) _log.LogError("health: {Database} has been waiting for the destination or the server for {Seconds:F0} s", pump.Database, pump.Since.TotalSeconds);
        if (_signal is { Pushing: true } d) _log.LogInformation("health: doorbell pushing, {Pushed} log flushes, {Audit} found by the audit, {Retries} early reads repeated, {GivenUp} given up", d.Pushed, d.FoundByAudit, engine.BellRetries, captures.Sum(c => c.BellsGivenUp));
        else if (_signal is { PushProblem: { } why }) _log.LogWarning("health: doorbell POLLING (higher latency and CPU): {Problem}", why);
        if (engine.Totals.Gaps is > 0 and var gapCount) _log.LogCritical("health: {Gaps} gap(s) recorded in this run, see logminer.dbo.gaps (logminer_gaps_total counts those of the process)", gapCount); // a run, not the process: every run has an engine of its own
        if (engine.ForeignReleases is { Count: > 0 } foreign) _log.LogError("health: someone else releases the log of {Count} database(s), e.g. {Db}", foreign.Count, foreign.First());
        if (engine.NotCapturable is { Count: > 0 } no) _log.LogWarning("health: {Count} database(s) are included but cannot be captured as they are, e.g. {Db}: {Reason}", no.Count, no.First().Database, no.First().Reason);
        if (engine.NotOpened is { Count: > 0 } closed) _log.LogError("health: {Count} database(s) cannot be opened or taken over and are NOT captured, e.g. {Db}: {Reason}", closed.Count, closed.First().Database, closed.First().Reason);
        if (engine.NotCompared is { Count: > 0 } uncompared)
            _log.LogWarning("health: {Count} database(s) were not compared with the destination at their take-over, e.g. {Db}: a whole-server restore that took their position back, or a loss of the destination's, may not be noticed (NOT COMPARED in the log says why: by name the first five whose receipt could not be checked, and the first five of the rest)",
                uncompared.Count, uncompared.First());
        if (_sink?.UnsupportedRetention is { } removes) _log.LogError("health: {Sink}: {Unsupported}", _sink.Name, removes);
        var untracked = captures.Where(c => c.UntrackedTables.Count > 0).ToList();
        if (untracked.Count > 0)
            _log.LogWarning("{Count} captured database(s) have tables that are not CDC-enabled (not captured), e.g. {Db}: {Tables}",
                untracked.Count, untracked[0].Name, string.Join(", ", untracked[0].UntrackedTables.Take(5)));
    }

    internal static Func<string, bool>? BuildFilter(string[] include, string[] exclude)
    {
        if (include.Length == 0 && exclude.Length == 0) return null;
        static Regex Glob(string p) => new("^" + Regex.Escape(p).Replace("\\*", ".*", StringComparison.Ordinal).Replace("\\?", ".", StringComparison.Ordinal) + "$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        var inc = include.Select(Glob).ToArray();
        var exc = exclude.Select(Glob).ToArray();
        return name => (inc.Length == 0 || inc.Any(r => r.IsMatch(name))) && !exc.Any(r => r.IsMatch(name));
    }
}
