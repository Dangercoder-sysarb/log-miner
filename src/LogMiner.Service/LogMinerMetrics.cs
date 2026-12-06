using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Text;
using LogMiner.Hosting;
using LogMiner.Sinks;

namespace LogMiner.Service;

/// <summary>Where the service's run is, for the probes and the metrics.</summary>
internal enum WorkerPhase { Starting, Standby, Active, Retrying, Stopped }

/// <summary>
/// The service's metrics: one <see cref="Meter"/>, "LogMiner", whose observable instruments read the state of the run when they are collected, so nothing
/// is counted on the way of a change. /metrics is these instruments as Prometheus text (<see cref="Prometheus"/>), through a listener of its own; OpenTelemetry
/// exports the same instruments over OTLP when an endpoint is configured. The instruments are named as /metrics names them, so that one set of alert
/// rules serves both. The worker says where the run is and which source and sink it has; the source's status is read once per collection.
/// <para>A source counts from zero in every run. The counters here count for the life of the process: what the runs that ended counted is added to the
/// current run's, and within a run a reading never goes back (a stream that ends takes its numbers with it, unless the source gives totals).</para>
/// </summary>
public sealed class LogMinerMetrics : IDisposable
{
    public const string MeterName = "LogMiner";

    /// <summary>How long a reading of the state serves the instruments: they are collected one after the other, and should agree.</summary>
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(1);

    /// <summary>The publish lag of a database counts while its newest batch is younger than this.</summary>
    internal static readonly TimeSpan Recently = TimeSpan.FromMinutes(5);

    /// <summary>The histogram's buckets in seconds: from what a database on the same host sees (milliseconds) to a catch-up after an outage.</summary>
    internal static readonly double[] LagBuckets = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800];

    private readonly Meter _meter;
    /// <summary>The listener behind /metrics, from its first request on (until then nothing listens, and a histogram costs nothing).</summary>
    private PrometheusText? _text;
    private readonly Lock _gate = new();
    /// <summary>/metrics in its order: the host's instruments, the places where the run's numbers go, and (no place) where the source's go that belong to no run.</summary>
    private readonly List<(Instrument? Instrument, MetricPlace? Place)> _plan = [];
    /// <summary>The source's numbers that belong to no run (its provider's), served in every phase; null: none.</summary>
    private Func<IReadOnlyList<SourceMetric>>? _process;
    private readonly ConcurrentDictionary<string, Lazy<Instrument>> _sourceInstruments = new(StringComparer.Ordinal);
    private volatile WorkerPhase _phase;
    private ISource? _source;
    private ISink? _sink;
    /// <summary>What the runs that ended counted, and the highest readings of the current one.</summary>
    private Counts _ended = Counts.None, _run = Counts.None;
    /// <summary>A source sent heartbeats (ran an action query) in this process: their counters stay.</summary>
    private bool _beating, _acting;
    /// <summary>The newest times seen in this process (Unix seconds; 0: none yet).</summary>
    private double _lastPublished, _lastHeartbeat;
    private Snapshot? _snapshot;
    private long _snapshotAt;
    private long _runsFailed;
    private readonly Histogram<double> _publishLag;

    public LogMinerMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(new MeterOptions(MeterName) { Version = Version });
        Gauge("logminer_active", null, "1 while this instance holds the lease and captures", s => [s.Phase == WorkerPhase.Active ? 1 : 0]);
        Gauge("logminer_standby", null, "1 while this instance waits for the lease", s => [s.Phase == WorkerPhase.Standby ? 1 : 0]);
        Gauge("logminer_databases", "{database}", "captured databases", s => s.Active ? [s.Streams.Count] : []);
        Gauge("logminer_databases_faulted", "{database}", "captured databases whose stream has failed and is tried again", s => s.Active ? [s.Streams.Count(x => x.State == StreamState.Faulted)] : []);
        Place(MetricPlace.Streams);
        // counters of the process: there from its start, in every phase, so that a first gap is an increase
        Counter("logminer_events_published_total", "{event}", "events acknowledged by the destination since the process started", s => [s.Counted.Events]);
        Counter("logminer_gaps_total", "{gap}", "gaps recorded since the process started (see logminer.dbo.gaps)", s => [s.Counted.Gaps]);
        Gauge("logminer_open_transactions", "{transaction}", "transactions read and not yet committed", s => s.Active ? [s.Streams.Sum(x => x.OpenTransactions)] : []);
        Place(MetricPlace.Publishing);
        // without a stream there is no time; 0: nothing published yet (it used to print 0001-01-01, -62135596800)
        Gauge("logminer_last_published_timestamp_seconds", "s", "when the newest event was acknowledged", s => s.Active && s.Streams.Count > 0 ? [s.LastPublished] : []);
        // only once a source sends them: with heartbeats off, /metrics is what it was (zero interval: only the action query runs, with spooled acknowledgements)
        Counter("logminer_heartbeats_total", "{heartbeat}", "heartbeats the destination acknowledged since the process started (none of them is an event)",
            s => s.Beating ? [s.Counted.Heartbeats] : []);
        Counter("logminer_heartbeat_failures_total", "{heartbeat}", "heartbeats that failed since the process started (the data is not affected)",
            s => s.Beating ? [s.Counted.HeartbeatFailures] : []);
        Gauge("logminer_heartbeat_last_success_timestamp_seconds", "s", "when the newest heartbeat was acknowledged (0: none yet)", s => s.Beats ? [s.LastHeartbeat] : []);
        Gauge("logminer_heartbeat_stale_databases", "{database}", "databases without a heartbeat for three intervals: stuck, faulted or not caught up",
            s => s.Beats ? [s.Streams.Count(x => x.HeartbeatStale)] : []);
        Counter("logminer_heartbeat_action_failures_total", "{run}", "runs of the heartbeat action query that failed since the process started",
            s => s.Acting ? [s.Counted.ActionFailures] : []);
        Gauge("logminer_sink_healthy", null, "1 while the destination is connected", s => s.Active && s.Sink is { } h ? [h.Healthy ? 1 : 0] : []);
        Gauge("logminer_sink_pending_messages", "{message}", "messages sent and not acknowledged", s => s.Active && s.Sink is { } h ? [h.PendingMessages] : []);
        Place(MetricPlace.End);
        _plan.Add((null, null)); // the source's numbers of no run (the SQL Server source: the log), in every phase
        // what the host knows of every source, in every phase
        Counter("logminer_runs_failed_total", "{run}", "runs that ended with an error and were started again", s => [s.RunsFailed]);
        Gauge("logminer_publish_lag_max_seconds", "s",
            "the largest publish lag of the databases' newest batches acknowledged in the last 5 minutes: acknowledged minus committed (the server's clock against this host's)",
            s => s.Active ? [s.PublishLagMax] : []);
        // on the way of every batch: Record costs next to nothing unless a listener (/metrics, OTLP) has enabled it
        _publishLag = _meter.CreateHistogram("logminer_publish_lag_seconds", "s", "publish lag of every acknowledged batch of changes: acknowledged minus the commit of its newest change",
            tags: null, new InstrumentAdvice<double> { HistogramBucketBoundaries = LagBuckets });
    }

    /// <summary>The meter, for whoever listens to this host's instruments alone.</summary>
    internal Meter Meter => _meter;

    /// <summary>Somebody collects the publish lag histogram (only then does a batch record it).</summary>
    internal bool PublishLagCollected => _publishLag.Enabled;

    /// <summary>The version of this build (the meter's).</summary>
    public static string Version { get; } = typeof(LogMinerMetrics).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                                            ?? typeof(LogMinerMetrics).Assembly.GetName().Version?.ToString() ?? "0";

    /// <summary>What the worker is doing.</summary>
    internal WorkerPhase Phase
    {
        get => _phase;
        set => _phase = value;
    }

    /// <summary>Where the source's numbers that belong to no run come from (its provider's), for the life of the process.</summary>
    internal void Serve(Func<IReadOnlyList<SourceMetric>> process) => _process = process;

    /// <summary>The source and sink of the run that is starting.</summary>
    internal void Observe(ISource source, ISink sink)
    {
        lock (_gate)
        {
            if (_source is not null) Fold();
            (_source, _sink) = (source, sink);
            _snapshot = null;
        }
    }

    /// <summary>A run ended with an error and is started again.</summary>
    internal void RunFailed() => Interlocked.Increment(ref _runsFailed);

    /// <summary>A batch of changes was acknowledged this long after the newest of them was committed.</summary>
    internal void Published(TimeSpan lag)
    {
        if (_publishLag.Enabled) _publishLag.Record(Math.Max(0, lag.TotalSeconds)); // (a source's clock that runs ahead is no negative lag)
    }

    /// <summary>The run has ended (its source has stopped, or will not): what it counted is added to what the runs before it counted, and it is not
    /// read again. The next run counts from zero.</summary>
    internal void EndRun()
    {
        lock (_gate)
        {
            Fold();
            (_source, _sink) = (null, null);
            _snapshot = null;
        }
    }

    /// <summary>The last reading of the run's source, added to what ended. Caller holds the gate.</summary>
    private void Fold()
    {
        if (_source?.Status is { } status) Remember(status);
        _ended += _run;
        _run = Counts.None;
    }

    /// <summary>/metrics: every instrument that has something to say, in the order the service has always printed them.</summary>
    internal string Prometheus()
    {
        var snapshot = Take(createInstruments: true);
        var collected = LazyInitializer.EnsureInitialized(ref _text, () => new PrometheusText(_meter)).Collect();
        var text = new StringBuilder();
        void Write(Instrument instrument)
        {
            if (collected.Observed.TryGetValue(instrument, out var measurements)) PrometheusText.Write(text, instrument, measurements);
        }
        foreach (var (instrument, place) in _plan)
        {
            if (instrument is not null) { Write(instrument); continue; }
            var names = place is { } p ? (snapshot.Status?.Metrics ?? []).Where(m => m.Place == p) : snapshot.Process;
            foreach (var name in names.Select(m => m.Name).Distinct(StringComparer.Ordinal))
                if (_sourceInstruments.TryGetValue(name, out var source)) Write(source.Value);
        }
        // a histogram once it has a value (OTLP has none before either)
        if (collected.Histograms.TryGetValue(_publishLag, out var lag) && lag.Count > 0) PrometheusText.Write(text, _publishLag, lag);
        return text.ToString();
    }

    private void Gauge(string name, string? unit, string help, Func<Snapshot, IEnumerable<double>> values) =>
        _plan.Add((_meter.CreateObservableGauge(name, () => Measure(values), unit, help), default));

    private void Counter(string name, string? unit, string help, Func<Snapshot, IEnumerable<double>> values) =>
        _plan.Add((_meter.CreateObservableCounter(name, () => Measure(values), unit, help), default));

    private void Place(MetricPlace place) => _plan.Add((null, place));

    private Measurement<double>[] Measure(Func<Snapshot, IEnumerable<double>> values) => values(Current()).Select(v => new Measurement<double>(v)).ToArray();

    /// <summary>The source's own number as an instrument of its own, made when it is first seen: the run's while it captures, and what it says while it waits as
    /// the standby (a counter's value is what this process counted); the provider's in every phase, as they are.</summary>
    private Instrument SourceInstrument(SourceMetric m)
    {
        var name = "logminer_" + m.Name;
        static KeyValuePair<string, object?>[] Tags(SourceMetric x) => (x.Labels ?? []).Select(l => new KeyValuePair<string, object?>(l.Key, l.Value)).ToArray();
        Measurement<double>[] Values()
        {
            var s = Current();
            var run = s.Active || (s.Phase == WorkerPhase.Standby && s.Status is not null)
                ? s.Status!.Metrics.Where(x => x.Name == m.Name).Select(x => new Measurement<double>(x.Type == MetricType.Counter ? s.Counted.Source.GetValueOrDefault(Key(x)) : x.Value, Tags(x)))
                : [];
            return run.Concat(s.Process.Where(x => x.Name == m.Name).Select(x => new Measurement<double>(x.Value, Tags(x)))).ToArray();
        }
        return m.Type == MetricType.Counter ? _meter.CreateObservableCounter(name, Values, m.Unit, m.Help) : _meter.CreateObservableGauge(name, Values, m.Unit, m.Help);
    }

    /// <summary>The reading the instruments of this collection share, or a new one.</summary>
    private Snapshot Current()
    {
        var s = _snapshot;
        return s is not null && Stopwatch.GetElapsedTime(Interlocked.Read(ref _snapshotAt)) < Fresh ? s : Take(createInstruments: false);
    }

    /// <summary>
    /// Reads the state once: the phase, the source's status (rebuilt on every read, one record per stream), the sink's health. The source's numbers seen
    /// for the first time get their instruments; not while instruments are being collected (only /metrics asks for that), but right after.
    /// </summary>
    private Snapshot Take(bool createInstruments)
    {
        lock (_gate)
        {
            var (source, sink) = (_source, _sink);
            var status = source?.Status;
            if (status is not null) Remember(status);
            var process = _process?.Invoke() ?? [];
            var now = DateTimeOffset.UtcNow;
            var lag = status?.Streams.Where(x => x.PublishLag is not null && now - x.PublishLagAt < Recently).Select(x => Math.Max(0, x.PublishLag!.Value.TotalSeconds)).DefaultIfEmpty(0).Max() ?? 0;
            var snapshot = new Snapshot(_phase, status, sink?.Health, _ended + _run, _beating, _acting, _lastPublished, _lastHeartbeat, Interlocked.Read(ref _runsFailed), lag, process);
            foreach (var m in (status?.Metrics ?? []).Concat(process))
            {
                if (_sourceInstruments.ContainsKey(m.Name)) continue;
                var lazy = _sourceInstruments.GetOrAdd(m.Name, _ => new Lazy<Instrument>(() => SourceInstrument(m)));
                if (createInstruments) _ = lazy.Value;
                else ThreadPool.QueueUserWorkItem(l => _ = l.Value, lazy, preferLocal: false);
            }
            _snapshot = snapshot;
            Interlocked.Exchange(ref _snapshotAt, Stopwatch.GetTimestamp());
            return snapshot;
        }
    }

    /// <summary>What a reading of the source adds to what is counted. Caller holds the gate.</summary>
    private void Remember(SourceStatus status)
    {
        var streams = status.Streams;
        var totals = status.Totals ?? new StreamTotals(streams.Sum(x => x.EventsPublished), streams.Sum(x => x.Gaps), streams.Sum(x => x.HeartbeatsSent), streams.Sum(x => x.HeartbeatFailures));
        var source = ImmutableDictionary.CreateBuilder<string, double>(StringComparer.Ordinal);
        foreach (var m in status.Metrics.Where(m => m.Type == MetricType.Counter)) source[Key(m)] = source.GetValueOrDefault(Key(m)) + m.Value;
        _run = Counts.Max(_run, new Counts(totals.EventsPublished, totals.Gaps, totals.HeartbeatsSent, totals.HeartbeatFailures, status.Heartbeats?.ActionFailures ?? 0, source.ToImmutable()));
        _beating |= status.Heartbeats is { Interval.Ticks: > 0 };
        _acting |= status.Heartbeats is not null;
        if (streams.Max(x => x.LastPublishedAt) is { } published) _lastPublished = Math.Max(_lastPublished, Seconds(published));
        if (streams.Max(x => x.LastHeartbeatAt) is { } beat) _lastHeartbeat = Math.Max(_lastHeartbeat, Seconds(beat));
    }

    /// <summary>A counter of the source is counted by its name and labels.</summary>
    private static string Key(SourceMetric m) => m.Labels is not { Count: > 0 } labels ? m.Name : m.Name + "{" + string.Join(",", labels.Select(l => l.Key + "=" + l.Value)) + "}";

    private static double Seconds(DateTimeOffset at) => at.ToUnixTimeMilliseconds() / 1000.0;

    public void Dispose() => _text?.Dispose();

    /// <summary>What the counters count: the host's, and the source's own (by name).</summary>
    private sealed record Counts(long Events, long Gaps, long Heartbeats, long HeartbeatFailures, long ActionFailures, ImmutableDictionary<string, double> Source)
    {
        public static Counts None { get; } = new(0, 0, 0, 0, 0, ImmutableDictionary<string, double>.Empty.WithComparers(StringComparer.Ordinal));

        public static Counts Max(Counts a, Counts b) => new(Math.Max(a.Events, b.Events), Math.Max(a.Gaps, b.Gaps), Math.Max(a.Heartbeats, b.Heartbeats),
            Math.Max(a.HeartbeatFailures, b.HeartbeatFailures), Math.Max(a.ActionFailures, b.ActionFailures), Merge(a.Source, b.Source, Math.Max));

        public static Counts operator +(Counts a, Counts b) => new(a.Events + b.Events, a.Gaps + b.Gaps, a.Heartbeats + b.Heartbeats, a.HeartbeatFailures + b.HeartbeatFailures,
            a.ActionFailures + b.ActionFailures, Merge(a.Source, b.Source, (x, y) => x + y));

        private static ImmutableDictionary<string, double> Merge(ImmutableDictionary<string, double> a, ImmutableDictionary<string, double> b, Func<double, double, double> how)
        {
            var merged = a.ToBuilder();
            foreach (var (key, value) in b) merged[key] = merged.TryGetValue(key, out var mine) ? how(mine, value) : value;
            return merged.ToImmutable();
        }
    }

    /// <summary>One reading of the state.</summary>
    /// <param name="Phase">Where the worker is.</param>
    /// <param name="Status">The source's (null: no run).</param>
    /// <param name="Sink">The sink's health (null: no run).</param>
    /// <param name="Counted">What the process counted.</param>
    /// <param name="Beating">Heartbeats were sent in this process.</param>
    /// <param name="Acting">The heartbeat action query ran in this process.</param>
    /// <param name="LastPublished">When the newest event was acknowledged (Unix seconds; 0: none yet).</param>
    /// <param name="LastHeartbeat">When the newest heartbeat was acknowledged (Unix seconds; 0: none yet).</param>
    /// <param name="RunsFailed">Runs that ended with an error since the process started.</param>
    /// <param name="PublishLagMax">The largest publish lag of a database's newest batch acknowledged recently (seconds; 0: none).</param>
    /// <param name="Process">The source's numbers that belong to no run.</param>
    private sealed record Snapshot(WorkerPhase Phase, SourceStatus? Status, SinkHealth? Sink, Counts Counted, bool Beating, bool Acting, double LastPublished, double LastHeartbeat,
                                   long RunsFailed, double PublishLagMax, IReadOnlyList<SourceMetric> Process)
    {
        /// <summary>Capturing, with a source to say what.</summary>
        public bool Active => Phase == WorkerPhase.Active && Status is not null;
        public IReadOnlyList<StreamStatus> Streams => Status?.Streams ?? [];
        /// <summary>This run sends heartbeats (a zero interval: it sends none, only the action query runs).</summary>
        public bool Beats => Active && Status!.Heartbeats is { Interval.Ticks: > 0 };
    }
}
