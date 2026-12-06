using System.Collections.Concurrent;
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
/// </summary>
public sealed class LogMinerMetrics : IDisposable
{
    public const string MeterName = "LogMiner";

    /// <summary>How long a reading of the state serves the instruments: they are collected one after the other, and should agree.</summary>
    private static readonly TimeSpan Fresh = TimeSpan.FromSeconds(1);

    private readonly Meter _meter;
    private readonly PrometheusText _text;
    private readonly Lock _gate = new();
    /// <summary>/metrics in its order: the host's instruments, and the places where the source's go.</summary>
    private readonly List<(Instrument? Instrument, MetricPlace Place)> _plan = [];
    private readonly ConcurrentDictionary<string, Lazy<Instrument>> _sourceInstruments = new(StringComparer.Ordinal);
    private volatile WorkerPhase _phase;
    private ISource? _source;
    private ISink? _sink;
    private Snapshot? _snapshot;
    private long _snapshotAt;

    public LogMinerMetrics(IMeterFactory meters)
    {
        ArgumentNullException.ThrowIfNull(meters);
        _meter = meters.Create(new MeterOptions(MeterName) { Version = Version });
        Gauge("logminer_active", null, "1 while this instance holds the lease and captures", s => [s.Phase == WorkerPhase.Active ? 1 : 0]);
        Gauge("logminer_standby", null, "1 while this instance waits for the lease", s => [s.Phase == WorkerPhase.Standby ? 1 : 0]);
        Gauge("logminer_databases", "{database}", "captured databases", s => s.Active ? [s.Streams.Count] : []);
        Gauge("logminer_databases_faulted", "{database}", "captured databases whose stream has failed and is tried again", s => s.Active ? [s.Streams.Count(x => x.State == StreamState.Faulted)] : []);
        Place(MetricPlace.Streams);
        Counter("logminer_events_published_total", "{event}", "events acknowledged by the destination since this run began", s => s.Active ? [s.Totals.EventsPublished] : []);
        Counter("logminer_gaps_total", "{gap}", "gaps recorded since this run began (see logminer.dbo.gaps)", s => s.Active ? [s.Totals.Gaps] : []);
        Gauge("logminer_open_transactions", "{transaction}", "transactions read and not yet committed", s => s.Active ? [s.Streams.Sum(x => x.OpenTransactions)] : []);
        Place(MetricPlace.Publishing);
        // with nothing published yet the time is 0001-01-01, as it always was; without a stream there is no time
        Gauge("logminer_last_published_timestamp_seconds", "s", "when the newest event was acknowledged",
            s => s.Active && s.Streams.Count > 0 ? [(s.Streams.Max(x => x.LastPublishedAt) ?? default).ToUnixTimeMilliseconds() / 1000.0] : []);
        // only when the source sends them: with heartbeats off, /metrics is what it was (zero interval: only the action query runs, with spooled acknowledgements)
        Counter("logminer_heartbeats_total", "{heartbeat}", "heartbeats the destination acknowledged since this run began (none of them is an event)",
            s => s.Beating ? [s.Totals.HeartbeatsSent] : []);
        Counter("logminer_heartbeat_failures_total", "{heartbeat}", "heartbeats that failed since this run began (the data is not affected)",
            s => s.Beating ? [s.Totals.HeartbeatFailures] : []);
        Gauge("logminer_heartbeat_last_success_timestamp_seconds", "s", "when the newest heartbeat was acknowledged (0: none yet)",
            s => s.Beating ? [(s.Streams.Max(x => x.LastHeartbeatAt) is { } last ? last.ToUnixTimeMilliseconds() : 0) / 1000.0] : []);
        Gauge("logminer_heartbeat_stale_databases", "{database}", "databases without a heartbeat for three intervals: stuck, faulted or not caught up",
            s => s.Beating ? [s.Streams.Count(x => x.HeartbeatStale)] : []);
        Counter("logminer_heartbeat_action_failures_total", "{run}", "runs of the heartbeat action query that failed since this run began",
            s => s.Active && s.Status!.Heartbeats is { } beats ? [beats.ActionFailures] : []);
        Gauge("logminer_sink_healthy", null, "1 while the destination is connected", s => s.Active && s.Sink is { } h ? [h.Healthy ? 1 : 0] : []);
        Gauge("logminer_sink_pending_messages", "{message}", "messages sent and not acknowledged", s => s.Active && s.Sink is { } h ? [h.PendingMessages] : []);
        Place(MetricPlace.End);
        _text = new PrometheusText(_meter);
    }

    /// <summary>The version of this build (the meter's).</summary>
    public static string Version { get; } = typeof(LogMinerMetrics).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                                            ?? typeof(LogMinerMetrics).Assembly.GetName().Version?.ToString() ?? "0";

    /// <summary>What the worker is doing.</summary>
    internal WorkerPhase Phase
    {
        get => _phase;
        set => _phase = value;
    }

    /// <summary>The source and sink of the run that is starting (null and null: none any more).</summary>
    internal void Observe(ISource? source, ISink? sink)
    {
        lock (_gate)
        {
            (_source, _sink) = (source, sink);
            _snapshot = null;
        }
    }

    /// <summary>/metrics: every instrument that has something to say, in the order the service has always printed them.</summary>
    internal string Prometheus()
    {
        var snapshot = Take(createInstruments: true);
        var collected = _text.Collect();
        var text = new StringBuilder();
        void Write(Instrument instrument)
        {
            if (collected.Observed.TryGetValue(instrument, out var measurements)) PrometheusText.Write(text, instrument, measurements);
        }
        foreach (var (instrument, place) in _plan)
        {
            if (instrument is not null) { Write(instrument); continue; }
            foreach (var name in (snapshot.Status?.Metrics ?? []).Where(m => m.Place == place).Select(m => m.Name).Distinct(StringComparer.Ordinal))
                if (_sourceInstruments.TryGetValue(name, out var source)) Write(source.Value);
        }
        return text.ToString();
    }

    private void Gauge(string name, string? unit, string help, Func<Snapshot, IEnumerable<double>> values) =>
        _plan.Add((_meter.CreateObservableGauge(name, () => Measure(values), unit, help), default));

    private void Counter(string name, string? unit, string help, Func<Snapshot, IEnumerable<double>> values) =>
        _plan.Add((_meter.CreateObservableCounter(name, () => Measure(values), unit, help), default));

    private void Place(MetricPlace place) => _plan.Add((null, place));

    private Measurement<double>[] Measure(Func<Snapshot, IEnumerable<double>> values) => values(Current()).Select(v => new Measurement<double>(v)).ToArray();

    /// <summary>The source's own number as an instrument of its own, made when it is first seen.</summary>
    private Instrument SourceInstrument(SourceMetric m)
    {
        var name = "logminer_" + m.Name;
        IEnumerable<Measurement<double>> Values()
        {
            var s = Current();
            return s.Active ? s.Status!.Metrics.Where(x => x.Name == m.Name).Select(x => new Measurement<double>(x.Value)).ToArray() : [];
        }
        return m.Type == MetricType.Counter ? _meter.CreateObservableCounter(name, Values, null, m.Help) : _meter.CreateObservableGauge(name, Values, null, m.Help);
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
            var snapshot = new Snapshot(_phase, source?.Status, sink?.Health);
            foreach (var m in snapshot.Status?.Metrics ?? [])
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

    public void Dispose() => _text.Dispose();

    /// <summary>One reading of the state.</summary>
    private sealed record Snapshot(WorkerPhase Phase, SourceStatus? Status, SinkHealth? Sink)
    {
        /// <summary>Capturing, with a source to say what.</summary>
        public bool Active => Phase == WorkerPhase.Active && Status is not null;
        public IReadOnlyList<StreamStatus> Streams => Status?.Streams ?? [];
        /// <summary>The run's totals: the source's, or the sums of its streams.</summary>
        public StreamTotals Totals => Status?.Totals ?? new StreamTotals(Streams.Sum(x => x.EventsPublished), Streams.Sum(x => x.Gaps), Streams.Sum(x => x.HeartbeatsSent),
                                                                         Streams.Sum(x => x.HeartbeatFailures));
        /// <summary>The source sends heartbeats (a zero interval: it sends none, only the action query runs).</summary>
        public bool Beating => Active && Status!.Heartbeats is { Interval.Ticks: > 0 };
    }
}
