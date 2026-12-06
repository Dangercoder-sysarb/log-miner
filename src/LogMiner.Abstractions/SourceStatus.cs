namespace LogMiner.Hosting;

public enum StreamState
{
    Idle,
    Running,
    /// <summary>Its run failed; it is tried again (at <see cref="StreamStatus.RetryAt"/>) from its durable position.</summary>
    Faulted,
}

/// <summary>One ordered stream of a source (SQL Server: a database). /metrics and the health line call them databases, as they always have.</summary>
/// <param name="Name">The stream's name, as in <see cref="Sinks.SinkMessage.Database"/>.</param>
/// <param name="State">Idle, running, or faulted.</param>
/// <param name="Fault">Why it is faulted.</param>
/// <param name="RetryAt">When a faulted stream is tried again.</param>
/// <param name="EventsPublished">Events the destination acknowledged since this run began (heartbeats are none).</param>
/// <param name="LastPublishedAt">When the newest of them was acknowledged (null: none yet).</param>
/// <param name="Gaps">Gaps recorded since this run began: changes that may be missing.</param>
/// <param name="OpenTransactions">Transactions read and not committed yet.</param>
/// <param name="HeartbeatsSent">Heartbeats the destination acknowledged since this run began (see <see cref="HeartbeatStatus"/>).</param>
/// <param name="HeartbeatFailures">Heartbeats that failed since this run began (the stream goes on).</param>
/// <param name="LastHeartbeatAt">When the newest heartbeat was acknowledged.</param>
/// <param name="HeartbeatError">Why the newest heartbeat that failed failed.</param>
/// <param name="HeartbeatErrorAt">When.</param>
/// <param name="HeartbeatStale">No heartbeat for three intervals: stuck, faulted, or not caught up.</param>
/// <param name="PublishLag">How long after the newest commit of the newest acknowledged batch of changes the destination acknowledged it (the source's clock
/// against this host's; never below zero). Null: none yet, or the source does not know commit times.</param>
/// <param name="PublishLagAt">When that batch was acknowledged.</param>
public sealed record StreamStatus(string Name, StreamState State, string? Fault = null, DateTimeOffset? RetryAt = null, long EventsPublished = 0,
                                  DateTimeOffset? LastPublishedAt = null, long Gaps = 0, long OpenTransactions = 0, long HeartbeatsSent = 0, long HeartbeatFailures = 0,
                                  DateTimeOffset? LastHeartbeatAt = null, string? HeartbeatError = null, DateTimeOffset? HeartbeatErrorAt = null, bool HeartbeatStale = false,
                                  TimeSpan? PublishLag = null, DateTimeOffset? PublishLagAt = null);

/// <summary>A source's heartbeats: every stream says how far its log was read, also when nothing of it changes, and its silence is the alarm. /metrics
/// prints them as <c>logminer_heartbeat*</c>, and the health line says what is wrong.</summary>
/// <param name="Interval">How often a stream sends one (zero: it sends none, and only the action below runs).</param>
/// <param name="ActionRuns">Runs of the statement that makes every stream change (Debezium's heartbeat.action.query) since this run began.</param>
/// <param name="ActionFailures">Of them, those that failed.</param>
/// <param name="ActionError">The newest failure.</param>
/// <param name="ActionErrorAt">When.</param>
public sealed record HeartbeatStatus(TimeSpan Interval, long ActionRuns = 0, long ActionFailures = 0, string? ActionError = null, DateTimeOffset? ActionErrorAt = null);

public enum MetricType { Gauge, Counter }

/// <summary>Where in /metrics a metric of the source is printed: after the host's of the same kind.</summary>
public enum MetricPlace
{
    /// <summary>After <c>logminer_databases_faulted</c>: about the streams.</summary>
    Streams,
    /// <summary>After <c>logminer_open_transactions</c>: about what was published and what the source let go of.</summary>
    Publishing,
    /// <summary>At the end: the source's own workings.</summary>
    End,
}

/// <summary>A number of the source's own, served in /metrics as <c>logminer_{Name}</c> (Prometheus text), in the order of the list within its place, and over
/// OTLP under the same name. In the active phase, and while the source waits as the standby (what it reports then).</summary>
/// <param name="Name">Lower case and underscores, without the <c>logminer_</c> prefix; a counter's ends in <c>_total</c>, and a name with a unit ends in it
/// (<c>_seconds</c>, <c>_bytes</c>, <c>_ratio</c>), so that OTLP and /metrics name it alike.</param>
/// <param name="Type">Gauge or counter. A counter counts from zero in every run; the host adds the runs that ended.</param>
/// <param name="Help">One line: what it counts.</param>
/// <param name="Value">The value now.</param>
/// <param name="Place">Where it is printed (the end by default).</param>
/// <param name="Unit">Its unit as OpenTelemetry has it (UCUM: <c>s</c>, <c>By</c>, <c>1</c>, <c>{database}</c>); null: none. /metrics does not print it.</param>
/// <param name="Labels">Its labels, a small fixed set (never one value per stream): entries of one name with different labels are one metric.</param>
public sealed record SourceMetric(string Name, MetricType Type, string Help, double Value, MetricPlace Place = MetricPlace.End, string? Unit = null,
                                  IReadOnlyList<KeyValuePair<string, string>>? Labels = null);

/// <summary>What a run's streams published, failed and recorded in all, also streams that are not listed any more (SQL Server: a database dropped, renamed or
/// restored within the run), and what the source recorded besides (a gap of a database it found restored). The host's counters read these when a source gives
/// them; otherwise the sums of the streams listed, which go back when a stream ends.</summary>
/// <param name="EventsPublished">Events the destination acknowledged since this run began.</param>
/// <param name="Gaps">Gaps recorded since this run began.</param>
/// <param name="HeartbeatsSent">Heartbeats the destination acknowledged since this run began.</param>
/// <param name="HeartbeatFailures">Heartbeats that failed since this run began.</param>
public sealed record StreamTotals(long EventsPublished, long Gaps, long HeartbeatsSent, long HeartbeatFailures);

/// <summary>What the host serves of a source besides its phase: the streams (counted, summed and listed by the host the same for every source), the
/// source's own numbers, its heartbeats (null: it sends none), and the run's totals (null: the sums of the streams).</summary>
public sealed record SourceStatus(IReadOnlyList<StreamStatus> Streams, IReadOnlyList<SourceMetric> Metrics, HeartbeatStatus? Heartbeats = null, StreamTotals? Totals = null)
{
    public static SourceStatus None { get; } = new([], []);
}
