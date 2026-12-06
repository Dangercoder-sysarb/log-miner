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
public sealed record StreamStatus(string Name, StreamState State, string? Fault = null, DateTimeOffset? RetryAt = null, long EventsPublished = 0,
                                  DateTimeOffset? LastPublishedAt = null, long Gaps = 0, long OpenTransactions = 0);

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

/// <summary>A number of the source's own, served in /metrics as <c>logminer_{Name}</c> (Prometheus text), in the order of the list within its place.</summary>
/// <param name="Name">Lower case and underscores, without the <c>logminer_</c> prefix; a counter's ends in <c>_total</c>.</param>
/// <param name="Type">Gauge or counter.</param>
/// <param name="Help">One line: what it counts.</param>
/// <param name="Value">The value now.</param>
/// <param name="Place">Where it is printed (the end by default).</param>
public sealed record SourceMetric(string Name, MetricType Type, string Help, double Value, MetricPlace Place = MetricPlace.End);

/// <summary>What the host serves of a source besides its phase: the streams (counted, summed and listed by the host the same for every source) and the
/// source's own numbers.</summary>
public sealed record SourceStatus(IReadOnlyList<StreamStatus> Streams, IReadOnlyList<SourceMetric> Metrics)
{
    public static SourceStatus None { get; } = new([], []);
}
