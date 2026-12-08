using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace LogMiner.Hosting;

/// <summary>
/// Creates the source of a run; <c>LogMiner:Source:Type</c> chooses the provider ("sqlserver" by default). Register one in the service's DI
/// container to read from something else than SQL Server: docs/extending.md.
/// </summary>
public interface ISourceProvider
{
    string Type { get; }

    /// <summary>What is wrong with the settings (null: nothing), checked once before anything starts: the service then logs it and exits with code 2.
    /// A setting that cannot be read at all may also be thrown, as the configuration binder does (<see cref="InvalidOperationException"/>), or as an
    /// <see cref="ArgumentException"/>: the same happens.</summary>
    string? Problem(SourceContext context) => null;

    /// <summary>Where it reads from, as a line for the log, e.g. "SQL Server: tcp:sql01,1433 as login 'logminer', ..." (logged once, before the sink's);
    /// never with a secret.</summary>
    string? Describe(SourceContext context) => null;

    /// <summary>A new source for one run (the settings were checked by <see cref="Problem"/>).</summary>
    ISource Create(SourceContext context);

    /// <summary>
    /// The source's numbers that belong to no run (the SQL Server source: the log of the databases, sampled at the start of every run, while it waits for
    /// the lease and while it captures), served in every phase: also while a run starts, starts over, and between two runs, when there is no source to ask.
    /// As they are: a counter here counts for the process. Read once per collection, from any thread, so quick. None by default.
    /// </summary>
    IReadOnlyList<SourceMetric> Metrics(SourceContext context) => [];
}

/// <summary>What a source is given: its settings, what the sink chain's acknowledgements mean, and the host's log.</summary>
public sealed class SourceContext
{
    /// <summary>The configuration section <c>LogMiner</c> as it was when the service started (settings are read once, like every other). The SQL Server
    /// source's settings are at its top, where they were before sources were pluggable.</summary>
    public required IConfigurationSection Settings { get; init; }

    /// <summary><c>LogMiner:Source:{Type}</c>, the type in Pascal case like a sink's: where any other source keeps its settings.</summary>
    public required IConfigurationSection Section { get; init; }

    /// <summary>The sink chain acknowledges a message once it is on this host's disk (a spool with <c>AckOn=Spooled</c>), not when the destination has
    /// it. A source that lets go of its log behind acknowledgements must then keep its positions on that same disk, or refuse (<see cref="ISourceProvider.Problem"/>).</summary>
    public bool AcknowledgedLocally { get; init; }

    public required ILoggerFactory Loggers { get; init; }

    /// <summary>The host's own log. What operators know from it (where it reads from, a lease, a self-test, how many streams it captures) keeps its
    /// category when a source logs it here.</summary>
    public required ILogger Log { get; init; }
}
