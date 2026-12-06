using LogMiner.Sinks;

namespace LogMiner.Hosting;

/// <summary>
/// One run of a source: it reads its log, publishes into the sink chain the host built, keeps its positions, and lets go of its log only behind
/// acknowledged and durable positions. The host creates a new one for every run; whatever ends a run (an exception, a lost lease, a failed sink), the
/// next one starts from the durable state after a pause.
/// <para>A run: <see cref="StartAsync"/>; <see cref="CheckAsync"/> every 2 s while it captures, from the loop that also tells /livez that the run is
/// alive; then <see cref="StopAsync"/> and <see cref="IAsyncDisposable.DisposeAsync"/>, which the host bounds in time. Between the two it disposes
/// the sink, so a stop that waits for the destination comes to an end. A run that does not end ends the process (exit code 5): nothing of an old run
/// may publish after a new one has begun.</para>
/// </summary>
public interface ISource : IAsyncDisposable
{
    /// <summary>
    /// Prepares and starts capturing into <paramref name="sink"/>: the source's state (and its lease, if it has one), its checks, then the capture,
    /// which calls <see cref="ISink.StartAsync"/> once it may publish (a standby never touches the destination). Returns null once it captures; may
    /// wait as long as it takes before, telling <paramref name="host"/> where it is. Returns an exit code instead when the process has to end for good
    /// (it has logged why; 2, 4 and 5 are the host's: configuration, a failed self-test, a run that does not end). Throws when the run failed.
    /// </summary>
    Task<int?> StartAsync(ISink sink, ISourceHost host, CancellationToken ct);

    /// <summary>Called every 2 s while capturing: throws when the run cannot go on (a part of it stopped, the lease is lost). Quick: a run whose check
    /// has not come back for 2 minutes is reported as stuck by /livez.</summary>
    Task CheckAsync(CancellationToken ct);

    /// <summary>Ends capturing and saves what was acknowledged. The sink is still open. <see cref="IAsyncDisposable.DisposeAsync"/> follows, also when
    /// this has not ended in time: it releases what the run holds besides (its state store, its lease).</summary>
    Task StopAsync();

    /// <summary>The streams and the source's own numbers, for /metrics and the health line; read from other threads at any time (before the start:
    /// <see cref="SourceStatus.None"/>).</summary>
    SourceStatus Status { get; }

    /// <summary>At every health interval, after the host's line: what operators should know of the source, logged by it. Nothing by default.</summary>
    void LogHealth() { }
}

/// <summary>Where a starting source is, for /readyz and /metrics. Once <see cref="ISource.StartAsync"/> returns, the run is active.</summary>
public interface ISourceHost
{
    /// <summary>It waits until it may capture (another instance holds the lease): ready, not active.</summary>
    void Standby();

    /// <summary>It may capture and is starting; <paramref name="why"/> is what /readyz says until it captures.</summary>
    void Starting(string why);

    /// <summary>A batch of changes was acknowledged <paramref name="lag"/> after the newest of them was committed (the source's clock against this host's;
    /// never below zero): the host's histogram of the publish lag. On the way of every batch, so it costs next to nothing, and nothing unless somebody
    /// collects that histogram.</summary>
    void Published(TimeSpan lag) { }
}
