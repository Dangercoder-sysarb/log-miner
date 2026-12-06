using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;

namespace LogMiner.Hosting;

/// <summary>
/// Creates a sink from its configuration section, <c>LogMiner:Sink:{Type}</c> with the type in Pascal case ("nats-jetstream":
/// <c>LogMiner:Sink:NatsJetStream</c>); <c>LogMiner:Sink:Type</c> chooses the provider. Register one in the service's DI container to add a
/// destination (Kafka, Event Hubs, HTTP...) without touching the capture pipeline: docs/extending.md.
/// </summary>
public interface ISinkProvider
{
    string Type { get; }
    /// <summary>A new sink for one run: the host puts the spool in front of it when that is configured, hands it to the source (which starts it), and
    /// disposes it when the run ends.</summary>
    ISink Create(IConfigurationSection section);
    /// <summary>What is wrong with the section (null: nothing), checked before anything starts: the service then exits with code 2.</summary>
    string? Problem(IConfigurationSection section) => null;
    /// <summary>Where the sink sends to, for the log; never with a secret.</summary>
    string? Describe(IConfigurationSection section) => null;
}
