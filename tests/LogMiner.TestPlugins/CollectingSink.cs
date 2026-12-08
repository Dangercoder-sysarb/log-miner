using LogMiner.Hosting;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;

namespace LogMiner.TestPlugins;

/// <summary>The smallest sink provider: <c>LogMiner:Sink:Collecting</c>, <c>Name</c> (at most 40 characters).</summary>
public sealed class CollectingSinkProvider : ISinkProvider
{
    public string Type => "collecting";
    /// <summary>The sink of the newest run.</summary>
    public CollectingSink? Current { get; private set; }

    public ISink Create(IConfigurationSection section)
    {
        ArgumentNullException.ThrowIfNull(section);
        return Current = new CollectingSink(section["Name"] ?? "collecting");
    }

    public string? Problem(IConfigurationSection section) => section?["Name"] is { Length: > 40 } ? "LogMiner:Sink:Collecting:Name is longer than 40 characters" : null;

    public string? Describe(IConfigurationSection section) => $"in memory, as {section?["Name"] ?? "collecting"}";
}

/// <summary>Keeps what it is sent and acknowledges it at once; remembers whether anything came before it was started.</summary>
public sealed class CollectingSink(string name) : ISink
{
    private readonly Lock _gate = new();
    private readonly List<SinkMessage> _messages = [];

    public string Name => $"collecting({name})";
    public bool Started { get; private set; }
    public bool SentBeforeStart { get; private set; }
    public bool Disposed { get; private set; }
    public SinkHealth Health => new(Name, !Disposed);
    public IReadOnlyList<SinkMessage> Messages { get { lock (_gate) return [.. _messages]; } }

    public Task StartAsync(CancellationToken ct)
    {
        Started = true;
        return Task.CompletedTask;
    }

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        lock (_gate)
        {
            if (!Started) SentBeforeStart = true;
            _messages.AddRange(messages);
        }
        return ValueTask.FromResult(Task.CompletedTask);
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }
}
