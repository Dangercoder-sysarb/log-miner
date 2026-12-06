namespace LogMiner.Sinks;

/// <summary>Keeps messages in memory and acknowledges immediately (tests, dry runs).</summary>
public sealed class MemorySink : ISink
{
    private readonly Lock _gate = new();
    private readonly List<SinkMessage> _messages = [];

    public string Name => "memory";
    public SinkHealth Health => new(Name, true);
    public int Count { get { lock (_gate) return _messages.Count; } }

    public IReadOnlyList<SinkMessage> Snapshot() { lock (_gate) return [.. _messages]; }
    public void Clear() { lock (_gate) _messages.Clear(); }

    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        lock (_gate) _messages.AddRange(messages);
        return ValueTask.FromResult(Task.CompletedTask);
    }

    /// <summary>What it holds of each stream (<see cref="ISink.NewestChangesAsync"/>): everything it was sent, in order.</summary>
    public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(streams);
        var answers = new Dictionary<string, StreamHolding>(StringComparer.Ordinal);
        lock (_gate)
            foreach (var (database, query) in streams)
            {
                bool Of(SinkMessage m) => m.Kind == SinkMessageKind.Change && m.Database == database;
                bool Own(SinkMessage m) => m.MessageId.StartsWith(query.IdPrefix, StringComparison.Ordinal);
                var newest = _messages.FindLastIndex(m => Of(m) && Own(m) && m.Position is not null);
                var own = _messages.FindLastIndex(m => Of(m) && Own(m));
                var later = own < 0 ? -1 : _messages.FindLastIndex(m => Of(m) && !Own(m));
                answers[database] = new StreamHolding(newest < 0 ? null : Held(_messages[newest]), later > own ? Held(_messages[later]) : null);
            }
        return ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(answers);
    }

    private static HeldChange Held(SinkMessage m) => new(m.MessageId, m.Headers, m.Payload, m.Position);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
