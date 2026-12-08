using LogMiner.Sinks;

namespace LogMiner.Core.Tests;

public enum SinkOutcome
{
    Ack,
    /// <summary>The destination stored the batch but the acknowledgement was lost.</summary>
    FailAfterStore,
    /// <summary>The destination did not store the batch.</summary>
    FailWithoutStore,
    /// <summary>Only the first half of the batch was stored, then the connection dropped.</summary>
    FailHalfStored,
    /// <summary>SendAsync itself throws (connection down); nothing is handed over.</summary>
    Throw,
    /// <summary>Nobody answers (a subject the account may not publish to): nothing is stored, and the call fails only at its deadline, a few calls
    /// later, or when the destination is healed.</summary>
    Unanswered,
}

/// <summary>
/// A remote destination that follows the <see cref="ISink"/> contract, with asynchronous acknowledgements (a background
/// "network" thread processes handed-over messages with small delays, so several batches are in flight at once) and scripted
/// failures. Per key it never stores a message ahead of an earlier one: when a message is not stored, every already handed-over
/// message with the same key fails too. It orders by the key alone, as a sink that knows nothing of heartbeats may: that a heartbeat which
/// fails never fails a change rests on the key the caller gives it. <see cref="Stored"/> is what the destination durably holds, duplicates included.
/// </summary>
public sealed class FaultySink : ISink
{
    private sealed class Batch(SinkOutcome outcome, IReadOnlyList<SinkMessage> messages)
    {
        public readonly SinkOutcome Outcome = outcome;
        public readonly int Count = messages.Count;
        public readonly IReadOnlyList<SinkMessage> Messages = messages;
        public readonly TaskCompletionSource Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Done;
        public bool Failed;
        public int Epoch;
        public (int Seq, string Id) Newest;
        /// <summary>It failed because a message of its key handed over before it was not stored: that one.</summary>
        public SinkMessage? Behind;
    }

    private sealed record Item(SinkMessage Message, Batch Batch, int Index);

    private readonly object _gate = new(); // Monitor.Wait/Pulse
    private readonly Queue<SinkOutcome> _script = new();
    private readonly LinkedList<Item> _pending = new();
    private readonly List<SinkMessage> _stored = [];
    private readonly Thread _network;
    private volatile bool _stop;

    public FaultySink()
    {
        _network = new Thread(NetworkLoop) { IsBackground = true, Name = "faulty-sink-network" };
        _network.Start();
    }

    public string Name => "faulty";
    public SinkHealth Health => new(Name, true);
    public int Sends { get; private set; }

    private volatile bool _paused;
    /// <summary>The destination is down: nothing handed over is stored or answered until it is up again. What a client that goes away meanwhile handed
    /// over goes with it (<see cref="DisposeAsync"/>).</summary>
    public bool Paused
    {
        get => _paused;
        set { _paused = value; lock (_gate) Monitor.PulseAll(_gate); }
    }

    public IReadOnlyList<SinkMessage> Stored { get { lock (_gate) return [.. _stored]; } }
    public int Pending { get { lock (_gate) return _pending.Count; } }

    // ---- heartbeats: no receipt (as JetStreamSink), checked when they are handed over, and refused on purpose
    private readonly List<SinkMessage> _acknowledged = [];
    private readonly Queue<SinkOutcome> _heartbeatScript = new();

    /// <summary>The messages of every call that was acknowledged, in that order: also those a power failure took later.</summary>
    public IReadOnlyList<SinkMessage> Acknowledged { get { lock (_gate) return [.. _acknowledged]; } }
    /// <summary>Called with every heartbeat that is handed over, on the sender's thread, before anything happens to it.</summary>
    public Action<SinkMessage>? OnHeartbeat { get; set; }
    /// <summary>What happens to the next heartbeats (the data's script is not touched by them).</summary>
    public void ScriptHeartbeats(IEnumerable<SinkOutcome> outcomes) { lock (_gate) foreach (var o in outcomes) _heartbeatScript.Enqueue(o); }

    private readonly List<(Batch Batch, int Deadline)> _unanswered = [];
    private readonly List<Batch> _heartbeats = [];

    /// <summary>Heartbeats of the key that the producer of now handed over and that are not answered yet.</summary>
    public int UnansweredHeartbeats(string key)
    {
        lock (_gate) return _heartbeats.Count(b => b.Epoch == _epoch && !b.Tcs.Task.IsCompleted && b.Messages[0].Key == key);
    }

    /// <summary>Those nobody answers fail at their deadline (counted in calls), or all of them now. Caller holds _gate.</summary>
    private void Expire(bool all)
    {
        foreach (var (b, deadline) in _unanswered.Where(u => all || u.Deadline <= Sends).ToList())
        {
            _unanswered.Remove((b, deadline));
            b.Tcs.TrySetException(new IOException($"{HeartbeatRefused}: no answer by its deadline"));
        }
    }

    // ---- receipts, and a destination that acknowledges what is in memory and syncs now and then
    private int _epoch, _synced;
    private (int Seq, string Id)? _receipt;

    public string? ReceiptOf(string database) { lock (_gate) return _receipt is { } r ? $"{r.Seq}|{r.Id}" : null; }

    public ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct)
    {
        lock (_gate)
            return ValueTask.FromResult<IReadOnlyDictionary<string, ReceiptState>>(receipts.ToDictionary(r => r.Key, r =>
            {
                var p = r.Value.Split('|', 2);
                var seq = int.Parse(p[0], System.Globalization.CultureInfo.InvariantCulture);
                return seq <= _stored.Count && _stored[seq - 1].MessageId == p[1] ? ReceiptState.Present : ReceiptState.Lost;
            }));
    }

    /// <summary>What it holds of each stream: the newest change of the stream's identity (never a heartbeat, never a row or marker of a load: they have no
    /// position), with its receipt, and the newest message of another identity of the database if it was stored after every message of this one. It keeps
    /// every message it stores, a change sent again too, after newer ones (as JetStream after its duplicate window), so its last change may be an older one:
    /// the newest is found as JetStream finds it, read back from the last message until nothing further back was stored after the position was saved
    /// (<see cref="NewestChangeScan"/>, with the receipt as the bound while it still names the message it named). The model then checks that reading.</summary>
    public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct)
    {
        lock (_gate)
            return ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(streams.ToDictionary(s => s.Key, s =>
            {
                bool Of(SinkMessage m) => m.Kind == SinkMessageKind.Change && m.Database == s.Key;
                bool Own(SinkMessage m) => m.MessageId.StartsWith(s.Value.IdPrefix, StringComparison.Ordinal);
                // the receipt's message is still the one it named (a destination restored from an older backup may have stored another one there since)
                ulong? stood = s.Value.Receipt?.Split('|', 2) is [var n, var id] && int.TryParse(n, System.Globalization.CultureInfo.InvariantCulture, out var seq)
                               && seq >= 1 && seq <= _stored.Count && _stored[seq - 1].MessageId == id ? (ulong)seq : null;
                var scan = new NewestChangeScan(s.Value.StoredAt, stood);
                for (var i = _stored.Count - 1; i >= 0; i--)
                    if (Of(_stored[i]) && !scan.Add((ulong)(i + 1), Own(_stored[i]) && _stored[i].Position is not null, Own(_stored[i]) ? _stored[i].Position : null)) break;
                var own = _stored.FindLastIndex(m => Of(m) && Own(m));
                var later = own < 0 ? -1 : _stored.FindLastIndex(m => Of(m) && !Own(m));
                return new StreamHolding(scan.Newest is { } newest ? Held((int)newest - 1) : null, later > own ? Held(later) : null);
            }));
    }

    private HeldChange Held(int i) => new(_stored[i].MessageId, _stored[i].Headers, _stored[i].Payload, _stored[i].Position, $"{i + 1}|{_stored[i].MessageId}");

    /// <summary>Called with every change that is handed over (not heartbeats), on the sender's thread, before anything happens to it.</summary>
    public Action<SinkMessage>? OnChange { get; set; }

    /// <summary>Restored from an older backup: the newest <paramref name="most"/> messages are gone, also those that were on disk. Returns how many.</summary>
    public int LoseBeyondSync(int most)
    {
        lock (_gate)
        {
            foreach (var p in _pending) p.Batch.Tcs.TrySetException(new IOException("the destination was restored"));
            _pending.Clear();
            Expire(all: true); // nor does it answer a heartbeat it was handed before
            var n = Math.Min(most, _stored.Count);
            _stored.RemoveRange(_stored.Count - n, n);
            _synced = Math.Min(_synced, _stored.Count);
            return n;
        }
    }

    /// <summary>What is stored now is on disk.</summary>
    public void Sync() { lock (_gate) _synced = _stored.Count; }
    /// <summary>The producer is another process: it has had no acknowledgement yet.</summary>
    public void NewProducer() { lock (_gate) (_receipt, _epoch) = (null, _epoch + 1); }
    /// <summary>The power fails: what was on its way is gone, and up to <paramref name="most"/> of what was stored since the last sync. Returns how many.</summary>
    public int LoseTail(int most)
    {
        lock (_gate)
        {
            foreach (var p in _pending) p.Batch.Tcs.TrySetException(new IOException("the power failed"));
            _pending.Clear();
            Expire(all: true);
            var n = Math.Min(most, _stored.Count - _synced);
            _stored.RemoveRange(_stored.Count - n, n);
            return n;
        }
    }

    public void Script(IEnumerable<SinkOutcome> outcomes) { lock (_gate) foreach (var o in outcomes) _script.Enqueue(o); }
    public void Heal() { lock (_gate) { _script.Clear(); _heartbeatScript.Clear(); Expire(all: true); } }

    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;

    public const string HeartbeatRefused = "a heartbeat failed (scripted)";

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        var heartbeat = messages.Any(m => m.Kind == SinkMessageKind.Heartbeat);
        if (heartbeat) foreach (var m in messages) OnHeartbeat?.Invoke(m);
        else foreach (var m in messages) OnChange?.Invoke(m);
        lock (_gate)
        {
            Sends++;
            Expire(all: false);
            var outcome = heartbeat ? (_heartbeatScript.Count > 0 ? _heartbeatScript.Dequeue() : SinkOutcome.Ack) : _script.Count > 0 ? _script.Dequeue() : SinkOutcome.Ack;
            if (outcome == SinkOutcome.Throw) return ValueTask.FromException<Task>(new IOException(heartbeat ? HeartbeatRefused : "connection refused (scripted)"));
            var batch = new Batch(outcome, messages) { Epoch = _epoch };
            if (heartbeat)
            {
                _heartbeats.RemoveAll(b => b.Tcs.Task.IsCompleted);
                _heartbeats.Add(batch);
            }
            if (outcome == SinkOutcome.Unanswered)
            {
                _unanswered.Add((batch, Sends + 3));
                return ValueTask.FromResult(batch.Tcs.Task);
            }
            if (messages.Count == 0) batch.Tcs.SetResult();
            for (var i = 0; i < messages.Count; i++) _pending.AddLast(new Item(messages[i], batch, i));
            Monitor.PulseAll(_gate);
            return ValueTask.FromResult(batch.Tcs.Task);
        }
    }

    private void NetworkLoop()
    {
        var rng = new Random(12345);
        // Outcomes reach the producer one network step late (like a real remote): the producer may hand over more in the
        // window between "the destination failed a message" and "the producer learns about it".
        var deferred = new List<(Batch Batch, bool Failed)>();
        while (!_stop)
        {
            lock (_gate)
            {
                while ((_paused || (_pending.Count == 0 && deferred.Count == 0)) && !_stop) Monitor.Wait(_gate, 50);
            }
            if (_stop) return;
            if (rng.Next(3) == 0) Thread.Sleep(1); // let the producer hand over more: overlapping in-flight batches
            var completions = new List<(Batch Batch, bool Failed)>();
            lock (_gate)
            {
                var budget = rng.Next(1, 4);
                while (budget-- > 0 && _pending.First is { } node)
                {
                    _pending.RemoveFirst();
                    var (m, b, index) = node.Value;
                    var stored = b.Outcome switch
                    {
                        SinkOutcome.Ack or SinkOutcome.FailAfterStore => true,
                        SinkOutcome.FailHalfStored => index < b.Count / 2,
                        _ => false,
                    };
                    if (stored)
                    {
                        _stored.Add(m);
                        if (m.Kind == SinkMessageKind.Change) b.Newest = (_stored.Count, m.MessageId); // a heartbeat is no receipt (ISink)
                    }
                    if (!stored || b.Outcome == SinkOutcome.FailAfterStore) b.Failed = true;
                    Finish(b, completions);
                    if (!stored)
                    {
                        // contract: nothing with the same key may overtake the failed message
                        for (var n = _pending.First; n is not null;)
                        {
                            var next = n.Next;
                            if (n.Value.Message.Key == m.Key)
                            {
                                _pending.Remove(n);
                                n.Value.Batch.Failed = true;
                                n.Value.Batch.Behind ??= m;
                                Finish(n.Value.Batch, completions);
                            }
                            n = next;
                        }
                    }
                }
            }
            foreach (var (b, failed) in deferred)
                if (failed) b.Tcs.TrySetException(new IOException(b.Messages.Any(m => m.Kind == SinkMessageKind.Heartbeat) ? HeartbeatRefused
                    : b.Behind is { Kind: SinkMessageKind.Heartbeat } beat ? $"{HeartbeatRefused}, and with it a change behind it on its key ({beat.MessageId})" : $"scripted {b.Outcome}"));
                else
                {
                    lock (_gate)
                    {
                        if (b.Epoch == _epoch && b.Newest.Seq > (_receipt?.Seq ?? 0)) _receipt = b.Newest;
                        _acknowledged.AddRange(b.Messages);
                    }
                    b.Tcs.TrySetResult();
                }
            deferred = completions;
        }
    }

    private static void Finish(Batch b, List<(Batch, bool)> completions)
    {
        if (++b.Done == b.Count) completions.Add((b, b.Failed));
    }

    /// <summary>The remote outlives its clients (a restarted spool disposes its inner sink); stop it explicitly. A client that goes away while the
    /// destination is down takes with it what it handed over and the destination did not take (a client's buffer while it cannot connect): it is never
    /// stored, also not once the destination is up again, when another process has taken over and asked it what it holds. Found as a flaky fixed case of
    /// the pipeline model: a spool whose hand-overs failed when the destination was restored handed its records over again, and they were stored behind
    /// the restored end after the spool had ended, ahead of what the next process sent again ("out of order"), or making the destination's newest change say
    /// that it held everything up to the position (2 changes never delivered).</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
            if (_paused)
            {
                foreach (var p in _pending) p.Batch.Tcs.TrySetException(new IOException("the producer ended while the destination was down"));
                _pending.Clear();
            }
        return ValueTask.CompletedTask;
    }

    public void Shutdown()
    {
        _stop = true;
        lock (_gate)
        {
            Expire(all: true);
            Monitor.PulseAll(_gate);
        }
    }
}
