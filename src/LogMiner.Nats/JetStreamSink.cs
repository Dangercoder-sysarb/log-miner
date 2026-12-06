using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using LogMiner.Sinks;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace LogMiner.Nats;

public sealed class JetStreamSinkOptions
{
    /// <summary>Servers, credentials and TLS.</summary>
    public NatsConnectionOptions Connection { get; init; } = new();
    /// <summary>Shorthand for <see cref="NatsConnectionOptions.Url"/> of <see cref="Connection"/>.</summary>
    public string Url { get => Connection.Url; init => Connection = Connection with { Url = value }; }
    public string StreamName { get; init; } = "LOGMINER";
    /// <summary>Subjects the stream captures (must cover the encoder's destination template).</summary>
    public string[] StreamSubjects { get; init; } = ["cdc.>"];
    public TimeSpan MaxAge { get; init; } = TimeSpan.FromDays(7);
    /// <summary>JetStream de-duplication window for Nats-Msg-Id. Keep it well above the longest expected restart.</summary>
    public TimeSpan DuplicateWindow { get; init; } = TimeSpan.FromMinutes(10);
    public int Replicas { get; init; } = 1;
    public TimeSpan AckTimeout { get; init; } = TimeSpan.FromSeconds(10);
    /// <summary>Create the stream when it does not exist (disable when the stream is managed elsewhere). A stream that exists is never changed.</summary>
    public bool ManageStream { get; init; } = true;
    public string ClientName { get; init; } = $"logminer@{Environment.MachineName}";
}

/// <summary>
/// NATS JetStream <see cref="ISink"/>.
/// <para><b>Ordering.</b> One lane per <see cref="SinkMessage.Key"/> with at most one unacknowledged message: the next message of
/// a key is published only after the previous one's PubAck. A lost message therefore can never be overtaken by a later one.
/// When a message is rejected, it and every queued message of that key fail; other keys are unaffected and keep flowing.</para>
/// <para><b>Nothing is sent late.</b> The client keeps what it could not send and sends it when it is connected again, by then possibly after
/// newer messages and after the duplicate window. So a connection on which anything went unanswered (or that broke) is given up for good, with
/// everything in it, and a new one is opened; meanwhile every send fails at once.</para>
/// <para><b>Acknowledgement.</b> Only a PubAck that names the configured stream and a sequence number counts (a subscriber that happens to answer
/// does not, nor does another stream that captures the subject).</para>
/// <para><b>What it had acknowledged may be gone.</b> A server acknowledges what is in memory and syncs later (sync_interval); after a power loss the end
/// of the stream is missing. Every new connection is checked against the newest message that was acknowledged before anything is sent over it; when
/// that is gone the sink fails for good (<see cref="SinkHealth.Failed"/>), and whoever starts it again goes back first (<see cref="VerifyAsync"/>).
/// Otherwise newer messages would take the sequence numbers of the lost ones, and lie before their repetition.</para>
/// <para><b>Idempotency.</b> Nats-Msg-Id = <see cref="SinkMessage.MessageId"/>, so resends inside the duplicate window are
/// dropped by the server.</para>
/// <para><b>Heartbeats</b> are no messages of their stream: neither a receipt nor the newest message a new connection is checked against. When the
/// stream allows roll-ups (read at every connect) they carry <c>Nats-Rollup: sub</c>, and the stream keeps the newest of each heartbeat subject. A
/// stream it creates allows them.</para>
/// </summary>
public sealed class JetStreamSink(JetStreamSinkOptions options) : ISink
{
    private sealed class Item(SinkMessage message, Lane lane)
    {
        public readonly SinkMessage Message = message;
        public readonly Lane Lane = lane;
        public readonly TaskCompletionSource Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public long Deadline;
    }

    private sealed class Lane(string key)
    {
        public readonly string Key = key;
        public readonly Queue<Item> Queue = new();
        public Item? InFlight;
    }

    private readonly Lock _gate = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentDictionary<string, (ulong Seq, string Id, DateTimeOffset At)> _acked = new(StringComparer.Ordinal);
    private (ulong Seq, string Id) _newest; // of all databases
    private Connection? _current;
    private volatile string? _failed;
    private Task? _reconnecting;
    private DateTimeOffset? _streamCreated;
    private long _duplicates, _connections;
    private string? _lastError;
    private DateTimeOffset? _lastErrorAt;

    public string Name => $"nats-jetstream({options.StreamName})";
    public long Duplicates => Interlocked.Read(ref _duplicates);
    /// <summary>Connections opened so far.</summary>
    public long Connections => Interlocked.Read(ref _connections);

    public SinkHealth Health
    {
        get
        {
            var c = _current;
            return new SinkHealth(Name, _failed is null && c is { Broken: false }, c?.Queued ?? 0, 0, null, _failed ?? _lastError, _lastErrorAt, _failed is not null);
        }
    }

    /// <summary>The server's max_payload (headers count, too) and the stream's max message size.</summary>
    public long MaxPayloadBytes => Interlocked.Read(ref _maxPayload);
    private long _maxPayload = long.MaxValue;

    /// <summary>Null when the stream keeps only the newest heartbeat of a subject (it allows roll-ups), as of the last connect.</summary>
    public string? HeartbeatRetention { get; private set; }

    public async Task StartAsync(CancellationToken ct) => _current = await ConnectAsync(ct);

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
        if (_failed is { } why) throw new IOException(why);
        var c = _current ?? throw new InvalidOperationException("sink not started");
        return ValueTask.FromResult(c.Send(messages));
    }

    /// <summary>Does the stream hold what it acknowledged? Asked before SQL Server may give up its log. What has expired since (the stream's MaxAge)
    /// is not missing; what was purged or deleted before is.</summary>
    public async ValueTask<IReadOnlyDictionary<string, string>> AuditAsync(IReadOnlyCollection<string> databases, CancellationToken ct)
    {
        Dictionary<string, string> All(string problem) => databases.ToDictionary(d => d, _ => problem, StringComparer.Ordinal);
        if (_failed is { } why) return All(why);
        var c = _current;
        if (c is null or { Broken: true }) return All($"not connected to the stream {options.StreamName}");
        var stream = await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: ct);
        if (_streamCreated is { } created && stream.Info.Created != created) return All($"the stream {options.StreamName} was deleted and created again ({stream.Info.Created:O}); what was published before is gone");
        var problems = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var db in databases)
        {
            if (!_acked.TryGetValue(db, out var last)) continue;
            if (stream.Info.Config.MaxAge is { Ticks: > 0 } age && DateTimeOffset.UtcNow - last.At > age) continue;
            switch (await StateAsync(stream, last.Seq, last.Id, ct))
            {
                case MessageState.Beyond: problems[db] = $"the stream {options.StreamName} ends at {stream.Info.State.LastSeq}, but acknowledged {last.Seq} ({last.Id}): it lost acknowledged messages"; break;
                case MessageState.Other: problems[db] = $"message {last.Seq} of the stream {options.StreamName} is not {last.Id}, which was acknowledged as such"; break;
                case MessageState.Gone: problems[db] = $"the stream {options.StreamName} does not hold message {last.Seq} ({last.Id}) any more, which it acknowledged (purged, or beyond its limits)"; break;
            }
        }
        return problems;
    }

    private enum MessageState { There, Gone, Beyond, Other }

    private static async Task<MessageState> StateAsync(INatsJSStream stream, ulong seq, string id, CancellationToken ct)
    {
        if (seq > stream.Info.State.LastSeq) return MessageState.Beyond;
        if (seq < stream.Info.State.FirstSeq) return MessageState.Gone;
        try
        {
            var got = await stream.GetAsync(new StreamMsgGetRequest { Seq = seq }, ct);
            var headers = got.Message.Hdrs is null ? "" : Encoding.UTF8.GetString(Convert.FromBase64String(got.Message.Hdrs));
            return headers.Contains($"Nats-Msg-Id: {id}\r\n", StringComparison.Ordinal) ? MessageState.There : MessageState.Other;
        }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404) { return MessageState.Gone; }
    }

    /// <summary>Stream, when it was created, sequence and id of the newest message acknowledged of the database.</summary>
    public string? ReceiptOf(string database) => _streamCreated is { } created && _acked.TryGetValue(database, out var last)
        ? string.Join('|', "js", Uri.EscapeDataString(options.StreamName), created.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture), last.Seq.ToString(System.Globalization.CultureInfo.InvariantCulture), last.Id) : null;

    public async ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct)
    {
        var c = _current ?? throw new InvalidOperationException("sink not started");
        var stream = await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: ct);
        var states = new ConcurrentDictionary<string, ReceiptState>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(receipts, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (receipt, token) =>
        {
            var p = receipt.Value.Split('|', 5);
            if (p.Length != 5 || p[0] != "js" || !long.TryParse(p[2], out var created) || !ulong.TryParse(p[3], out var seq)) { states[receipt.Key] = ReceiptState.Unknown; return; }
            if (p[1] != Uri.EscapeDataString(options.StreamName) || created != stream.Info.Created.UtcTicks) { states[receipt.Key] = ReceiptState.OtherDestination; return; }
            states[receipt.Key] = await StateAsync(stream, seq, p[4], token) switch
            {
                MessageState.There => ReceiptState.Present, MessageState.Gone => ReceiptState.Unknown, _ => ReceiptState.Lost,
            };
            // from now on every new connection is checked against it, too: it may be in memory only
            if (states[receipt.Key] == ReceiptState.Present) lock (_gate) if (seq > _newest.Seq) _newest = (seq, p[4]);
        });
        return states;
    }

    /// <summary>Messages looked at before it cannot tell: a load of more rows than that behind the newest change of a database.</summary>
    internal const int LookBackLimit = 100_000;

    /// <summary>
    /// The newest change of each database the stream holds (<see cref="ISink.NewestChangesAsync"/>): the newest message on the database's subjects, in one
    /// request ($JS.API.STREAM.MSG.GET with <c>last_by_subj</c> and the wildcard filter; measured on nats-server 2.15.3: the highest sequence of all subjects
    /// that match, a heartbeat's subject does not). While that is a row or a marker of a load (<c>lm-op</c> other than c, u, d), the newest before it, read
    /// from further back in windows that grow, through an ordered consumer of the filter that delivers headers only (a request per message would take
    /// minutes after a load of every database), up to <see cref="LookBackLimit"/> messages. A subject is not an identity: two databases can share a
    /// sanitised one, so a message of another database (<c>lm-db</c>) makes the answer ambiguous (left out: cannot tell).
    /// </summary>
    public async ValueTask<IReadOnlyDictionary<string, HeldChange?>> NewestChangesAsync(IReadOnlyDictionary<string, string> streams, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(streams);
        var c = _current ?? throw new InvalidOperationException("sink not started");
        var js = new NatsJSContext(c.Nats);
        var stream = await js.GetStreamAsync(options.StreamName, cancellationToken: ct);
        var answers = new ConcurrentDictionary<string, HeldChange?>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(streams, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (s, token) =>
        {
            var (told, change) = await NewestChangeAsync(js, stream, s.Key, s.Value, token);
            if (told) answers[s.Key] = change;
        });
        return answers;
    }

    private static async Task<(bool Told, HeldChange? Change)> NewestChangeAsync(NatsJSContext js, INatsJSStream stream, string database, string filter, CancellationToken ct)
    {
        var db = EventEncoder.HeaderValue(database);
        if (await MessageAsync(stream, new StreamMsgGetRequest { LastBySubj = filter }, ct) is not { } newest) return (true, null);
        var (headers, kind) = Read(newest, db);
        if (kind == Kind.Other) return (false, null);
        if (kind == Kind.Change) return (true, Held(stream, newest, headers));
        // the newest message of the database is a load's: the newest change is before it
        var end = newest.Seq;
        var first = Math.Max(1, stream.Info.State.FirstSeq);
        var looked = 0;
        for (ulong span = 256; end > first; span = Math.Min(span * 16, ulong.MaxValue / 32))
        {
            var from = end - first > span ? end - span : first;
            var consumer = await js.CreateOrderedConsumerAsync(stream.Info.Config.Name!, new NatsJSOrderedConsumerOpts
            {
                FilterSubjects = [filter], DeliverPolicy = ConsumerConfigDeliverPolicy.ByStartSequence, OptStartSeq = from, HeadersOnly = true,
            }, ct);
            ulong? last = null;
            for (var reached = false; !reached;)
            {
                var got = 0;
                await foreach (var m in consumer.FetchAsync<byte[]>(new NatsJSFetchOpts { MaxMsgs = 1000, Expires = TimeSpan.FromSeconds(2) }, cancellationToken: ct))
                {
                    got++;
                    var seq = m.Metadata?.Sequence.Stream ?? 0;
                    if (seq >= end) { reached = true; break; }
                    if (++looked > LookBackLimit) return (false, null);
                    string? Get(string name) => m.Headers is { } h && h.TryGetValue(name, out var v) ? v.ToString() : null;
                    if (Get("lm-db") != db) return (false, null);
                    if (Get("lm-op") is "c" or "u" or "d") last = seq;
                }
                if (got == 0) reached = true; // the window's end went away meanwhile
            }
            if (last is { } at)
                return await MessageAsync(stream, new StreamMsgGetRequest { Seq = at }, ct) is { } change ? (true, Held(stream, change, Read(change, db).Headers)) : (false, null);
            end = from;
        }
        return (true, null); // of the database there are rows and markers of loads only
    }

    private enum Kind { Change, Load, Other }

    /// <summary>The headers of a stored message, and whether it is a change of the database (lm-op c, u or d), a row or marker of a load (or a heartbeat), or
    /// another database's.</summary>
    private static (List<KeyValuePair<string, string>> Headers, Kind Kind) Read(StoredMessage m, string db)
    {
        var headers = new List<KeyValuePair<string, string>>();
        if (m.Hdrs is { Length: > 0 } encoded)
            foreach (var line in Encoding.UTF8.GetString(Convert.FromBase64String(encoded)).Split("\r\n").Skip(1)) // NATS/1.0 first
            {
                var colon = line.IndexOf(':', StringComparison.Ordinal);
                if (colon > 0) headers.Add(new(line[..colon], line[(colon + 1)..].TrimStart(' ')));
            }
        string? Get(string name) => headers.FirstOrDefault(h => h.Key == name).Value;
        return (headers, Get("lm-db") != db ? Kind.Other : Get("lm-op") is "c" or "u" or "d" ? Kind.Change : Kind.Load);
    }

    /// <summary>With the receipt <see cref="ReceiptOf"/> would give for it.</summary>
    private static HeldChange Held(INatsJSStream stream, StoredMessage m, List<KeyValuePair<string, string>> headers)
    {
        var id = headers.FirstOrDefault(h => h.Key == "Nats-Msg-Id").Value ?? "";
        return new(id, headers, m.Data.ToArray(), Receipt: string.Join('|', "js", Uri.EscapeDataString(stream.Info.Config.Name!),
            stream.Info.Created.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture), m.Seq.ToString(System.Globalization.CultureInfo.InvariantCulture), id));
    }

    private static async Task<StoredMessage?> MessageAsync(INatsJSStream stream, StreamMsgGetRequest request, CancellationToken ct)
    {
        try { return (await stream.GetAsync(request, ct)).Message; }
        catch (NatsJSApiException ex) when (ex.Error.Code == 404) { return null; }
    }

    private void Note(Exception ex)
    {
        _lastError = $"{ex.GetType().Name}: {ex.Message}";
        _lastErrorAt = DateTimeOffset.UtcNow;
    }

    private async Task<Connection> ConnectAsync(CancellationToken ct)
    {
        var nats = new NatsConnection(options.Connection.ApplyTo(NatsOpts.Default with
        {
            Name = options.ClientName,
            SubPendingChannelFullMode = System.Threading.Channels.BoundedChannelFullMode.Wait,
            HeaderEncoding = Encoding.UTF8, // database and table names are any Unicode; message ids are ASCII by themselves
            IgnoreAuthErrorAbort = true,
        }));
        try
        {
            await nats.ConnectAsync().AsTask().WaitAsync(options.AckTimeout, ct);
            var js = new NatsJSContext(nats);
            INatsJSStream stream;
            try { stream = await js.GetStreamAsync(options.StreamName, cancellationToken: ct); }
            catch (NatsJSApiException ex) when (ex.Error.Code == 404 && options.ManageStream)
            {
                stream = await js.CreateStreamAsync(new StreamConfig(options.StreamName, options.StreamSubjects)
                {
                    Storage = StreamConfigStorage.File,
                    Retention = StreamConfigRetention.Limits,
                    Discard = StreamConfigDiscard.Old,
                    MaxAge = options.MaxAge,
                    DuplicateWindow = options.DuplicateWindow,
                    NumReplicas = options.Replicas,
                    MaxMsgSize = 8 * 1024 * 1024,
                    AllowRollupHdrs = true, // heartbeats: only the newest of each database is kept
                    Description = "logminer change events (SQL Server transaction log)",
                }, ct);
            }
            _streamCreated ??= stream.Info.Created;
            // nats-server 2.15 refuses roll-ups together with deny_purge (10052), and deny_purge cannot be cancelled by an edit
            var config = stream.Info.Config;
            var rollup = config.AllowRollupHdrs && !config.DenyPurge;
            var kept = config.MaxAge is { Ticks: > 0 } a ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"for {a.TotalDays:0.##} days (its MaxAge)") : "for as long as its limits let it (it has no MaxAge)";
            HeartbeatRetention = rollup ? null
                : config.DenyPurge ? $"the stream {options.StreamName} denies purges, which roll-ups need, and that cannot be changed: it keeps every heartbeat {kept}"
                : $"the stream {options.StreamName} does not allow roll-ups, so it keeps every heartbeat {kept}; to keep only the newest of each database: nats stream edit {options.StreamName} --allow-rollup";
            var limit = Math.Min(nats.ServerInfo?.MaxPayload is > 0 and var server ? server : long.MaxValue, stream.Info.Config.MaxMsgSize is > 0 and var size ? size : long.MaxValue);
            Interlocked.Exchange(ref _maxPayload, limit == long.MaxValue ? limit : Math.Max(1024, limit - 8192));
            if (stream.Info.Config.DuplicateWindow < options.DuplicateWindow)
                Note(new NatsJSException($"the stream {options.StreamName} de-duplicates over {stream.Info.Config.DuplicateWindow} only (configured: {options.DuplicateWindow}); it is not changed"));
            var inbox = $"_INBOX.logminer.{Guid.NewGuid():N}";
            var acks = await nats.SubscribeCoreAsync<byte[]>($"{inbox}.*", cancellationToken: CancellationToken.None);
            Interlocked.Increment(ref _connections);
            return new Connection(this, options, nats, inbox, acks, rollup);
        }
        catch
        {
            await CloseAsync(nats);
            throw;
        }
    }

    /// <summary>The connection is over: a new one is opened in its place.</summary>
    private void Lost(Connection c, Exception why)
    {
        Note(why);
        lock (_gate)
        {
            if (!ReferenceEquals(_current, c) || _reconnecting is { IsCompleted: false } || _stop.IsCancellationRequested) return;
            _reconnecting = Task.Run(ReconnectAsync, CancellationToken.None);
        }
    }

    private async Task ReconnectAsync()
    {
        var wait = TimeSpan.FromMilliseconds(50);
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                var c = await ConnectAsync(_stop.Token);
                string? lost;
                try { lost = await WentBackAsync(c, _stop.Token); }
                catch { await c.DisposeAsync(); throw; }
                if (lost is not null)
                {
                    _failed = lost;
                    Note(new NatsJSException(lost));
                    await c.DisposeAsync();
                    return;
                }
                lock (_gate)
                {
                    if (!_stop.IsCancellationRequested) { _current = c; return; }
                }
                await c.DisposeAsync();
                return;
            }
            catch (Exception ex) when (!_stop.IsCancellationRequested) { Note(ex); }
            catch (Exception) { return; }
            try { await Task.Delay(wait, _stop.Token); } catch (OperationCanceledException) { return; }
            wait = TimeSpan.FromMilliseconds(Math.Min(5000, wait.TotalMilliseconds * 2));
        }
    }

    /// <summary>Before anything is sent over a new connection: a stream that does not have what it acknowledged last has lost the end of itself.</summary>
    private async Task<string?> WentBackAsync(Connection c, CancellationToken ct)
    {
        (ulong Seq, string Id) newest;
        lock (_gate) newest = _newest;
        if (newest.Seq == 0) return null;
        var stream = await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: ct);
        if (_streamCreated is { } created && stream.Info.Created != created) return $"the stream {options.StreamName} was deleted and created again ({stream.Info.Created:O}); what was published before is gone";
        return await StateAsync(stream, newest.Seq, newest.Id, ct) is MessageState.Beyond or MessageState.Other
            ? $"the stream {options.StreamName} (which ends at {stream.Info.State.LastSeq}) does not have message {newest.Seq} ({newest.Id}) any more: it lost what it had acknowledged" : null;
    }

    private static async Task CloseAsync(NatsConnection nats)
    {
        try { await nats.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)); }
        catch (Exception) { /* it is given up either way */ }
    }

    public async ValueTask DisposeAsync()
    {
        Connection? c;
        Task? reconnecting;
        lock (_gate)
        {
            if (_stop.IsCancellationRequested) return;
            _stop.Cancel();
            (c, reconnecting) = (_current, _reconnecting);
        }
        if (reconnecting is not null) try { await reconnecting.WaitAsync(TimeSpan.FromSeconds(5)); } catch (TimeoutException) { }
        if (c is not null) await c.DisposeAsync();
    }

    /// <summary>One connection, and everything that is sent over it. It ends as a whole.</summary>
    private sealed class Connection : IAsyncDisposable
    {
        private readonly JetStreamSink _sink;
        private readonly JetStreamSinkOptions _options;
        private readonly string _inbox;
        private readonly INatsSub<byte[]> _acks;
        private readonly Lock _gate = new();
        private readonly Dictionary<string, Lane> _lanes = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<long, Item> _awaiting = new();
        private readonly CancellationTokenSource _end = new();
        private readonly Task _ackLoop, _timeoutLoop;
        private readonly bool _rollup;
        private Exception? _broken;
        private long _seq, _queued;
        private Task? _closing;

        /// <param name="rollup">The stream allows roll-ups: heartbeats replace the one before on their subject.</param>
        public Connection(JetStreamSink sink, JetStreamSinkOptions options, NatsConnection nats, string inbox, INatsSub<byte[]> acks, bool rollup)
        {
            (_sink, _options, Nats, _inbox, _acks, _rollup) = (sink, options, nats, inbox, acks, rollup);
            nats.ConnectionDisconnected += (_, _) => { Break(new IOException("the connection to NATS was lost")); return default; };
            _ackLoop = Task.Run(AckLoopAsync);
            _timeoutLoop = Task.Run(TimeoutLoopAsync);
            if (nats.ConnectionState != NatsConnectionState.Open) Break(new IOException("the connection to NATS was lost"));
        }

        public NatsConnection Nats { get; }
        public bool Broken => Volatile.Read(ref _broken) is not null;
        public long Queued => Interlocked.Read(ref _queued);

        public Task Send(IReadOnlyList<SinkMessage> messages)
        {
            var acks = new Task[messages.Count];
            var start = new List<Item>();
            lock (_gate)
            {
                if (_broken is not null) throw new IOException("not connected to NATS: " + _broken.Message, _broken);
                for (var i = 0; i < messages.Count; i++)
                {
                    var m = messages[i];
                    if (!_lanes.TryGetValue(m.Key, out var lane)) _lanes[m.Key] = lane = new Lane(m.Key);
                    var item = new Item(m, lane);
                    acks[i] = item.Tcs.Task;
                    if (lane.InFlight is null) { lane.InFlight = item; start.Add(item); }
                    else lane.Queue.Enqueue(item);
                    Interlocked.Increment(ref _queued);
                }
            }
            foreach (var item in start) _ = TransmitAsync(item);
            return acks.Length == 1 ? acks[0] : Task.WhenAll(acks);
        }

        /// <summary>Never throws: whatever happens ends in the message's lane or in the connection.</summary>
        private async Task TransmitAsync(Item item)
        {
            var id = Interlocked.Increment(ref _seq);
            item.Deadline = Environment.TickCount64 + (long)_options.AckTimeout.TotalMilliseconds;
            _awaiting[id] = item; // before it is sent: it has a deadline whatever happens to the sending
            try
            {
                var m = item.Message;
                var headers = new NatsHeaders { ["Nats-Msg-Id"] = m.MessageId, ["Nats-Expected-Stream"] = _options.StreamName };
                if (m.ContentType is not null) headers["Content-Type"] = m.ContentType;
                foreach (var (k, v) in m.Headers) headers[k] = v;
                if (_rollup && m.Kind == SinkMessageKind.Heartbeat) headers["Nats-Rollup"] = "sub"; // the stream keeps the newest of its subject
                await Nats.PublishAsync(m.Destination, m.Payload.ToArray(), headers: headers, replyTo: $"{_inbox}.{id}", cancellationToken: _end.Token);
            }
            catch (Exception ex) when (ex is NatsPayloadTooLargeException or ArgumentException or FormatException or InvalidOperationException)
            {
                if (_awaiting.TryRemove(id, out _)) Fail(item.Lane, ex); // this message cannot be sent at all
            }
            catch (Exception ex) { Break(ex); } // it may or may not be on its way
        }

        private void Acknowledged(Item item)
        {
            Item? next;
            lock (_gate)
            {
                var lane = item.Lane;
                if (!ReferenceEquals(lane.InFlight, item)) return; // the lane was failed meanwhile
                next = lane.InFlight = lane.Queue.Count > 0 ? lane.Queue.Dequeue() : null;
                if (next is null) _lanes.Remove(lane.Key);
            }
            Interlocked.Decrement(ref _queued);
            item.Tcs.TrySetResult();
            if (next is not null) _ = TransmitAsync(next);
        }

        /// <summary>Fails the lane's in-flight message and every queued message of that key (nothing may overtake the failure).</summary>
        private void Fail(Lane lane, Exception ex)
        {
            _sink.Note(ex);
            List<Item> failed;
            lock (_gate) failed = Remove(lane);
            Finish(failed, ex);
        }

        private List<Item> Remove(Lane lane)
        {
            var failed = new List<Item>();
            if (lane.InFlight is not null) failed.Add(lane.InFlight);
            failed.AddRange(lane.Queue);
            lane.Queue.Clear();
            lane.InFlight = null;
            if (_lanes.TryGetValue(lane.Key, out var current) && ReferenceEquals(current, lane)) _lanes.Remove(lane.Key);
            return failed;
        }

        private void Finish(List<Item> failed, Exception ex)
        {
            foreach (var item in failed)
            {
                Interlocked.Decrement(ref _queued);
                item.Tcs.TrySetException(ex);
            }
        }

        /// <summary>
        /// Something is unanswered, or the connection broke: nothing that was handed to it may still be sent later, so it is closed with all
        /// that is in it <i>before</i> anyone learns of the failure (and sends again).
        /// </summary>
        private void Break(Exception why)
        {
            lock (_gate)
            {
                if (_broken is not null) return;
                _broken = why;
            }
            _closing = Task.Run(async () =>
            {
                await _end.CancelAsync();
                await CloseAsync(Nats);
                var failed = new List<Item>();
                lock (_gate) foreach (var lane in _lanes.Values.ToArray()) failed.AddRange(Remove(lane));
                _awaiting.Clear();
                _sink.Lost(this, why);
                Finish(failed, why);
            });
        }

        private async Task AckLoopAsync()
        {
            Exception why = new IOException("the subscription for acknowledgements ended");
            try
            {
                await foreach (var msg in _acks.Msgs.ReadAllAsync(_end.Token))
                {
                    var dot = msg.Subject.LastIndexOf('.');
                    if (!long.TryParse(msg.Subject.AsSpan(dot + 1), out var id) || !_awaiting.TryGetValue(id, out var item)) continue;
                    var (seq, duplicate, problem) = msg.HasNoResponders
                        ? (0UL, false, $"no JetStream stream captures '{item.Message.Destination}' (is stream '{_options.StreamName}' configured?)")
                        : PubAck.Parse(msg.Data, _options.StreamName);
                    if (problem is not null && !msg.HasNoResponders && !problem.StartsWith(PubAck.Rejected, StringComparison.Ordinal))
                    {
                        _sink.Note(new NatsJSException(problem)); // somebody else answers on the subject; the stream's own acknowledgement may still come
                        continue;
                    }
                    if (problem is null)
                    {
                        if (!_awaiting.TryRemove(id, out _)) continue;
                        if (duplicate) Interlocked.Increment(ref _sink._duplicates);
                        // a heartbeat is no message of its stream (ISink): neither its receipt nor what the audit looks for, nor what a new connection is
                        // checked against (a roll-up removes it, and a heartbeat that a power failure took is no loss)
                        if (item.Message.Kind == SinkMessageKind.Change)
                        {
                            lock (_sink._gate) if (seq > _sink._newest.Seq) _sink._newest = (seq, item.Message.MessageId);
                            if (item.Message.Database is { } db) _sink._acked[db] = (seq, item.Message.MessageId, DateTimeOffset.UtcNow);
                        }
                        Acknowledged(item);
                    }
                    else if (_awaiting.TryRemove(id, out _)) Fail(item.Lane, new NatsJSException(problem));
                }
            }
            catch (OperationCanceledException) when (_end.IsCancellationRequested) { return; }
            catch (Exception ex) { why = ex; }
            Break(why);
        }

        private async Task TimeoutLoopAsync()
        {
            try
            {
                using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(Math.Clamp(_options.AckTimeout.TotalMilliseconds / 4, 10, 250)));
                while (await timer.WaitForNextTickAsync(_end.Token))
                {
                    var now = Environment.TickCount64;
                    if (_awaiting.Values.Any(i => now > i.Deadline)) Break(new TimeoutException($"no JetStream acknowledgement within {_options.AckTimeout}"));
                }
            }
            catch (OperationCanceledException) { }
        }

        public async ValueTask DisposeAsync()
        {
            Break(new ObjectDisposedException(nameof(JetStreamSink)));
            if (_closing is not null) await _closing;
            try { await Task.WhenAll(_ackLoop, _timeoutLoop).WaitAsync(TimeSpan.FromSeconds(5)); } catch (TimeoutException) { }
        }
    }
}

/// <summary>JetStream's answer to a publish.</summary>
internal static class PubAck
{
    public const string Rejected = "JetStream rejected the message";

    /// <summary>The sequence number the message has in <paramref name="stream"/>, or why this is not such an acknowledgement.</summary>
    public static (ulong Seq, bool Duplicate, string? Problem) Parse(ReadOnlyMemory<byte> data, string stream)
    {
        try
        {
            using var doc = JsonDocument.Parse(data);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return (0, false, "the answer is not a JetStream acknowledgement: " + Text(data));
            if (root.TryGetProperty("error", out var error) && error.ValueKind != JsonValueKind.Null) return (0, false, $"{Rejected}: {error}");
            if (!root.TryGetProperty("stream", out var name) || name.ValueKind != JsonValueKind.String || !root.TryGetProperty("seq", out var number) || number.ValueKind != JsonValueKind.Number
                || !number.TryGetUInt64(out var seq) || seq == 0) return (0, false, "the answer is not a JetStream acknowledgement: " + Text(data));
            if (name.GetString() != stream) return (0, false, $"acknowledged by stream '{name}', not by '{stream}'");
            return (seq, root.TryGetProperty("duplicate", out var d) && d.ValueKind == JsonValueKind.True, null);
        }
        catch (JsonException) { return (0, false, "the answer is not a JetStream acknowledgement: " + Text(data)); }
        catch (InvalidOperationException) { return (0, false, "the answer is not a JetStream acknowledgement: " + Text(data)); } // invalid UTF-16 in a string
    }

    private static string Text(ReadOnlyMemory<byte> data) => Encoding.UTF8.GetString(data.Span[..Math.Min(200, data.Length)]);
}
