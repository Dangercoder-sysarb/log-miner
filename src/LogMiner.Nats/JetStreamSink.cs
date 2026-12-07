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
    /// <summary>A stream it creates allows roll-ups, so that it keeps only the newest heartbeat of each database. Off by default: a stream that allows them
    /// lets anybody who may publish to it purge a subject, a table's too, or the whole stream with one message.</summary>
    public bool AllowRollup { get; init; }
    public string ClientName { get; init; } = $"logminer@{Environment.MachineName}";
}

/// <summary>
/// NATS JetStream <see cref="ISink"/>.
/// <para><b>Ordering.</b> One lane per <see cref="SinkMessage.Key"/> with at most one unacknowledged message: the next message of
/// a key is published only after the previous one's PubAck. A lost message therefore can never be overtaken by a later one.
/// When a message is rejected, it and every queued message of that key fail; other keys are unaffected and keep flowing.</para>
/// <para><b>Nothing is sent late.</b> The client keeps what it could not send and sends it when it is connected again, by then possibly after
/// newer messages and after the duplicate window. So a connection on which a change went unanswered (or that broke) is given up for good, with
/// everything in it, and a new one is opened; meanwhile every send fails at once. A heartbeat that goes unanswered fails alone: one sent late still
/// says nothing untrue (what it names was acknowledged before it was made), and it is no custody.</para>
/// <para><b>Acknowledgement.</b> Only a PubAck that names the configured stream and a sequence number counts (a subscriber that happens to answer
/// does not, nor does another stream that captures the subject).</para>
/// <para><b>What it had acknowledged may be gone.</b> A server acknowledges what is in memory and syncs later (sync_interval); after a power loss the end
/// of the stream is missing. Every new connection is checked against the newest message that was acknowledged before anything is sent over it; when
/// that is gone the sink fails for good (<see cref="SinkHealth.Failed"/>), and whoever starts it again goes back first (<see cref="VerifyAsync"/>).
/// Otherwise newer messages would take the sequence numbers of the lost ones, and lie before their repetition.</para>
/// <para><b>Idempotency.</b> Nats-Msg-Id = <see cref="SinkMessage.MessageId"/>, so resends inside the duplicate window are
/// dropped by the server.</para>
/// <para><b>Heartbeats</b> are no messages of their stream: neither a receipt nor the newest message a new connection is checked against. Their lanes
/// are their own, whatever their key, so a heartbeat that fails never fails a change. When the stream allows roll-ups they carry <c>Nats-Rollup: sub</c>,
/// and the stream keeps the newest of each heartbeat subject. Whether it does is read at every connect, at every audit, about once a minute while
/// heartbeats are sent, and at once when one's roll-up is refused: an edit of the stream changes what the next heartbeats do.</para>
/// </summary>
public sealed class JetStreamSink(JetStreamSinkOptions options) : ISink
{
    private sealed class Item(SinkMessage message, Lane lane)
    {
        public readonly SinkMessage Message = message;
        public readonly Lane Lane = lane;
        public readonly TaskCompletionSource Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public long Deadline;
        /// <summary>It was sent with <c>Nats-Rollup</c>.</summary>
        public bool RolledUp;
    }

    /// <summary>The messages of one key, and of one kind: a heartbeat never shares a lane with a change.</summary>
    private sealed class Lane((SinkMessageKind Kind, string Key) id)
    {
        public readonly (SinkMessageKind Kind, string Key) Id = id;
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

    /// <summary>Null when the stream keeps only the newest heartbeat of a subject (it allows roll-ups), as of the last time it was read.</summary>
    public string? HeartbeatRetention { get; private set; }

    /// <summary>Null when the stream keeps messages by its limits, as of the last time it was read; otherwise how it removes them by itself, which is not
    /// supported (docs/nats.md), in a sentence.</summary>
    public string? UnsupportedRetention { get; private set; }

    private volatile bool _rollup; // the stream allows roll-ups, as of the last time it was read
    private long _readAt; // when that was (Environment.TickCount64)
    private int _rereading;

    public async Task StartAsync(CancellationToken ct) => _current = await ConnectAsync(ct);

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
        if (_failed is { } why) throw new IOException(why);
        var c = _current ?? throw new InvalidOperationException("sink not started");
        // whether the stream allows roll-ups is not fixed: an operator may edit it at any time
        if (Environment.TickCount64 - Interlocked.Read(ref _readAt) > 60_000 && messages.Any(m => m.Kind == SinkMessageKind.Heartbeat)) Reread(c);
        return ValueTask.FromResult(c.Send(messages));
    }

    /// <summary>What the stream does with heartbeats, from its configuration: whether they carry a roll-up, and if not, what it keeps.</summary>
    private void Observe(StreamConfig config)
    {
        Interlocked.Exchange(ref _readAt, Environment.TickCount64);
        // nats-server 2.15 refuses roll-ups together with deny_purge (10052), and deny_purge cannot be cancelled by an edit
        var rollup = config.AllowRollupHdrs && !config.DenyPurge;
        var kept = config.MaxAge is { Ticks: > 0 } a ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"for {a.TotalDays:0.##} days (its MaxAge)") : "for as long as its limits let it (it has no MaxAge)";
        HeartbeatRetention = rollup ? null
            : config.DenyPurge ? $"the stream {options.StreamName} denies purges, which roll-ups need, and that cannot be changed: it keeps every heartbeat {kept}"
            : $"the stream {options.StreamName} does not allow roll-ups, so it keeps every heartbeat {kept}; to keep only the newest of each database: nats stream edit {options.StreamName} --allow-rollup " +
              "(AllowRollup for a stream logminer creates), which lets anybody who may publish to it purge it";
        if (_rollup && !rollup) Note(new NatsJSException($"the stream {options.StreamName} does not allow roll-ups any more: heartbeats go without them, and it keeps every one"));
        _rollup = rollup;
        // A stream managed elsewhere, or this one after an edit, may remove messages by itself. Said where it is read, at every connect, audit and check of
        // receipts (found by a review: such a stream was accepted without a word, and a receipt whose message it removed was not checked, also without one).
        var unsupported = RemovesByItself(config) is { } how
            ? $"the stream {options.StreamName} removes messages by itself ({how}), which logminer does not support: a receipt whose message it removed cannot be told from one it lost, " +
              "so that database is NOT COMPARED at its take-over and a loss of the stream's is not noticed for it, and what it removes of what logminer acknowledged is gone without a word; " +
              "it must keep messages by its limits (retention limits, no limit per subject)"
            : null;
        if (unsupported is not null && UnsupportedRetention is null) Note(new NatsJSException(unsupported));
        UnsupportedRetention = unsupported;
    }

    /// <summary>How a stream removes messages from between others by itself; null: it keeps them by its limits, which take the oldest first (or a purge, or a
    /// delete, does: nothing it does by itself).</summary>
    private static string? RemovesByItself(StreamConfig config)
    {
        var how = new List<string>();
        if (config.Retention == StreamConfigRetention.Workqueue) how.Add("work-queue retention: what a consumer acknowledged");
        else if (config.Retention == StreamConfigRetention.Interest) how.Add("interest retention: what its consumers acknowledged");
        if (config.MaxMsgsPerSubject > 0) how.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"a limit of {config.MaxMsgsPerSubject} message(s) per subject"));
        return how.Count == 0 ? null : string.Join("; ", how);
    }

    /// <summary>Reads the stream's configuration again, in the background (never on the loop of acknowledgements), once at a time.</summary>
    private void Reread(Connection c)
    {
        if (Interlocked.CompareExchange(ref _rereading, 1, 0) != 0) return;
        _ = Task.Run(async () =>
        {
            try { Observe((await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: _stop.Token)).Info.Config); }
            catch (Exception ex) { if (!_stop.IsCancellationRequested) Note(ex); } // read again later; disposed: nothing to say
            finally { Volatile.Write(ref _rereading, 0); }
        }, CancellationToken.None);
    }

    /// <summary>Does the stream hold what it acknowledged? Asked before SQL Server may give up its log. What has expired since (the stream's MaxAge)
    /// is not missing; what was purged or deleted before is.</summary>
    public async ValueTask<IReadOnlyDictionary<string, string>> AuditAsync(IReadOnlyCollection<string> databases, CancellationToken ct)
    {
        Dictionary<string, string> All(string problem) => databases.ToDictionary(d => d, _ => problem, StringComparer.Ordinal);
        if (_failed is { } why) return All(why);
        var c = _current;
        if (c is null or { Broken: true }) return All($"not connected to the stream {options.StreamName}");
        // what was acknowledged is taken before the stream is read: one acknowledged in between is in the stream, but not in what was read of it, and would
        // look lost (found in the logs of service runs: "ends at 20, but acknowledged 21", a CRITICAL that held back every release)
        var acknowledged = new List<(string Db, (ulong Seq, string Id, DateTimeOffset At) Last)>();
        foreach (var db in databases) if (_acked.TryGetValue(db, out var last)) acknowledged.Add((db, last));
        var stream = await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: ct);
        Observe(stream.Info.Config); // it is read anyway
        if (_streamCreated is { } created && stream.Info.Created != created) return All($"the stream {options.StreamName} was deleted and created again ({stream.Info.Created:O}); what was published before is gone");
        var problems = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (db, last) in acknowledged)
        {
            if (stream.Info.Config.MaxAge is { Ticks: > 0 } age && DateTimeOffset.UtcNow - last.At > age) continue;
            switch (await StateAsync(stream, last.Seq, last.Id, ct))
            {
                case MessageState.Beyond: problems[db] = $"the stream {options.StreamName} ends at {stream.Info.State.LastSeq}, but acknowledged {last.Seq} ({last.Id}): it lost acknowledged messages"; break;
                case MessageState.Other: problems[db] = $"message {last.Seq} of the stream {options.StreamName} is not {last.Id}, which was acknowledged as such"; break;
                case MessageState.Gone: problems[db] = $"the stream {options.StreamName} does not hold message {last.Seq} ({last.Id}) any more, which it acknowledged (purged, or beyond its limits)"; break;
                case MessageState.Removed: problems[db] = $"the stream {options.StreamName} does not hold message {last.Seq} ({last.Id}) any more, which it acknowledged, and holds messages before and after it (deleted, or purged by subject)"; break;
            }
        }
        return problems;
    }

    /// <summary>Of a message acknowledged at a sequence: still there; gone with everything before it (the stream's limits take the oldest first, or it was
    /// purged); not there with messages before and after it (<see cref="Removed"/>); beyond the stream's end; or that sequence is another message's.</summary>
    private enum MessageState { There, Gone, Removed, Beyond, Other }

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
        catch (NatsJSApiException ex) when (ex.Error.Code == 404)
        {
            // the oldest message may have expired (or the stream been purged) since its state was read: gone with everything before it, not removed from
            // between messages that are there (a race no test can make happen; read from the code)
            await stream.RefreshAsync(ct);
            return seq < stream.Info.State.FirstSeq ? MessageState.Gone : MessageState.Removed;
        }
    }

    /// <summary>Stream, when it was created, sequence and id of the newest message acknowledged of the database.</summary>
    public string? ReceiptOf(string database) => _streamCreated is { } created && _acked.TryGetValue(database, out var last)
        ? string.Join('|', "js", Uri.EscapeDataString(options.StreamName), created.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture), last.Seq.ToString(System.Globalization.CultureInfo.InvariantCulture), last.Id) : null;

    public async ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct)
    {
        var c = _current ?? throw new InvalidOperationException("sink not started");
        var stream = await new NatsJSContext(c.Nats).GetStreamAsync(options.StreamName, cancellationToken: ct);
        // A stream managed elsewhere that removes messages from between others by itself (interest or work-queue retention: what its consumers acknowledged;
        // a limit per subject) cannot tell a receipt whose message it removed from one it lost: not checked, and the source says that it was not compared.
        // Found by a review: every receipt a consumer had taken was a loss there, a gap and a load per database at every start (docs/nats.md: such a stream is
        // not supported). Found by the review of that: answered as one gone for an ordinary reason, it was not compared without a word.
        Observe(stream.Info.Config);
        var removesByItself = RemovesByItself(stream.Info.Config) is not null;
        var states = new ConcurrentDictionary<string, ReceiptState>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(receipts, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (receipt, token) =>
        {
            var p = receipt.Value.Split('|', 5);
            // another kind of sink's receipt (pg|...; this sink only ever wrote js|...): another destination, which has none of what was published there
            if (p[0] != "js") { states[receipt.Key] = ReceiptState.OtherDestination; return; }
            if (p.Length != 5 || !long.TryParse(p[2], out var created) || !ulong.TryParse(p[3], out var seq)) { states[receipt.Key] = ReceiptState.Unknown; return; }
            if (p[1] != Uri.EscapeDataString(options.StreamName) || created != stream.Info.Created.UtcTicks) { states[receipt.Key] = ReceiptState.OtherDestination; return; }
            // Gone with everything before it: expired or purged, an ordinary reason. Not there inside the stream's range (Removed) is lost: a stream that lost
            // its tail gives the sequences again, and a heartbeat that took this one is purged by the next one of its database when the stream allows roll-ups
            // (found by a review: taken for an ordinary reason, the database went on from its position, and what the stream had lost of it was never
            // published again). The limits do not remove a message from the middle; a delete or a purge of its subject removes what was acknowledged, which
            // the audit already refuses to release log over: going back publishes again. A stream that removes messages by itself: above.
            states[receipt.Key] = await StateAsync(stream, seq, p[4], token) switch
            {
                MessageState.There => ReceiptState.Present, MessageState.Gone => ReceiptState.Unknown, MessageState.Removed when removesByItself => ReceiptState.NotChecked,
                _ => ReceiptState.Lost,
            };
            // from now on every new connection is checked against it, too: it may be in memory only
            if (states[receipt.Key] == ReceiptState.Present) lock (_gate) if (seq > _newest.Seq) _newest = (seq, p[4]);
        });
        return states;
    }

    /// <summary>Messages of a database looked at before it cannot tell: rows of loads (or messages of another identity) behind the newest change.</summary>
    internal const int LookBackLimit = 100_000;

    /// <summary>How long one database may take: longer is no answer (<see cref="StreamHolding.Failure"/>), neither "none" nor "cannot tell".</summary>
    internal static TimeSpan LookBackTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>How long a fetch that delivers nothing is waited for, each time (an empty fetch before the window's end is no answer: the messages are there).
    /// More than a second each: the client refuses less.</summary>
    internal static TimeSpan[] FetchWaits { get; set; } = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)];

    /// <summary>For the tests: true makes a fetch deliver nothing, as a server does that is too slow for its wait (which a test cannot make it be).</summary>
    internal static Func<bool>? Slow { get; set; }

    /// <summary>
    /// What the stream holds of each database (<see cref="ISink.NewestChangesAsync"/>), in the order of its sequence numbers: the newest message on the
    /// database's subjects, in one request ($JS.API.STREAM.MSG.GET with <c>last_by_subj</c> and the wildcard filter; measured on nats-server 2.15.3: the highest
    /// sequence of all subjects that match, a heartbeat's subject does not). Its <c>Nats-Msg-Id</c> says its identity (<see cref="StreamQuery.IdPrefix"/>).
    /// <list type="bullet">
    /// <item>A change, or a row or a marker of a load, of this identity: the newest change is the highest that was stored after the position was saved
    /// (a change sent again after the duplicate window is stored again, after newer ones), read back as far as that can be (<see cref="NewestChangeScan"/>):
    /// mostly one request, or a window.</item>
    /// <item>A message of another identity: it came after everything of this one there is (<see cref="StreamHolding.Later"/>), if there is any. The receipt
    /// names a message of this one: when that is still there, it says so in one more request; otherwise further back.</item>
    /// </list>
    /// Further back is read in windows that grow, through an ephemeral consumer of the filter that delivers headers only (a request per message would take
    /// minutes after a load of every database) and is deleted after each window, up to <see cref="LookBackLimit"/> messages of the database. That needs
    /// <c>$JS.API.CONSUMER.CREATE</c>, <c>MSG.NEXT</c> and <c>DELETE</c> on the stream (docs/kubernetes.md). A fetch that delivers nothing before the window's
    /// end is waited for again, longer; one that still does not, or a database that takes longer than <see cref="LookBackTimeout"/> altogether, is no answer
    /// (<see cref="StreamHolding.Failure"/>): before, an empty fetch was taken for the end of the window, and an older change (or none) came back as the newest.
    /// A subject is not an identity: two databases can share a sanitised one, so a message of another database (<c>lm-db</c>) as the newest, or met on the
    /// way back from another identity's, makes the answer ambiguous (left out: cannot tell); met on the way back from this identity's it is passed over.
    /// </summary>
    public async ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(streams);
        var c = _current ?? throw new InvalidOperationException("sink not started");
        var js = new NatsJSContext(c.Nats);
        var stream = await js.GetStreamAsync(options.StreamName, cancellationToken: ct);
        var answers = new ConcurrentDictionary<string, StreamHolding>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(streams, new ParallelOptions { MaxDegreeOfParallelism = 16, CancellationToken = ct }, async (s, token) =>
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
            limit.CancelAfter(LookBackTimeout);
            try
            {
                if (await HoldingAsync(js, stream, s.Key, s.Value, limit.Token) is { } held) answers[s.Key] = held;
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                answers[s.Key] = new StreamHolding(null, Failure: ex is OperationCanceledException
                    ? $"the stream {options.StreamName} did not say within {LookBackTimeout.TotalSeconds:0} s what it holds of the database"
                    : $"{ex.GetType().Name}: {ex.Message} (reading the stream back needs $JS.API.CONSUMER.CREATE.{options.StreamName}.>, $JS.API.CONSUMER.MSG.NEXT.{options.StreamName}.> and " +
                      $"$JS.API.CONSUMER.DELETE.{options.StreamName}.>: docs/kubernetes.md)");
            }
        });
        return answers;
    }

    /// <summary>Null: it cannot tell.</summary>
    private static async Task<StreamHolding?> HoldingAsync(NatsJSContext js, INatsJSStream stream, string database, StreamQuery query, CancellationToken ct)
    {
        var db = EventEncoder.HeaderValue(database);
        if (await MessageAsync(stream, new StreamMsgGetRequest { LastBySubj = query.Destinations }, ct) is not { } top) return new StreamHolding(null);
        var (headers, kind) = Read(top, db);
        if (kind == Kind.Other) return null;
        bool Own(string? id) => id?.StartsWith(query.IdPrefix, StringComparison.Ordinal) == true;
        if (Own(Id(headers))) return await NewestOfThisIdentityAsync(js, stream, db, query, top, headers, kind, ct);
        // of another identity, and the newest: after everything of this one there is. The receipt names a message of this one
        if (query.Receipt is { } receipt && SeqOf(receipt, stream) is { } at && at < top.Seq && await MessageAsync(stream, new StreamMsgGetRequest { Seq = at }, ct) is { } acknowledged)
        {
            var (h, k) = Read(acknowledged, db);
            if (k != Kind.Other && Own(Id(h))) return new StreamHolding(k == Kind.Change ? Held(stream, acknowledged, h, query.IdPrefix) : null, Held(stream, top, headers, query.IdPrefix));
        }
        // further back, to anything of this one: its newest change (past rows of its loads), and the newest message is stored after it
        var end = top.Seq;
        var first = Math.Max(1, stream.Info.State.FirstSeq);
        var looked = 0;
        ulong? found = null;
        var any = false;
        for (ulong span = 256; end > first && !any; span = Math.Min(span * 16, ulong.MaxValue / 32))
        {
            var from = end - first > span ? end - span : first;
            var window = await WindowAsync(js, stream, query.Destinations, from, end, LookBackLimit - looked, ct);
            if (window is null) return null; // more than it looks at
            looked += window.Count;
            foreach (var m in window)
            {
                if (m.Db != db) return null;
                if (!Own(m.Id)) continue;
                any = true;
                if (m.Op is "c" or "u" or "d") found = m.Seq;
            }
            end = from;
        }
        var later = !any ? null : Held(stream, top, headers, query.IdPrefix);
        if (found is not { } change) return new StreamHolding(null, later);
        return await MessageAsync(stream, new StreamMsgGetRequest { Seq = change }, ct) is { } newest ? new StreamHolding(Held(stream, newest, Read(newest, db).Headers, query.IdPrefix), later)
            : throw new NatsJSException($"message {change} of the stream went away while it was read");
    }

    /// <summary>
    /// The newest message on the database's subjects is of this identity (a change, or a row or marker of one of its loads). A change sent again more than
    /// the stream's duplicate window after it was stored is stored again, after newer ones (and one sent again inside it is dropped), so the newest change
    /// is not always the last: read back from the top until nothing further back can have been stored after the position was saved
    /// (<see cref="NewestChangeScan"/>; the receipt the position was saved with is the bound while the stream stands by it), the highest position on the way.
    /// That is one request when the newest message is a change at or below the position, or the receipt's own message. More than
    /// <see cref="LookBackLimit"/> messages: the highest of those it looked at (the newest of them is a change after the position, and every one stored after
    /// it with a higher position is among them: found after more than that many changes sent again, not otherwise), or, with no change among them, it cannot
    /// tell. A message of another database on the way (two databases whose subjects are the same) is passed over: its id and <c>lm-db</c> say whose it is,
    /// and it says nothing about this identity. (Giving up there, as the look further back from another identity does, would make a database whose newest
    /// message is its own change, told in one request before, one that is not compared whenever it is read back.)
    /// </summary>
    private static async Task<StreamHolding?> NewestOfThisIdentityAsync(NatsJSContext js, INatsJSStream stream, string db, StreamQuery query, StoredMessage top,
        List<KeyValuePair<string, string>> headers, Kind kind, CancellationToken ct)
    {
        // the receipt's message is still the one it names (the newest message itself: no request), or gone with everything before it (expired, purged); not
        // when it is missing between messages that are there: the stream may have lost its tail and given that sequence to another message since
        ulong? stood = query.Receipt is { } receipt && SeqOf(receipt, stream) is { } at && receipt.Split('|', 5)[4] is var acknowledged
            && (at == top.Seq ? Id(headers) == acknowledged : await StateAsync(stream, at, acknowledged, ct) is MessageState.There or MessageState.Gone) ? at : null;
        var scan = new NewestChangeScan(query.StoredAt, stood);
        var more = scan.Add(top.Seq, kind == Kind.Change, EventEncoder.PositionOf(Id(headers), query.IdPrefix));
        var end = top.Seq;
        var first = Math.Max(1, stream.Info.State.FirstSeq);
        var looked = 0;
        for (ulong span = 256; more && end > first; span = Math.Min(span * 16, ulong.MaxValue / 32))
        {
            var from = end - first > span ? end - span : first;
            var window = await WindowAsync(js, stream, query.Destinations, from, end, LookBackLimit - looked, ct);
            if (window is null)
            {
                if (scan.Newest is null) return null; // more than it looks at
                break;
            }
            looked += window.Count;
            for (var i = window.Count - 1; i >= 0 && more; i--)
            {
                var m = window[i];
                var own = m.Db == db && m.Id?.StartsWith(query.IdPrefix, StringComparison.Ordinal) == true;
                more = scan.Add(m.Seq, own && m.Op is "c" or "u" or "d", own ? EventEncoder.PositionOf(m.Id, query.IdPrefix) : null);
            }
            end = from;
        }
        if (scan.Newest is not { } newest) return new StreamHolding(null);
        if (newest == top.Seq) return new StreamHolding(Held(stream, top, headers, query.IdPrefix));
        return await MessageAsync(stream, new StreamMsgGetRequest { Seq = newest }, ct) is { } change ? new StreamHolding(Held(stream, change, Read(change, db).Headers, query.IdPrefix))
            : throw new NatsJSException($"message {newest} of the stream went away while it was read");
    }

    private sealed record Seen(ulong Seq, string? Db, string? Op, string? Id);

    /// <summary>The messages of the filter from <paramref name="from"/> up to (not including) <paramref name="end"/>, headers only, in order; null: more than
    /// <paramref name="budget"/>.</summary>
    private static async Task<List<Seen>?> WindowAsync(NatsJSContext js, INatsJSStream stream, string filter, ulong from, ulong end, int budget, CancellationToken ct)
    {
        var name = stream.Info.Config.Name!;
        var consumer = await js.CreateOrUpdateConsumerAsync(name, new ConsumerConfig
        {
            // named, so that the request's subject has the name ($JS.API.CONSUMER.CREATE.<stream>.<name>, what a permission names, docs/kubernetes.md), and
            // a list of one filter: with FilterSubject the client puts it in that subject too, and nats-server 2.15 refuses a wildcard there
            Name = $"logminer-{Guid.NewGuid():N}", FilterSubjects = [filter], DeliverPolicy = ConsumerConfigDeliverPolicy.ByStartSequence, OptStartSeq = from, HeadersOnly = true, AckPolicy = ConsumerConfigAckPolicy.None,
            InactiveThreshold = TimeSpan.FromSeconds(30), MemStorage = true, NumReplicas = 1,
        }, ct);
        try
        {
            var seen = new List<Seen>();
            for (var empty = 0; ;)
            {
                var got = 0;
                if (Slow?.Invoke() != true)
                await foreach (var m in consumer.FetchAsync<byte[]>(new NatsJSFetchOpts { MaxMsgs = 1000, Expires = FetchWaits[Math.Min(empty, FetchWaits.Length - 1)] }, cancellationToken: ct))
                {
                    got++;
                    var seq = m.Metadata?.Sequence.Stream ?? throw new NatsJSException("a message of the stream came without its sequence number");
                    if (seq >= end) return seen;
                    if (seen.Count >= budget) return null;
                    string? Get(string header) => m.Headers is { } h && h.TryGetValue(header, out var v) ? v.ToString() : null;
                    seen.Add(new Seen(seq, Get("lm-db"), Get("lm-op"), Get("Nats-Msg-Id")));
                }
                // the message at the window's end (or one after it) matches the filter: a fetch that brings nothing has not got there yet
                if (got > 0) empty = 0;
                else if (++empty == FetchWaits.Length) throw new TimeoutException($"the stream delivered nothing of {filter} after sequence {(seen.Count > 0 ? seen[^1].Seq : from - 1)}, before {end}, within {FetchWaits.Sum(w => w.TotalSeconds):0} s");
            }
        }
        finally
        {
            try { await js.DeleteConsumerAsync(name, consumer.Info.Name, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(5), CancellationToken.None); }
            catch (Exception) { /* it goes away by itself when it is inactive */ }
        }
    }

    private static string? Id(List<KeyValuePair<string, string>> headers) => headers.FirstOrDefault(h => h.Key == "Nats-Msg-Id").Value;

    /// <summary>The stream sequence a receipt of this sink names (<see cref="ReceiptOf"/>).</summary>
    private static ulong? SeqOf(string receipt, INatsJSStream stream) =>
        receipt.Split('|', 5) is ["js", var name, var created, var seq, _] && name == Uri.EscapeDataString(stream.Info.Config.Name!)
        && created == stream.Info.Created.UtcTicks.ToString(System.Globalization.CultureInfo.InvariantCulture) && ulong.TryParse(seq, out var s) ? s : null;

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

    /// <summary>With the receipt <see cref="ReceiptOf"/> would give for it, and its position when it is a change of the identity whose ids begin with
    /// <paramref name="idPrefix"/> (from its id: the stream keeps no other).</summary>
    private static HeldChange Held(INatsJSStream stream, StoredMessage m, List<KeyValuePair<string, string>> headers, string idPrefix)
    {
        var id = headers.FirstOrDefault(h => h.Key == "Nats-Msg-Id").Value ?? "";
        var change = headers.FirstOrDefault(h => h.Key == "lm-op").Value is "c" or "u" or "d";
        return new(id, headers, m.Data.ToArray(), change ? EventEncoder.PositionOf(id, idPrefix) : null, string.Join('|', "js", Uri.EscapeDataString(stream.Info.Config.Name!),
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
                    AllowRollupHdrs = options.AllowRollup, // heartbeats: only the newest of each database is kept, if asked (see the option)
                    Description = "logminer change events (SQL Server transaction log)",
                }, ct);
            }
            _streamCreated ??= stream.Info.Created;
            Observe(stream.Info.Config);
            var limit = Math.Min(nats.ServerInfo?.MaxPayload is > 0 and var server ? server : long.MaxValue, stream.Info.Config.MaxMsgSize is > 0 and var size ? size : long.MaxValue);
            Interlocked.Exchange(ref _maxPayload, limit == long.MaxValue ? limit : Math.Max(1024, limit - 8192));
            if (stream.Info.Config.DuplicateWindow < options.DuplicateWindow)
                Note(new NatsJSException($"the stream {options.StreamName} de-duplicates over {stream.Info.Config.DuplicateWindow} only (configured: {options.DuplicateWindow}); it is not changed"));
            var inbox = $"_INBOX.logminer.{Guid.NewGuid():N}";
            var acks = await nats.SubscribeCoreAsync<byte[]>($"{inbox}.*", cancellationToken: CancellationToken.None);
            Interlocked.Increment(ref _connections);
            return new Connection(this, options, nats, inbox, acks);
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
        private readonly Dictionary<(SinkMessageKind Kind, string Key), Lane> _lanes = [];
        private readonly ConcurrentDictionary<long, Item> _awaiting = new();
        private readonly CancellationTokenSource _end = new();
        private readonly Task _ackLoop, _timeoutLoop;
        private Exception? _broken;
        private long _seq, _queued;
        private Task? _closing;

        public Connection(JetStreamSink sink, JetStreamSinkOptions options, NatsConnection nats, string inbox, INatsSub<byte[]> acks)
        {
            (_sink, _options, Nats, _inbox, _acks) = (sink, options, nats, inbox, acks);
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
                    if (!_lanes.TryGetValue((m.Kind, m.Key), out var lane)) _lanes[(m.Kind, m.Key)] = lane = new Lane((m.Kind, m.Key));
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
                if (m.Kind == SinkMessageKind.Heartbeat && _sink._rollup) (headers["Nats-Rollup"], item.RolledUp) = ("sub", true); // the stream keeps the newest of its subject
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
                if (next is null) _lanes.Remove(lane.Id);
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
            if (_lanes.TryGetValue(lane.Id, out var current) && ReferenceEquals(current, lane)) _lanes.Remove(lane.Id);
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
                    else if (_awaiting.TryRemove(id, out _))
                    {
                        // the stream was edited not to allow roll-ups any more: read it again, and the next heartbeats go without one
                        if (item.RolledUp && problem.Contains("rollup", StringComparison.OrdinalIgnoreCase)) _sink.Reread(this);
                        Fail(item.Lane, new NatsJSException(problem));
                    }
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
                    foreach (var (id, item) in _awaiting)
                    {
                        if (now <= item.Deadline) continue;
                        // a heartbeat that nobody answers (a subject the account may not publish to, or one the stream does not capture while somebody
                        // listens on it) fails alone: sent late, it would still say nothing untrue, and no change waits for it
                        if (item.Message.Kind == SinkMessageKind.Heartbeat)
                        {
                            if (_awaiting.TryRemove(id, out _)) Fail(item.Lane, new TimeoutException($"no JetStream acknowledgement of the heartbeat within {_options.AckTimeout}"));
                            continue;
                        }
                        Break(new TimeoutException($"no JetStream acknowledgement within {_options.AckTimeout}"));
                        break;
                    }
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
