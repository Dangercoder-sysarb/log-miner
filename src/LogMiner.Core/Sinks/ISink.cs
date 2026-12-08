namespace LogMiner.Sinks;

/// <summary>What a message is: data, or a sign of life that carries none.</summary>
public enum SinkMessageKind : byte
{
    /// <summary>A change of the source, or a row or a marker of a historical load.</summary>
    Change,
    /// <summary>A heartbeat of its stream: no data, nothing a consumer applies. See <see cref="ISink"/>.</summary>
    Heartbeat,
}

/// <summary>A serialized message ready for a transport.</summary>
public sealed class SinkMessage
{
    /// <summary>Name of the source stream the message is of (SQL Server: the database). Receipts and audits go by it.</summary>
    public string? Database { get; init; }
    /// <summary>One ordered source stream: positions are only comparable within it. (SQL Server: a database <i>incarnation</i>, name + recovery fork;
    /// a restored or re-created database starts a new one, so de-duplication never drops its events.) Null for messages outside an order (rows of a
    /// historical load).</summary>
    public string? Stream { get; init; }
    /// <summary>Position in the stream's order, compared byte by byte; positions of one stream only increase, except on replay.</summary>
    public StreamPosition? Position { get; init; }
    /// <summary>A change (the default) or a heartbeat.</summary>
    public SinkMessageKind Kind { get; init; }
    /// <summary>Subject / topic / path, rendered from the routing template (tokens already sanitised).</summary>
    public required string Destination { get; init; }
    /// <summary>Ordering / partition key. Messages with the same key must be delivered in the order they were sent.</summary>
    public required string Key { get; init; }
    /// <summary>Deterministic idempotency key (identical when the same change is replayed). Pass it to the destination's de-duplication when it has one.</summary>
    public required string MessageId { get; init; }
    public required ReadOnlyMemory<byte> Payload { get; init; }
    public IReadOnlyList<KeyValuePair<string, string>> Headers { get; init; } = [];
    public string? ContentType { get; init; }

    public long Size => Payload.Length + Destination.Length + Key.Length + MessageId.Length + 64;
}

public sealed record SinkHealth(
    string Sink,
    bool Healthy,
    long PendingMessages = 0,
    long PendingBytes = 0,
    TimeSpan? OldestPendingAge = null,
    string? LastError = null,
    DateTimeOffset? LastErrorAt = null,
    /// <summary>It will not recover by itself: close it and start a new one.</summary>
    bool Failed = false);

/// <summary>
/// A destination for change events. Implement this to add a transport (NATS JetStream, Kafka, Event Hubs, HTTP, files...); how to plug it in:
/// docs/extending.md.
/// <para><b>Ordering (no overtaking per key).</b> Callers keep at most one unacknowledged <see cref="SendAsync"/> per key
/// (a failure detected inside the sink cannot stop a later call the caller already made, so only the caller can rule out
/// overtaking - Kafka needs broker sequence numbers for the same reason). Within one call, the sink stores the messages of a
/// key in order, and once one fails it must not store any later message of that key from the same call. Different keys may
/// be processed in parallel.</para>
/// <para><b>Acknowledgement.</b> The task returned by <see cref="SendAsync"/> completes only when every message is
/// durably accepted by the destination (e.g. JetStream PubAck, Kafka acks=all, HTTP 2xx) and faults if any is
/// rejected or times out. The source checkpoints - and lets go of its log (SQL Server: sp_repldone lets it be truncated) - only behind
/// completed acknowledgements, so a faulted task never loses data: the stream is replayed from its checkpoint.</para>
/// <para><b>Duplicates.</b> Delivery is at-least-once. Replays reuse <see cref="SinkMessage.MessageId"/>; sinks
/// should forward it to destination-side de-duplication (JetStream Nats-Msg-Id, HTTP Idempotency-Key, ...).</para>
/// <para><b>Retries.</b> A sink must not retry in a way that reorders messages. The simplest correct choice is not to
/// retry at all and fault the acknowledgement; the pipeline (or <see cref="SpoolSink"/>) resends in order.</para>
/// <para><b>Heartbeats.</b> A message of <see cref="SinkMessageKind.Heartbeat"/> says that its stream is alive (at its position) and carries no data.
/// It comes alone in its call, on a key of its own that no change has (SQL Server: <c>&lt;db&gt;/_heartbeat</c>); the caller does not wait for its
/// acknowledgement before it sends changes again, and keeps at most one heartbeat of a stream unacknowledged. A sink lets it fail alone: one that is
/// refused or gets no answer never fails or holds up a change (JetStreamSink: an unanswered heartbeat fails at its deadline, and the connection stays).
/// It is never counted as a message of its stream: not as the newest acknowledged one (<see cref="ReceiptOf"/>, <see cref="AuditAsync"/>, a check that
/// the destination went back), not as a published event, and its acknowledgement never moves a source's position. A sink may store it apart from the
/// data (another subject or table) and keep only the newest of a destination (a JetStream roll-up), so a heartbeat's
/// <see cref="SinkMessage.Destination"/> is never one that data goes to.</para>
/// <para>Streams are named by <see cref="SinkMessage.Database"/> in the members below (the name predates other sources: SQL Server's streams are its
/// databases).</para>
/// </summary>
public interface ISink : IAsyncDisposable
{
    string Name { get; }

    /// <summary>Connects and prepares the destination (e.g. creates the stream or topic when configured to). The source calls it, once it may
    /// publish (after its lease).</summary>
    Task StartAsync(CancellationToken ct);

    /// <summary>
    /// Hands <paramref name="messages"/> to the transport in order. The ValueTask completes once they are queued so that a
    /// later call cannot overtake them (it may wait for back-pressure); the inner Task completes when all are durably
    /// accepted by the destination.
    /// </summary>
    ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct);

    SinkHealth Health { get; }

    /// <summary>The largest payload the destination takes. Larger events come with their largest values marked as unavailable.</summary>
    long MaxPayloadBytes => long.MaxValue;

    /// <summary>
    /// Does the destination hold what it acknowledged of these streams? Asked before the source may let go of the log behind it (SQL Server:
    /// sp_repldone), which is the point of no return. What is wrong, per stream (empty: nothing, or it cannot tell). Heartbeats do not count.
    /// </summary>
    ValueTask<IReadOnlyDictionary<string, string>> AuditAsync(IReadOnlyCollection<string> databases, CancellationToken ct) => ValueTask.FromResult<IReadOnlyDictionary<string, string>>(new Dictionary<string, string>());

    /// <summary>A receipt for the newest message (never a heartbeat) acknowledged of a stream, to be kept with its position (null: the destination
    /// gives none).</summary>
    string? ReceiptOf(string database) => null;

    /// <summary>Asked before anything is sent: does the destination still have these messages? (Streams that are not in the answer: it cannot tell.)</summary>
    ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct) => ValueTask.FromResult<IReadOnlyDictionary<string, ReceiptState>>(new Dictionary<string, ReceiptState>());

    /// <summary>
    /// What the destination holds of each of these streams (<see cref="StreamHolding"/>): the newest change of the stream's identity (never a heartbeat, never a
    /// row or marker of a historical load), and whether it holds a message of the same database but another identity stored after everything of this one.
    /// Asked before anything is sent, for the positions an earlier run saved, and when a receipt is lost. The source compares it with its own history: a
    /// source that went back without anything in it saying so (a whole-server restore gives the same positions and ids to other changes) is told apart
    /// that way, and so is a destination that went back further than the safe position. A stream that is not in the answer: the destination cannot tell
    /// (the default, so that a sink without it keeps working; also when the answer would be ambiguous, e.g. two databases whose changes go to the same
    /// place). <b>Newest</b> is the newest change of the identity it holds (the highest position), at least among those it stored after the position the
    /// query is about was saved (<see cref="StreamQuery.StoredAt"/>, <see cref="StreamQuery.Receipt"/>): a destination that stores messages in the order they
    /// were sent and drops one it already holds has it last, but one that stores a change sent again after newer ones does not (JetStream after its
    /// duplicate window: <see cref="NewestChangeScan"/> finds it there). What a destination holds after it went back must be a prefix of what it had
    /// stored (it loses a tail, never a message in the middle). A destination that gives receipts gives the change's
    /// (<see cref="HeldChange.Receipt"/>): the position written back after a loss keeps it, so a destination that goes back further before anything new was
    /// acknowledged is noticed, too. A sink that wraps another forwards it (as <see cref="SpoolSink"/> does): with the default the wrapped destination
    /// would say nothing, and the build does not notice.
    /// </summary>
    /// <param name="streams">The streams (<see cref="SinkMessage.Database"/>), each with what is asked about it (<see cref="StreamQuery"/>).</param>
    /// <param name="ct">Cancels.</param>
    ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct) => ValueTask.FromResult<IReadOnlyDictionary<string, StreamHolding>>(new Dictionary<string, StreamHolding>());

    /// <summary>After <see cref="StartAsync"/>, for the log: null when the destination keeps only the newest heartbeat of a stream (or cannot tell);
    /// otherwise that it keeps every one, and how to change that, in a sentence.</summary>
    string? HeartbeatRetention => null;

    /// <summary>After <see cref="StartAsync"/>, as of the last time the destination's configuration was read: null when it keeps what it acknowledged until its
    /// limits take the oldest (or cannot tell); otherwise, in a sentence, that it removes messages by itself, which is not supported: what it removes cannot
    /// be told from what it lost (<see cref="ReceiptState.NotChecked"/>). A sink that wraps another forwards it.</summary>
    string? UnsupportedRetention => null;
}

/// <summary>What is asked of a destination about one stream (<see cref="ISink.NewestChangesAsync"/>).</summary>
/// <param name="Destinations">Where its changes go: <see cref="SinkMessage.Destination"/> with the parts that differ between its messages as <c>*</c> (for
/// JetStream a subject filter).</param>
/// <param name="Stream">The stream's identity as its changes carry it (<see cref="SinkMessage.Stream"/>).</param>
/// <param name="IdPrefix">What the ids of the stream's messages begin with (<see cref="SinkMessage.MessageId"/>: its database and its identity). A message of
/// the same database whose id begins otherwise is of another identity of it: an earlier one, or a later one the source made after a state it had saved
/// went back.</param>
/// <param name="Receipt">The receipt stored with the stream's position (<see cref="ISink.ReceiptOf"/>), if any: the newest message of the database the
/// destination had acknowledged when the position was saved (of this identity, or of the one before it), which it may use to tell what it stored after it.</param>
/// <param name="StoredAt">The stream's stored position as a bound (SQL Server: its last acknowledged commit, with the highest sequence): the source goes on
/// beyond it, so what the destination stores of the identity after the position was saved is above it, unless the source went back below it since (only
/// after the destination lost what it acknowledged, or a state from before the position came back; <see cref="NewestChangeScan"/>). Null: none.</param>
/// <param name="Lost">Asked because the destination does not have what it acknowledged of the stream (<see cref="ReceiptState.Lost"/>), to tell how far back it
/// went: what the destination itself holds is wanted, a prefix of what it stored. A destination answers as always. A sink in front of one that holds what the
/// destination is to store yet (<see cref="SpoolSink"/>) answers with the destination's own holding, and with nothing (it cannot tell) when it may have
/// stored some of that behind the destination's new end: then the destination's newest change is no prefix's.</param>
public sealed record StreamQuery(string Destinations, string Stream, string IdPrefix, string? Receipt = null, StreamPosition? StoredAt = null, bool Lost = false);

/// <summary>What a destination holds of one stream (<see cref="ISink.NewestChangesAsync"/>).</summary>
/// <param name="Newest">The newest change of the stream's identity it holds (null: none; or not looked for, when <paramref name="Later"/> says enough).</param>
/// <param name="Later">A message of the same database but another identity that it stored after every message of this identity it holds (null: none, or it
/// holds nothing of this identity): the stream's position is from before the source made that identity, so the state it was saved in went back.</param>
/// <param name="Failure">Why it could not be asked now (the destination slow, a permission missing): the stream is not started until it can be, since it may
/// have gone back. <paramref name="Newest"/> and <paramref name="Later"/> say nothing then.</param>
public sealed record StreamHolding(HeldChange? Newest, HeldChange? Later = null, string? Failure = null);

/// <summary>A change as a destination holds it (<see cref="ISink.NewestChangesAsync"/>): what it was sent, as far as it keeps it.</summary>
/// <param name="MessageId">Its <see cref="SinkMessage.MessageId"/>.</param>
/// <param name="Headers">Its <see cref="SinkMessage.Headers"/>.</param>
/// <param name="Payload">Its <see cref="SinkMessage.Payload"/>.</param>
/// <param name="Position">Its <see cref="SinkMessage.Position"/>, when the destination keeps it.</param>
/// <param name="Receipt">What <see cref="ISink.ReceiptOf"/> would give for it, had it been the newest message acknowledged of its stream, when the destination
/// gives receipts: a position that goes back to it keeps it, so that the next start asks again whether the destination still has it.</param>
public sealed record HeldChange(string MessageId, IReadOnlyList<KeyValuePair<string, string>> Headers, ReadOnlyMemory<byte> Payload, StreamPosition? Position = null,
                                string? Receipt = null);

public enum ReceiptState
{
    /// <summary>It has the message, and with it everything it acknowledged before.</summary>
    Present,
    /// <summary>It is not there any more for an ordinary reason (expired, purged with what came before it, a row a consumer deleted), or it cannot be told.
    /// Not a message the destination may have given the place of to another one since it lost what it acknowledged (JetStream: a sequence inside the
    /// stream's range with nothing there): that is <see cref="Lost"/>, or <see cref="NotChecked"/> on a destination that removes messages by itself.</summary>
    Unknown,
    /// <summary>The destination is the same and does not have what it acknowledged: it went back.</summary>
    Lost,
    /// <summary>It is another destination (created again, configured differently, or another kind of sink, whose receipt this is): nothing that was
    /// published is there.</summary>
    OtherDestination,
    /// <summary>It is not there any more, and the destination removes messages by itself, so whether it lost it cannot be told (JetStream: a sequence inside
    /// the stream's range with nothing there, on a stream with interest or work-queue retention or a limit per subject, which is not supported:
    /// <see cref="ISink.UnsupportedRetention"/>). The stream goes on from its position, and the source says that it was not compared (a loss of the
    /// destination's would not be noticed).</summary>
    NotChecked,
}
