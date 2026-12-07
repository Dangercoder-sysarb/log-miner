namespace LogMiner.Sinks;

/// <summary>
/// Which change of a stream's identity a destination answers with (<see cref="StreamHolding.Newest"/>) when it keeps messages in the order it stored them
/// and may store a change sent again after newer ones. JetStream drops a change sent again inside its duplicate window and stores one sent again after it
/// (measured, nats-server 2.15.3): changes A and B stored, A sent again after the window and B inside it, the stream ends A, B, A. Its newest message is
/// then the older change, and a whole-server restore to a backup taken between A and B, compared with A, went unnoticed: a change written after the restore
/// at B's position was dropped as B's duplicate, or stored under its id (design.md, "Backups and restores").
/// <para>Read back from the destination's newest message of the database, it answers with the highest position among the changes of the identity stored
/// after the stream's position was saved, and with the newest change stored before when there are none. A restore to the state the position was saved in
/// can only have taken from the source what was committed after it, and the destination stored that after the position was saved.</para>
/// <para>Where the read ends. A receipt the destination still stands by (<paramref name="receiptSeq"/>) names the newest message it had acknowledged when the
/// position was saved: everything up to that sequence was stored before, everything after it later. Without one, the first change at or below the position
/// (<paramref name="storedAt"/>): the source goes on beyond its position and sends again only from there, so what it sends after the position was saved is
/// above it. Not so when the source went back below the position since: a destination that lost what it acknowledged, which the stream is sent again from
/// its safe position for, kept the receipt's message and stored changes sent again behind newer ones after the window; or the state the position was saved
/// in was restored once before. The receipt's sequence still tells those apart, so it is the bound whenever there is one.</para>
/// </summary>
/// <param name="storedAt">The stream's stored position (<see cref="StreamQuery.StoredAt"/>), or null.</param>
/// <param name="receiptSeq">The sequence of the message the stored receipt names, when the destination still stands by it (the message is there, or gone with
/// everything before it: expired or purged), or null. Not when it is missing between messages that are there: a destination that lost its tail gives its
/// sequences to other messages, and one of those may have been removed since (JetStream: a heartbeat rolled up by the next).</param>
public sealed class NewestChangeScan(StreamPosition? storedAt, ulong? receiptSeq)
{
    private StreamPosition _highest;
    private bool _before;

    /// <summary>The sequence of the change to answer with (null: none met).</summary>
    public ulong? Newest { get; private set; }

    /// <summary>The next message of the database going back, newest first; what is not the database's (a heartbeat's subject) is not given.</summary>
    /// <param name="seq">Its sequence in the order the destination stored them.</param>
    /// <param name="change">It is a change of the stream's identity (not a row or a marker of a load, not a message of another identity).</param>
    /// <param name="position">The change's position. One without (a source that does not write it where the destination keeps it) cannot be ordered: it is
    /// the answer when none came before, and the read ends, as a destination that stores in order would answer.</param>
    /// <returns>Whether a message further back can change the answer.</returns>
    public bool Add(ulong seq, bool change, StreamPosition? position)
    {
        if (receiptSeq is { } r && seq <= r) _before = true;
        if (change)
        {
            if (position is not { } p)
            {
                Newest ??= seq;
                return false;
            }
            if (Newest is null || p > _highest) (Newest, _highest) = (seq, p);
            if (receiptSeq is null && storedAt is { } at && p <= at) _before = true;
        }
        return !_before || Newest is null;
    }
}
