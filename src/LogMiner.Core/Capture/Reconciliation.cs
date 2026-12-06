using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using LogMiner.Events;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Sinks;

namespace LogMiner.Capture;

/// <summary>
/// The identity of a stream: its database's incarnation (SQL Server: recovery fork and creation time) and, once the source was found to have gone back
/// without a new incarnation (a whole-server restore: <see cref="Reconciliation"/>), a generation: <c>{incarnation}~{n}.{tag}</c>. What tells databases
/// apart is the part before the suffix. Message ids and <c>source.incarnation</c> are hashes of the whole (<see cref="ChangeEvent.IncarnationId"/>), so a
/// new generation is a new stream to the destination and to consumers, with no change of format.
/// </summary>
public static class Incarnations
{
    public const char Separator = '~';

    /// <summary>The part that tells databases apart.</summary>
    public static string Base(string incarnation)
    {
        ArgumentNullException.ThrowIfNull(incarnation);
        var i = incarnation.IndexOf(Separator, StringComparison.Ordinal);
        return i < 0 ? incarnation : incarnation[..i];
    }

    /// <summary>Of the same database (incarnation), whatever their generations.</summary>
    public static bool SameDatabase(string a, string b) => string.Equals(Base(a), Base(b), StringComparison.Ordinal);

    /// <summary>1 without a suffix.</summary>
    public static int Generation(string incarnation)
    {
        ArgumentNullException.ThrowIfNull(incarnation);
        var i = incarnation.IndexOf(Separator, StringComparison.Ordinal);
        if (i < 0) return 1;
        var rest = incarnation.AsSpan(i + 1);
        var dot = rest.IndexOf('.');
        return int.TryParse(dot < 0 ? rest : rest[..dot], NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : 1;
    }

    /// <summary>One generation more, with a tag of its own: a state restored from before it was made counts the same generations again and must never come
    /// to the same identity (its ids would be those of another history). 64 characters with SQL Server's incarnation of 49 (the column holds 80).</summary>
    public static string Next(string incarnation) =>
        string.Create(CultureInfo.InvariantCulture, $"{Base(incarnation)}{Separator}{Generation(incarnation) + 1}.{Convert.ToHexString(RandomNumberGenerator.GetBytes(6))}");
}

/// <summary>What a change says about its place in its source's history (the envelope of <see cref="ChangeEventJson"/>).</summary>
/// <param name="Database">source.db</param>
/// <param name="Incarnation">source.incarnation: the hash of the stream's identity.</param>
/// <param name="CommitLsn">source.commit_lsn</param>
/// <param name="Sequence">source.seq</param>
/// <param name="BeginLsn">source.begin_lsn (zero when absent).</param>
/// <param name="TransactionId">source.xid as written (null when absent).</param>
/// <param name="CommitTime">source.commit_time as written (null when absent).</param>
public sealed record ChangeFacts(string Database, string Incarnation, Lsn CommitLsn, int Sequence, Lsn BeginLsn, string? TransactionId, string? CommitTime)
{
    /// <summary>Null when it is not a change in that envelope (a row or marker of a load, a heartbeat, anything else).</summary>
    public static ChangeFacts? Of(ReadOnlyMemory<byte> payload)
    {
        try
        {
            using var doc = JsonDocument.Parse(payload);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("op", out var op) || op.ValueKind != JsonValueKind.String || op.GetString() is not ("c" or "u" or "d")) return null;
            if (!root.TryGetProperty("source", out var s) || s.ValueKind != JsonValueKind.Object) return null;
            string? Text(string name) => s.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
            if (Text("db") is not { } db || Text("incarnation") is not { } incarnation || !Lsn.TryParse(Text("commit_lsn"), out var commit)) return null;
            if (!s.TryGetProperty("seq", out var seq) || seq.ValueKind != JsonValueKind.Number || !seq.TryGetInt32(out var sequence)) return null;
            return new ChangeFacts(db, incarnation, commit, sequence, Lsn.TryParse(Text("begin_lsn"), out var begin) ? begin : default, Text("xid"), Text("commit_time"));
        }
        catch (JsonException) { return null; }
    }
}

/// <summary>What the source's log says about positions in it, to tell whether it went back (<see cref="Reconciliation"/>).</summary>
public interface ILogHistory
{
    /// <summary>The record the log begins with, and the first position that is not on disk (SQL Server: log_min_lsn and log_end_lsn).</summary>
    Task<(Lsn Oldest, Lsn End)> BoundsAsync(DatabaseRef database, CancellationToken ct);

    /// <summary>The commit at exactly <paramref name="position"/>; null when there is no record there or it is no commit. Only asked for positions that are
    /// on disk and not truncated (from <see cref="BoundsAsync"/>'s oldest to its end).</summary>
    Task<LoggedCommit?> CommitAtAsync(DatabaseRef database, Lsn position, CancellationToken ct);
}

/// <summary>A commit as the log has it: its transaction, where that began, and when it committed (converted as the decoder converts it).</summary>
public sealed record LoggedCommit(Lsn Lsn, ulong TransactionId, Lsn BeginLsn, DateTime? CommitTime);

/// <summary>The source went back without a new incarnation (<see cref="Reconciliation.WentBackAsync"/>).</summary>
/// <param name="Why">What shows it.</param>
/// <param name="PositionGone">The position itself is beyond the end of the log: reading cannot go on from it.</param>
public sealed record WentBack(string Why, bool PositionGone);

/// <summary>
/// The source and the destination compared, before anything is sent. Two things go back without saying so:
/// <list type="bullet">
/// <item><b>The source</b> (a whole-VM restore, Instant Recovery, a snapshot of the disks put back): SQL Server comes back from older disks and nothing in
/// it changes but the contents. What is written afterwards takes exactly the positions, transaction ids and begin positions of what was written after the
/// backup the first time; only the rows and the commit time differ (measured, experiments/41). Published under the same identity, those changes would be
/// dropped as duplicates by the destination or passed over by consumers. Only the destination still has the first history: its newest change of the
/// stream, compared with the log at that position, tells.</item>
/// <item><b>The destination</b>, further back than the safe position (restored from an older backup): its receipt says that it lost what it acknowledged,
/// not how much. Its newest change of the stream tells.</item>
/// </list>
/// </summary>
public static class Reconciliation
{
    /// <summary>
    /// Whether the database went back without a new incarnation: its position is beyond the end of its log, or the destination holds a change of the stream
    /// at or after the position's commit that is not in the log at its position (the log ends before it, or the commit there is another transaction's, or the
    /// same transaction id and begin at another time: after such a restore only the commit time differs). At the position itself, because a position that did
    /// not go back with the server is in the log again once the log has grown past it. Null: it did not, or it cannot be told (the destination cannot tell,
    /// holds nothing as new of the stream, or the log has lost that position, too).
    /// </summary>
    /// <param name="database">The database, with the stream's identity.</param>
    /// <param name="position">Its stored position.</param>
    /// <param name="newest">The destination's newest change of the database (<see cref="ISink.NewestChangesAsync"/>), if it told.</param>
    /// <param name="log">The source's log.</param>
    /// <param name="ct">Cancels.</param>
    public static async Task<WentBack?> WentBackAsync(DatabaseRef database, Checkpoint position, HeldChange? newest, ILogHistory log, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(position);
        ArgumentNullException.ThrowIfNull(log);
        var (oldest, end) = await log.BoundsAsync(database, ct);
        // every position the miner keeps is a record it read, so it is before the end of the log on disk, whatever happens later: unless the log went back
        var read = Lsn.Max(position.RestartLsn, position.LastCommitLsn);
        if (!read.IsZero && read >= end) return new WentBack($"its log ends at {end}, before {read}, which was read earlier", PositionGone: true);
        if (newest is null || ChangeFacts.Of(newest.Payload) is not { } f || f.Incarnation != ChangeEvent.IncarnationId(position.Incarnation) || f.CommitLsn < position.LastCommitLsn) return null;
        var what = $"the destination holds a change committed at {f.CommitLsn} (transaction {f.TransactionId ?? "?"}, {f.CommitTime ?? "no commit time"}), and the position is {position.LastCommitLsn}";
        if (f.CommitLsn >= end) return new WentBack($"{what}, and the log ends at {end}", PositionGone: false);
        if (f.CommitLsn < oldest) return null; // the log no longer reaches back to it: nothing to compare with
        var at = await log.CommitAtAsync(database, f.CommitLsn, ct);
        if (at is null) return new WentBack($"{what}, and the log has no commit at that position", PositionGone: false);
        var xid = LogRecord.FormatTransactionId(at.TransactionId);
        var time = at.CommitTime is { } t ? ChangeEventJson.CommitTimeText(t) : null;
        if ((f.TransactionId is null || f.TransactionId == xid) && (f.BeginLsn.IsZero || f.BeginLsn == at.BeginLsn) && (f.CommitTime is null || f.CommitTime == time)) return null;
        return new WentBack($"{what}, and the commit at that position is transaction {xid} (began {at.BeginLsn}) at {time ?? "no commit time"}", PositionGone: false);
    }

    /// <summary>
    /// For every stored position whose database still has the incarnation it was saved with (the part before the generation): whether it went back
    /// (<see cref="WentBackAsync"/>). Each that did goes on as a new generation of its stream from where its log begins now, not from its position: a position
    /// that did not go back with the server (kept elsewhere) is in the log again once the log has grown past it, and nothing tells it from one of this
    /// history (its transaction has the same id and begin in both), so going on from it could pass over changes of this one. From the beginning, what the log
    /// holds before the position is published again under the new identity, and nothing is passed over. A <see cref="LogContinuity.Broken"/> gap is recorded
    /// first (with a load under <see cref="GapPolicy.Resync"/>: its end marker deletes what only the lost history had). The new positions are saved before this
    /// returns, so nothing is ever published under a generation that is not durable; a crash in between only makes the next start decide again.
    /// </summary>
    /// <param name="positions">Stored positions by database; those that went back are replaced.</param>
    /// <param name="databases">The databases as they are now (their incarnation without a generation).</param>
    /// <param name="sink">The destination.</param>
    /// <param name="destinations">Where a database's changes go (<see cref="EventEncoder.DestinationsOf"/>).</param>
    /// <param name="log">The source's log.</param>
    /// <param name="store">Where the new positions are saved.</param>
    /// <param name="gaps">Where the gaps are recorded (null: nowhere).</param>
    /// <param name="onGap">Whether a gap requests a load.</param>
    /// <param name="ct">Cancels.</param>
    /// <param name="parallel">How many databases are asked about at a time (the log at a position is read from the first record of its VLF, up to it).</param>
    /// <returns>The databases that went back and why (the reason recorded with the gap); those whose log could not be asked (they must not start before it
    /// was: they may have gone back), and why.</returns>
    public static async Task<(IReadOnlyList<(string Database, string Why)> WentBack, IReadOnlyList<(string Database, Exception Error)> Unchecked)> ReconcileAsync(
        Dictionary<string, Checkpoint> positions, IReadOnlyDictionary<string, DatabaseRef> databases, ISink sink, Func<string, string> destinations, ILogHistory log,
        ICheckpointStore store, IGapLog? gaps, GapPolicy onGap, CancellationToken ct, int parallel = 1)
    {
        ArgumentNullException.ThrowIfNull(positions);
        ArgumentNullException.ThrowIfNull(databases);
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(store);
        var candidates = positions.Where(p => databases.TryGetValue(p.Key, out var d) && Incarnations.SameDatabase(p.Value.Incarnation, d.Incarnation)).Select(p => p.Key).ToList();
        if (candidates.Count == 0) return ([], []);
        var newest = await sink.NewestChangesAsync(candidates.ToDictionary(name => name, destinations, StringComparer.Ordinal), ct);
        var checks = new System.Collections.Concurrent.ConcurrentDictionary<string, (WentBack? Back, Lsn Oldest, Exception? Error)>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(candidates, new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, parallel), CancellationToken = ct }, async (name, token) =>
        {
            var cp = positions[name];
            var database = databases[name] with { Incarnation = cp.Incarnation };
            try
            {
                var back = await WentBackAsync(database, cp, newest.GetValueOrDefault(name), log, token);
                checks[name] = (back, back is not null ? (await log.BoundsAsync(database, token)).Oldest : default, null);
            }
            catch (Exception ex) when (!token.IsCancellationRequested) { checks[name] = (null, default, ex); }
        });
        var went = new List<(string, string)>();
        var notChecked = new List<(string, Exception)>();
        var changed = new List<Checkpoint>();
        foreach (var name in candidates)
        {
            var cp = positions[name];
            var (back, oldest, error) = checks[name];
            if (error is not null) notChecked.Add((name, error));
            if (back is null) continue;
            var next = Incarnations.Next(cp.Incarnation);
            // its safe position may be of the lost history, too
            var go = cp.StartingOver(oldest) with { Incarnation = next, Safe = null };
            var why = $"the database was put back to an earlier state without a restore (a whole-server restore, a snapshot of the disks put back): {back.Why}. " +
                      $"What was published after {cp.LastCommitLsn} is not its history any more; it goes on as a new stream from {go.RestartLsn} (was {cp.Incarnation}, now {next})";
            if (gaps is not null) await gaps.RecordAsync(new CaptureGap(name, next, cp.LastCommitLsn, go.RestartLsn, LogContinuity.Broken, why, DateTimeOffset.UtcNow), onGap == GapPolicy.Resync, ct);
            positions[name] = go;
            changed.Add(go);
            went.Add((name, why));
        }
        if (changed.Count > 0) await store.SaveAsync(changed, ct);
        return (went, notChecked);
    }

    /// <summary>
    /// Where a stream goes on when the destination does not have what it acknowledged (its receipt is lost): back to the safe position, which the source
    /// still holds, or further back when the newest change the destination still holds of the stream is not newer than that (it went back further: restored
    /// from an older backup). Then to that change's transaction, read again from its beginning as neither acknowledged nor held: its tail may be what was lost.
    /// What the log no longer reaches back to is then a gap, recorded where reading is refused. What a destination holds is a prefix of what it was sent, so
    /// it holds every change up to its newest: without a safe position, a newest change beyond the position says that the position still stands. Whatever
    /// is written back keeps the receipt of that change (<see cref="HeldChange.Receipt"/>), so that the next start asks again: the destination may go back
    /// further before anything new is acknowledged (restored once more, from an older backup still). Null: from where the log begins now, with a gap (there
    /// is no safe position and the destination cannot tell, or it holds no change of the stream any more).
    /// </summary>
    /// <param name="position">The stored position.</param>
    /// <param name="told">Whether the destination told what it holds (<see cref="ISink.NewestChangesAsync"/>).</param>
    /// <param name="newest">The newest change it holds of the database (null: none).</param>
    public static Checkpoint? AfterLoss(Checkpoint position, bool told, HeldChange? newest)
    {
        ArgumentNullException.ThrowIfNull(position);
        if (!told) return position.Rewound();
        if (newest is null) return null;
        if (ChangeFacts.Of(newest.Payload) is not { } f) return position.Rewound(); // not the envelope this source writes: as if it could not tell
        if (f.Incarnation != ChangeEvent.IncarnationId(position.Incarnation)) return null; // its newest change is another stream's: none of this one is left
        // newer than where it would go back anyway (without a safe position: the position, all of which it then holds): that is where it goes on
        if (f.CommitLsn > (position.Safe?.CommitLsn ?? position.LastCommitLsn)) return (position.Rewound() ?? position) with { Receipt = newest.Receipt };
        if (f.BeginLsn.IsZero || f.CommitLsn.Slot == 0) return position.Rewound(); // its transaction cannot be found: as if it could not tell
        return position with
        {
            RestartLsn = f.BeginLsn, LastCommitLsn = new Lsn(f.CommitLsn.Vlf, f.CommitLsn.Block, (ushort)(f.CommitLsn.Slot - 1)), LastBeginLsn = default,
            Held = false, Settled = false, Receipt = newest.Receipt, Safe = null,
        };
    }
}
