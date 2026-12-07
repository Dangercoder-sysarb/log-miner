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

    /// <summary>What the log has between <paramref name="after"/> and <paramref name="through"/>: the first commit of a captured transaction (one with
    /// replicated records) after the one and before the other, and whether a record is at exactly <paramref name="through"/>. Only asked for a
    /// <paramref name="through"/> that is on disk and not truncated; what lies before the oldest record is not looked at.</summary>
    Task<LogRange> RangeAsync(DatabaseRef database, Lsn after, Lsn through, CancellationToken ct);
}

/// <summary>What the log has in a range (<see cref="ILogHistory.RangeAsync"/>).</summary>
/// <param name="CapturedCommit">The first commit of a captured transaction in it (null: none).</param>
/// <param name="RecordAtEnd">A record is at exactly the end of the range (not looked for when a captured commit came first).</param>
public sealed record LogRange(Lsn? CapturedCommit, bool RecordAtEnd);

/// <summary>A commit as the log has it: its transaction, where that began, and when it committed (converted as the decoder converts it).</summary>
public sealed record LoggedCommit(Lsn Lsn, ulong TransactionId, Lsn BeginLsn, DateTime? CommitTime);

/// <summary>The source went back without a new incarnation (<see cref="Reconciliation.WentBackAsync"/>).</summary>
/// <param name="Why">What shows it.</param>
/// <param name="PositionGone">The position itself is beyond the end of the log: reading cannot go on from it.</param>
public sealed record WentBack(string Why, bool PositionGone);

/// <summary>The databases <see cref="Reconciliation.ReconcileAsync"/> looked at, by what came of it.</summary>
/// <param name="WentBack">Those that went back, and why (the reason recorded with the gap). Each goes on as a new generation of its stream.</param>
/// <param name="Unchecked">Those that could not be asked about (the log, or the destination), and why: they must not start before they were, since they may
/// have gone back.</param>
/// <param name="NotCompared">Those for which the destination said nothing that could be compared (it cannot tell, or it holds nothing of the stream any more
/// although it acknowledged something of it), and why: only the log itself was asked whether they went back.</param>
public sealed record Reconciled(IReadOnlyList<(string Database, string Why)> WentBack, IReadOnlyList<(string Database, Exception Error)> Unchecked,
                                IReadOnlyList<(string Database, string Why)> NotCompared);

/// <summary>Where a stream goes on after its destination lost what it acknowledged (<see cref="Reconciliation.AfterLoss"/>).</summary>
/// <param name="Position">The position to go on from (null: from where the log begins now, with a gap: there is nothing to go back to).</param>
/// <param name="Gap">Why what the destination lost may not all be published again (null: it is): recorded as a gap of unknown extent, with a load.</param>
public sealed record AfterLossDecision(Checkpoint? Position, string? Gap = null);

/// <summary>
/// The source and the destination compared, before anything is sent. Two things go back without saying so:
/// <list type="bullet">
/// <item><b>The source</b> (a whole-VM restore, Instant Recovery, a snapshot of the disks put back): SQL Server comes back from older disks and nothing in
/// it changes but the contents. What is written afterwards takes exactly the positions, transaction ids and begin positions of what was written after the
/// backup the first time; only the rows and the commit time differ (measured, experiments/41). Published under the same identity, those changes would be
/// dropped as duplicates by the destination or passed over by consumers. The destination still has the first history: its newest change of the
/// stream, compared with the log at that position, tells, and so does a message of a later identity of the database stored after it. The position
/// itself tells when it did not go back with the server (kept elsewhere): it is not of this log.</item>
/// <item><b>The destination</b>, further back than the safe position (restored from an older backup): its receipt says that it lost what it acknowledged,
/// not how much. Its newest change of the stream tells.</item>
/// </list>
/// </summary>
public static class Reconciliation
{
    /// <summary>
    /// Whether the database went back without a new incarnation. Its position is beyond the end of its log; or the destination stored a message of another
    /// identity of the database after everything of this one (the position was saved before the source made that identity: the state went back to before
    /// a generation was made, or to before the database was restored or re-created); or the position is not of this log (a held position's own commit is
    /// not there, or began elsewhere; between the last acknowledged commit and where reading goes on there is a captured commit, or no record where it
    /// goes on: none of that can be when the log is the one the position was read in); or the destination's newest change of the stream is not in the
    /// log at its position (the log ends before it, or the commit there is another transaction's, or the same transaction id and begin at another time:
    /// after such a restore only the commit time differs). The destination's newest change is compared wherever the log still has it, also below the
    /// position: a position that did not go back with the server can be in the log again once the log has grown past it, also when the last transaction
    /// it acknowledged published nothing. Null: it did not, or it cannot be told (the destination cannot tell, or holds nothing of the stream that the
    /// log still has, and the position is of this log as far as it shows).
    /// </summary>
    /// <param name="database">The database, with the stream's identity.</param>
    /// <param name="position">Its stored position.</param>
    /// <param name="held">What the destination holds of the stream (<see cref="ISink.NewestChangesAsync"/>), if it told.</param>
    /// <param name="log">The source's log.</param>
    /// <param name="ct">Cancels.</param>
    public static async Task<WentBack?> WentBackAsync(DatabaseRef database, Checkpoint position, StreamHolding? held, ILogHistory log, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(position);
        ArgumentNullException.ThrowIfNull(log);
        var (oldest, end) = await log.BoundsAsync(database, ct);
        // every position the miner keeps is a record it read, so it is before the end of the log on disk, whatever happens later: unless the log went back
        var read = Lsn.Max(position.RestartLsn, position.LastCommitLsn);
        if (!read.IsZero && read >= end) return new WentBack($"its log ends at {end}, before {read}, which was read earlier", PositionGone: true);
        // a later identity is only made from a durable position, and only published under once it is durable: the position is older than that one
        if (held?.Later is { } later)
            return new WentBack($"the destination holds {later.MessageId}, of another identity of the database, stored after everything it holds of this one ({position.Incarnation}): " +
                                "the position was saved before that identity was made", PositionGone: false);
        var commits = new Dictionary<Lsn, LoggedCommit?>();
        async Task<LoggedCommit?> CommitAtAsync(Lsn at)
        {
            if (!commits.TryGetValue(at, out var commit)) commits[at] = commit = await log.CommitAtAsync(database, at, ct);
            return commit;
        }
        // the position itself, where reading goes on: is it of this log?
        if (position.Held && !position.LastCommitLsn.IsZero && position.LastCommitLsn >= oldest)
        {
            // the bookmark's transaction: SQL Server keeps it, so the log has its commit
            var own = await CommitAtAsync(position.LastCommitLsn);
            if (own is null) return new WentBack($"the log has no commit at {position.LastCommitLsn}, the position's own transaction (held back), which was read in it earlier", PositionGone: false);
            if (!position.LastBeginLsn.IsZero && !own.BeginLsn.IsZero && own.BeginLsn != position.LastBeginLsn)
                return new WentBack($"the commit at {position.LastCommitLsn}, the position's own transaction, began at {own.BeginLsn}, where it was read it began at {position.LastBeginLsn}", PositionGone: false);
        }
        else if (!position.Held && position.RestartLsn > position.LastCommitLsn && position.RestartLsn >= oldest)
        {
            // reading goes on at the restart position (and reads what is there), beyond the last acknowledged commit: every captured commit that was read is
            // acknowledged, in order, so where it was read there was none in between
            var range = await log.RangeAsync(database, position.LastCommitLsn, position.RestartLsn, ct);
            if (range.CapturedCommit is { } captured)
                return new WentBack($"the log has a captured transaction that committed at {captured}, after the position's last acknowledged commit {position.LastCommitLsn} and before " +
                                    $"{position.RestartLsn}, where reading goes on: where the position was read there was none", PositionGone: false);
            if (!range.RecordAtEnd) return new WentBack($"the log has no record at {position.RestartLsn}, where reading goes on, which was read in it earlier", PositionGone: false);
        }
        if (held?.Newest is not { } newest || ChangeFacts.Of(newest.Payload) is not { } f || f.Incarnation != ChangeEvent.IncarnationId(position.Incarnation)) return null;
        var what = $"the destination holds a change committed at {f.CommitLsn} (transaction {f.TransactionId ?? "?"}, {f.CommitTime ?? "no commit time"}), and the position is {position.LastCommitLsn}";
        if (f.CommitLsn >= end) return new WentBack($"{what}, and the log ends at {end}", PositionGone: false);
        if (f.CommitLsn < oldest) return null; // the log no longer reaches back to it: nothing to compare with
        var at = await CommitAtAsync(f.CommitLsn);
        if (at is null) return new WentBack($"{what}, and the log has no commit at that position", PositionGone: false);
        var xid = LogRecord.FormatTransactionId(at.TransactionId);
        var time = at.CommitTime is { } t ? ChangeEventJson.CommitTimeText(t) : null;
        if ((f.TransactionId is null || f.TransactionId == xid) && (f.BeginLsn.IsZero || f.BeginLsn == at.BeginLsn) && SameCommitTime(f.CommitTime, time)) return null;
        return new WentBack($"{what}, and the commit at that position is transaction {xid} (began {at.BeginLsn}) at {time ?? "no commit time"}", PositionGone: false);
    }

    /// <summary>
    /// The same commit time as published: equal, or a whole number of quarter hours apart (up to 26 hours) to the millisecond. The log keeps the server's
    /// local time, and a commit time is converted with the server's time zone as it is when it is read: a zone that changed since (corrected, or a container
    /// started again with another TZ) puts the same commit whole quarter hours apart. Another commit at that position (after a restore) lands on such a
    /// difference to the millisecond about once in 900,000 comparisons.
    /// </summary>
    internal static bool SameCommitTime(string? published, string? logged)
    {
        if (published is null || published == logged) return true;
        if (logged is null) return false;
        if (!DateTime.TryParse(published, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var a) || !DateTime.TryParse(logged, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var b))
            return false;
        var apart = (a - b).Duration();
        return apart <= TimeSpan.FromHours(26) && apart.Ticks % TimeSpan.FromMinutes(15).Ticks == 0;
    }

    /// <summary>
    /// For every stored position whose database still has the incarnation it was saved with (the part before the generation): whether it went back
    /// (<see cref="WentBackAsync"/>). Each that did goes on as a new generation of its stream from where its log begins now, not from its position: a position
    /// that did not go back with the server (kept elsewhere) is in the log again once the log has grown past it, and nothing tells it from one of this
    /// history (its transaction has the same id and begin in both), so going on from it could pass over changes of this one. From the beginning, what the log
    /// holds before the position is published again under the new identity, and nothing is passed over. A <see cref="LogContinuity.Broken"/> gap is recorded
    /// first (with a load under <see cref="GapPolicy.Resync"/>: its end marker deletes what only the lost history had), and then the new position is saved,
    /// database by database: nothing is ever published under a generation that is not durable, and a failure on the way makes the next start decide again
    /// for those that are not saved yet only (a gap recorded and not saved is recorded once more then).
    /// </summary>
    /// <param name="positions">Stored positions by database; those that went back are replaced.</param>
    /// <param name="databases">The databases as they are now (their incarnation without a generation).</param>
    /// <param name="sink">The destination.</param>
    /// <param name="query">What the destination is asked about a stream, from its stored position (<see cref="EventEncoder.QueryOf"/>).</param>
    /// <param name="log">The source's log.</param>
    /// <param name="store">Where the new positions are saved.</param>
    /// <param name="gaps">Where the gaps are recorded (null: nowhere).</param>
    /// <param name="onGap">Whether a gap requests a load.</param>
    /// <param name="ct">Cancels.</param>
    /// <param name="parallel">How many databases are asked about at a time (the log at a position is read from the first record of its VLF, up to it).</param>
    /// <param name="totals">Where every gap recorded is counted (the process's totals: /metrics and the health line read them), as it is recorded.</param>
    public static async Task<Reconciled> ReconcileAsync(Dictionary<string, Checkpoint> positions, IReadOnlyDictionary<string, DatabaseRef> databases, ISink sink, Func<Checkpoint, StreamQuery> query,
        ILogHistory log, ICheckpointStore store, IGapLog? gaps, GapPolicy onGap, CancellationToken ct, int parallel = 1, CaptureTotals? totals = null)
    {
        ArgumentNullException.ThrowIfNull(positions);
        ArgumentNullException.ThrowIfNull(databases);
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(store);
        var candidates = positions.Where(p => databases.TryGetValue(p.Key, out var d) && Incarnations.SameDatabase(p.Value.Incarnation, d.Incarnation)).Select(p => p.Key).ToList();
        if (candidates.Count == 0) return new([], [], []);
        var held = await sink.NewestChangesAsync(candidates.ToDictionary(name => name, name => query(positions[name]), StringComparer.Ordinal), ct);
        var checks = new System.Collections.Concurrent.ConcurrentDictionary<string, (WentBack? Back, Lsn Oldest, Exception? Error)>(StringComparer.Ordinal);
        await Parallel.ForEachAsync(candidates, new ParallelOptions { MaxDegreeOfParallelism = Math.Max(1, parallel), CancellationToken = ct }, async (name, token) =>
        {
            var cp = positions[name];
            var database = databases[name] with { Incarnation = cp.Incarnation };
            var answer = held.GetValueOrDefault(name);
            if (answer?.Failure is { } failure)
            {
                checks[name] = (null, default, new InvalidOperationException($"{name}: the destination cannot be asked now what it holds of the stream: {failure}"));
                return;
            }
            try
            {
                var back = await WentBackAsync(database, cp, answer, log, token);
                checks[name] = (back, back is not null ? (await log.BoundsAsync(database, token)).Oldest : default, null);
            }
            catch (Exception ex) when (!token.IsCancellationRequested) { checks[name] = (null, default, ex); }
        });
        var went = new List<(string, string)>();
        var notChecked = new List<(string, Exception)>();
        var notCompared = new List<(string, string)>();
        foreach (var name in candidates)
        {
            var cp = positions[name];
            var (back, oldest, error) = checks[name];
            if (error is not null) { notChecked.Add((name, error)); continue; }
            if (back is null)
            {
                // the destination said nothing it could be compared with: only the log was asked, which does not show a restore whose position went back with it
                if (!held.TryGetValue(name, out var answer)) notCompared.Add((name, $"the destination ({sink.Name}) cannot tell what it holds of the stream"));
                else if (answer.Newest is { } n && ChangeFacts.Of(n.Payload) is null) notCompared.Add((name, $"the newest change the destination holds ({n.MessageId}) is not a change this source writes"));
                else if (answer.Newest is null && answer.Later is null && cp.Receipt is not null) notCompared.Add((name, $"the destination ({sink.Name}) holds no change of the stream any more, although it acknowledged messages of it (retention, or deleted)"));
                continue;
            }
            var next = Incarnations.Next(cp.Incarnation);
            // its safe position may be of the lost history, too
            var go = cp.StartingOver(oldest) with { Incarnation = next, Safe = null };
            var why = $"the database was put back to an earlier state without a restore (a whole-server restore, a snapshot of the disks put back): {back.Why}. " +
                      $"What was published after {cp.LastCommitLsn} is not its history any more; it goes on as a new stream from {go.RestartLsn} (was {cp.Incarnation}, now {next})";
            if (gaps is not null) await gaps.RecordAsync(new CaptureGap(name, next, cp.LastCommitLsn, go.RestartLsn, LogContinuity.Broken, why, DateTimeOffset.UtcNow), onGap == GapPolicy.Resync, ct);
            totals?.GapRecorded();
            await store.SaveAsync([go], ct);
            positions[name] = go;
            went.Add((name, why));
        }
        return new(went, notChecked, notCompared);
    }

    /// <summary>
    /// Where a stream goes on when the destination does not have what it acknowledged (its receipt is lost): back to the safe position, which the source
    /// still holds, or further back when the newest change the destination still holds of the stream is not newer than that (it went back further: restored
    /// from an older backup). Then to that change's transaction, read again from its beginning as neither acknowledged nor held: its tail may be what was lost.
    /// What the log no longer reaches back to is then a gap, recorded where reading is refused. What a destination holds is a prefix of what it stored, so
    /// it holds every change up to its newest, in the order it stored them: without a safe position, a newest change beyond the position says that the
    /// position still stands. Whatever is written back keeps the receipt of that change (<see cref="HeldChange.Receipt"/>), so that the next start asks again:
    /// the destination may go back further before anything new is acknowledged (restored once more, from an older backup still).
    /// <list type="bullet">
    /// <item>A destination that cannot tell (or whose newest change is not one this source writes): back to the safe position, and a gap of unknown extent,
    /// since what it lost before the safe position, if anything, is not published again.</item>
    /// <item>One that holds no change of the stream: from where the log begins now, with a gap (<see cref="AfterLossDecision.Position"/> null); unless the
    /// safe position acknowledged nothing or is the start point (it is where the stream began, and nothing was published before it): back to it.</item>
    /// <item>With more than one key per database (<see cref="PartitionKeyMode.Table"/>, <see cref="PartitionKeyMode.RowKey"/>) a destination may store a
    /// later commit of one key before an earlier one of another: its newest change is then no prefix in commit order. Newer than the safe position it says
    /// enough (what was sent before the safe position's call was stored before it), not newer: back to its transaction, and a gap.</item>
    /// </list>
    /// </summary>
    /// <param name="position">The stored position.</param>
    /// <param name="told">Whether the destination told what it holds (<see cref="ISink.NewestChangesAsync"/>).</param>
    /// <param name="held">What it holds of the stream.</param>
    /// <param name="multiKey">The database's messages go out on more than one key.</param>
    public static AfterLossDecision AfterLoss(Checkpoint position, bool told, StreamHolding? held, bool multiKey = false)
    {
        ArgumentNullException.ThrowIfNull(position);
        const string CannotTell = "it cannot tell how much it lost: what it lost before the safe position, if anything, is not published again";
        if (!told || held is null) return new(position.Rewound(), CannotTell);
        if (held.Newest is not { } newest)
            // nothing acknowledged at the safe position, or it is a start point (no restart point and no transaction: everything the log has after it is read
            // again, and a log that no longer reaches back to it is refused): it is where the stream began, and nothing of it was published before. (A start
            // point of an Earliest start is one since it is saved before anything is published; before, the destination losing a load's markers acknowledged
            // before any change was a gap with a load: found with the pipeline model's fixed case.)
            return new(position.Safe is { CommitLsn.IsZero: true } or { RestartLsn.IsZero: true, BeginLsn.IsZero: true, Held: false } ? position.Rewound() : null);
        if (ChangeFacts.Of(newest.Payload) is not { } f || f.Incarnation != ChangeEvent.IncarnationId(position.Incarnation)) return new(position.Rewound(), CannotTell);
        // newer than where it would go back anyway (without a safe position: the position, all of which it then holds): that is where it goes on
        if (f.CommitLsn > (position.Safe?.CommitLsn ?? position.LastCommitLsn)) return new((position.Rewound() ?? position) with { Receipt = newest.Receipt });
        if (f.BeginLsn.IsZero || f.CommitLsn.Slot == 0) return new(position.Rewound(), CannotTell); // its transaction cannot be found
        var back = position with
        {
            RestartLsn = f.BeginLsn, LastCommitLsn = new Lsn(f.CommitLsn.Vlf, f.CommitLsn.Block, (ushort)(f.CommitLsn.Slot - 1)), LastBeginLsn = default,
            Held = false, Settled = false, Receipt = newest.Receipt, Safe = null,
        };
        return new(back, multiKey ? "with more than one key per database (PartitionKey Table or RowKey) the destination does not store a database's changes in commit order: " +
                                    "what it lost before its newest change is not known" : null);
    }
}
