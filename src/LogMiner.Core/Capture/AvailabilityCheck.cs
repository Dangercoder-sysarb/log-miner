namespace LogMiner.Capture;

/// <summary>How loud a line of the availability check is; the host writes it at the log level of the same name.</summary>
public enum NoticeLevel { Information, Warning, Error }

/// <summary>What SQL Server says about availability groups and failover clustering, asked at the start of every run and every few minutes while it lasts.</summary>
/// <param name="HadrEnabled">SERVERPROPERTY('IsHadrEnabled') is 1: the instance may host availability replicas.</param>
/// <param name="Clustered">SERVERPROPERTY('IsClustered') is 1: a failover cluster instance.</param>
/// <param name="InGroup">The databases whose sys.databases.replica_id is not null: they take part in an availability group (by name, as sys.databases has it).</param>
/// <param name="StateInGroup">The state database is one of them (told by SQL Server, which resolves its name as a connection to it would).</param>
public sealed record AvailabilityAnswer(bool HadrEnabled, bool Clustered, IReadOnlyCollection<string> InGroup, bool StateInGroup);

/// <summary>A line to log.</summary>
/// <param name="Level">How loud.</param>
/// <param name="Key">What makes it a line of once per process (null: it is written every time).</param>
/// <param name="Text">What it says.</param>
public sealed record AvailabilityLine(NoticeLevel Level, string? Key, string Text);

/// <summary>What an answer means.</summary>
/// <param name="Lines">The lines to log, those this process has written already left out.</param>
/// <param name="OursInGroup">Databases of logminer's in an availability group (the gauge): those it captures or should capture, and the state database; null:
/// not known, the check could not be made.</param>
public sealed record AvailabilityVerdict(IReadOnlyList<AvailabilityLine> Lines, int? OursInGroup);

/// <summary>
/// logminer does not support availability groups or failover cluster instances yet (design.md, "Availability groups and failover cluster instances"), and
/// nobody should find that out in production. Every run of the SQL Server source asks SQL Server at its start and every few minutes after, and this decides what
/// the answer means: the lines to log and the gauge. It changes nothing about how logminer captures, and refuses nothing.
/// </summary>
public static class AvailabilityCheck
{
    /// <summary>Where the lines point to.</summary>
    public const string Docs = "docs/design.md, \"Availability groups and failover cluster instances\"";

    /// <param name="answer">What SQL Server said.</param>
    /// <param name="captured">The databases the run captures, and those it should capture and cannot open now or are not online (by name, as sys.databases has
    /// it).</param>
    /// <param name="stateDatabase">The state database (null: positions are kept in a file).</param>
    /// <param name="said">The keys of the lines this process has written already.</param>
    public static AvailabilityVerdict Decide(AvailabilityAnswer answer, IEnumerable<string> captured, string? stateDatabase, IReadOnlySet<string> said)
    {
        ArgumentNullException.ThrowIfNull(answer);
        ArgumentNullException.ThrowIfNull(captured);
        ArgumentNullException.ThrowIfNull(said);
        // both lists come from sys.databases: the same name is the same text
        var inGroup = new HashSet<string>(answer.InGroup, StringComparer.Ordinal);
        var ours = captured.Where(inGroup.Contains).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
        var stateInGroup = answer.StateInGroup && stateDatabase is not null;
        var lines = new List<AvailabilityLine>();
        void Say(NoticeLevel level, string key, string text)
        {
            if (!said.Contains(key)) lines.Add(new(level, key, text));
        }
        foreach (var db in ours)
            Say(NoticeLevel.Error, "ag:" + db, $"{db} is IN AN AVAILABILITY GROUP, which logminer does not support yet: it reads and releases the log of the primary without " +
                "regard to what the secondary replicas have hardened, so after a failover the new primary can lack changes that were already published, and give their " +
                $"log positions to other changes. Capturing goes on as on a single instance; see {Docs}");
        if (stateInGroup)
            Say(NoticeLevel.Error, "state:" + stateDatabase, $"the state database {stateDatabase} is IN AN AVAILABILITY GROUP, which logminer does not support yet: after " +
                "a failover it holds the positions, receipts and lease only as far as the new primary had hardened them, and going on from there is not tested. Capturing goes on as on " +
                $"a single instance; see {Docs}");
        if (answer.Clustered)
            Say(NoticeLevel.Warning, "fci", "SQL Server is a failover cluster instance (IsClustered = 1): a failover stops the instance on one node and starts it on " +
                "another, which logminer is built to come through (a run ends when SQL Server has started again, and the next one compares every database with the " +
                $"destination before anything is sent), but that is not tested on a cluster; see {Docs}");
        if (answer.HadrEnabled && ours.Count == 0 && !stateInGroup)
            Say(NoticeLevel.Information, "hadr", "Always On availability groups are enabled on this instance (IsHadrEnabled = 1); no captured database is in one, nor " +
                $"the state database (asked again every few minutes, and a database that joins one is reported then; logminer does not support them yet: {Docs})");
        // the state database counts as well: in a group alone, it is still something of logminer's in one (once, if it is captured too)
        return new(lines, ours.Count + (stateInGroup && !ours.Contains(stateDatabase!, StringComparer.Ordinal) ? 1 : 0));
    }

    /// <summary>The check could not be made (a timeout, a connection or a permission that failed): one warning, every time, and the gauge is not known.</summary>
    public static AvailabilityVerdict CouldNotCheck(string why) =>
        new([new(NoticeLevel.Warning, null, $"could not check for availability groups: {why}. Capturing goes on; a captured database in one is not reported until a check works")], null);
}
