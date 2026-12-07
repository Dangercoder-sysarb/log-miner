using LogMiner.Capture;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// What SQL Server's answer about availability groups and failover clustering means: an error per captured database (or the state database) in a group, once
/// per process; a warning for a failover cluster instance, once; an information line when groups are enabled and nothing of logminer's is in one, once; a
/// warning every time the check could not be made. The gauge counts the captured databases in a group, and is not known when the check could not be made.
/// </summary>
public class AvailabilityCheckTests
{
    private static readonly HashSet<string> Nothing = new(StringComparer.Ordinal);

    private static AvailabilityAnswer Answer(bool hadr = false, bool clustered = false, bool stateInGroup = false, params string[] inGroup) => new(hadr, clustered, inGroup, stateInGroup);

    private static HashSet<string> Said(AvailabilityVerdict v, IEnumerable<string>? before = null) =>
        new((before ?? []).Concat(v.Lines.Where(l => l.Key is not null).Select(l => l.Key!)), StringComparer.Ordinal);

    [Fact]
    public void A_single_instance_says_nothing_and_counts_none()
    {
        var v = AvailabilityCheck.Decide(Answer(), ["tenant_1", "tenant_2"], "logminer", Nothing);
        Assert.Empty(v.Lines);
        Assert.Equal(0, v.OursInGroup);
        // a file for the positions: no state database to ask about
        Assert.Equal(0, AvailabilityCheck.Decide(Answer(), ["tenant_1"], null, Nothing).OursInGroup);
    }

    [Fact]
    public void Every_captured_database_in_a_group_is_an_error_naming_it_once_per_process()
    {
        // tenant_3 is in a group, but not captured: not logminer's business, and not counted
        var answer = Answer(hadr: true, inGroup: ["tenant_2", "tenant_1", "tenant_3"]);
        var first = AvailabilityCheck.Decide(answer, ["tenant_1", "tenant_2", "tenant_9"], "logminer", Nothing);
        Assert.Equal(2, first.OursInGroup);
        Assert.Equal(["ag:tenant_1", "ag:tenant_2"], first.Lines.Select(l => l.Key));
        Assert.All(first.Lines, l =>
        {
            Assert.Equal(NoticeLevel.Error, l.Level);
            Assert.Contains("IN AN AVAILABILITY GROUP", l.Text, StringComparison.Ordinal);
            Assert.Contains("does not support yet", l.Text, StringComparison.Ordinal);
            Assert.Contains("hardened", l.Text, StringComparison.Ordinal); // why, in a sentence
            Assert.Contains(AvailabilityCheck.Docs, l.Text, StringComparison.Ordinal);
        });
        Assert.StartsWith("tenant_1 ", first.Lines[0].Text, StringComparison.Ordinal);
        Assert.DoesNotContain(first.Lines, l => l.Text.Contains("tenant_3", StringComparison.Ordinal));
        // the next run of the same process: the count again, no line again; one that joined a group since is said
        var said = Said(first);
        var next = AvailabilityCheck.Decide(Answer(hadr: true, inGroup: ["tenant_1", "tenant_2", "tenant_9"]), ["tenant_1", "tenant_2", "tenant_9"], "logminer", said);
        Assert.Equal(3, next.OursInGroup);
        Assert.Equal(["ag:tenant_9"], next.Lines.Select(l => l.Key));
        // the same database listed twice (captured and not opened) is one database
        Assert.Equal(1, AvailabilityCheck.Decide(Answer(inGroup: ["tenant_1"]), ["tenant_1", "tenant_1"], null, Nothing).OursInGroup);
    }

    /// <summary>The state database in a group is an error, and counts in the gauge: in a group alone it is still something of logminer's in one, and an alert on
    /// the gauge must see it (found by a review: the gauge counted captured databases only, and stayed 0). Once, if it is captured too.</summary>
    [Fact]
    public void The_state_database_in_a_group_is_an_error_too_and_counts()
    {
        var v = AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true, inGroup: ["logminer"]), ["tenant_1"], "logminer", Nothing);
        Assert.Equal(1, v.OursInGroup);
        Assert.Equal(2, AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true, inGroup: ["logminer", "tenant_1"]), ["tenant_1"], "logminer", Nothing).OursInGroup);
        Assert.Equal(1, AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true, inGroup: ["logminer"]), ["logminer"], "logminer", Nothing).OursInGroup);
        var line = Assert.Single(v.Lines);
        Assert.Equal(NoticeLevel.Error, line.Level);
        Assert.Equal("state:logminer", line.Key);
        Assert.Contains("the state database logminer is IN AN AVAILABILITY GROUP", line.Text, StringComparison.Ordinal);
        Assert.Contains(AvailabilityCheck.Docs, line.Text, StringComparison.Ordinal);
        Assert.Empty(AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true, inGroup: ["logminer"]), ["tenant_1"], "logminer", Said(v)).Lines);
        // positions in a file: SQL Server cannot have been asked about a state database, and nothing is said of one
        Assert.DoesNotContain(AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true), ["tenant_1"], null, Nothing).Lines, l => l.Key?.StartsWith("state:", StringComparison.Ordinal) == true);
    }

    [Fact]
    public void A_failover_cluster_instance_is_a_warning_once_per_process()
    {
        var v = AvailabilityCheck.Decide(Answer(clustered: true), ["tenant_1"], "logminer", Nothing);
        var line = Assert.Single(v.Lines);
        Assert.Equal(NoticeLevel.Warning, line.Level);
        Assert.Equal("fci", line.Key);
        Assert.Contains("failover cluster instance", line.Text, StringComparison.Ordinal);
        Assert.Contains("not tested", line.Text, StringComparison.Ordinal);
        Assert.Contains(AvailabilityCheck.Docs, line.Text, StringComparison.Ordinal);
        Assert.Equal(0, v.OursInGroup);
        Assert.Empty(AvailabilityCheck.Decide(Answer(clustered: true), ["tenant_1"], "logminer", Said(v)).Lines);
        // an instance of a cluster that is also a replica of a group: both are said
        var both = AvailabilityCheck.Decide(Answer(hadr: true, clustered: true, inGroup: ["tenant_1"]), ["tenant_1"], "logminer", Nothing);
        Assert.Equal(["ag:tenant_1", "fci"], both.Lines.Select(l => l.Key));
    }

    [Fact]
    public void Groups_enabled_with_nothing_of_logminer_in_one_is_an_information_once_per_process()
    {
        var v = AvailabilityCheck.Decide(Answer(hadr: true, inGroup: ["someone_else"]), ["tenant_1"], "logminer", Nothing);
        var line = Assert.Single(v.Lines);
        Assert.Equal(NoticeLevel.Information, line.Level);
        Assert.Equal("hadr", line.Key);
        Assert.Contains("IsHadrEnabled = 1", line.Text, StringComparison.Ordinal);
        Assert.Equal(0, v.OursInGroup);
        Assert.Empty(AvailabilityCheck.Decide(Answer(hadr: true), ["tenant_1"], "logminer", Said(v)).Lines);
        // not when something of logminer's is in a group: its error says more
        Assert.DoesNotContain(AvailabilityCheck.Decide(Answer(hadr: true, inGroup: ["tenant_1"]), ["tenant_1"], "logminer", Nothing).Lines, l => l.Key == "hadr");
        Assert.DoesNotContain(AvailabilityCheck.Decide(Answer(hadr: true, stateInGroup: true), ["tenant_1"], "logminer", Nothing).Lines, l => l.Key == "hadr");
    }

    [Fact]
    public void A_check_that_could_not_be_made_is_a_warning_every_time_and_counts_nothing()
    {
        var v = AvailabilityCheck.CouldNotCheck("no answer within 10 s");
        var line = Assert.Single(v.Lines);
        Assert.Equal(NoticeLevel.Warning, line.Level);
        Assert.Null(line.Key); // every time: it is about this run's check
        Assert.StartsWith("could not check for availability groups: no answer within 10 s", line.Text, StringComparison.Ordinal);
        Assert.Contains("Capturing goes on", line.Text, StringComparison.Ordinal);
        Assert.Null(v.OursInGroup); // not known: not a 0
    }
}
