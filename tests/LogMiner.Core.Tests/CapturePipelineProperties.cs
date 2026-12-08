using System.Diagnostics;
using System.Text.Json;
using Hegel;
using Hegel.Xunit;
using LogMiner.Capture;
using LogMiner.Events;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Schema;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// End-to-end model test of the capture pipeline: <see cref="DatabaseCapture"/> + <see cref="CheckpointCoordinator"/> (+ optionally
/// <see cref="SpoolSink"/>) against a simulated SQL Server log. The simulator models what matters for durability:
/// interleaved transactions with row locks, savepoints / partial rollbacks (compensation records), aborts, activity on tables
/// that are not captured, DDL (index rebuilds that give the table a new rowset, column type changes that give it a new physical layout,
/// on their own, inside transactions with row changes, rolled back, or committing while the catalog is being read), the server-side record
/// filter, and log truncation exactly as replication allows it (nothing newer than
/// the oldest active transaction or the oldest replicated transaction not yet released by sp_repldone). Reading from an LSN that
/// is not in the log raises an error, like error 9005. The sink fails in every way a remote can; the process crashes at random.
/// <para>Properties:</para>
/// <list type="bullet">
/// <item><b>Exactly the committed changes</b> (after de-duplication by message id) are delivered, with correct before/after
/// images, in commit order - nothing lost, nothing invented, nothing from rolled-back work.</item>
/// <item><b>Log release safety:</b> sp_repldone is never called beyond the durable checkpoint.</item>
/// <item><b>Gaps are never silent and never invented:</b> when someone else releases the log and it is truncated before it was read, a
/// gap is recorded before the stream goes on; without a recorded gap nothing is missing; ordinary truncation is not a gap.</item>
/// </list>
/// </summary>
public class CapturePipelineProperties
{
    /// <summary>Coverage counters (diagnostics): how often the interesting situations actually occur in generated histories.</summary>
    public static readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> Coverage = new();
    private static void Cover(string what) => Coverage.AddOrUpdate(what, 1, (_, n) => n + 1);

    /// <summary>The model test is only as good as the scenarios it reaches: each of these must occur in a normal run.</summary>
    [Fact]
    public void Model_test_reaches_the_interesting_scenarios()
    {
        Coverage.Clear();
        // a case takes about 1.5 s; on a busy machine the first ones may take longer than Hegel's check of how fast inputs come allows (30 s for a few)
        Property.Test(tc => Every_committed_change_is_delivered_once_in_commit_order(tc), new Settings { TestCases = 160, SuppressHealthCheck = HealthCheck.TooSlow });
        string[] required =
        [
            "pump", "settle-with-5+-events", "crash", "crash-with-checkpoint", "crash-with-open-txn", "remote-fails(spool)", "remote-fails(direct)",
            "checkpoint-while-pumping", "latest-start", "snapshot-requested", "snapshot-finished", "chunk-read-fails",
            "ddl", "ddl-in-transaction", "ddl-rolled-back", "ddl-during-catalog-read", "crash-behind-ddl", "hidden-change",
            "foreign-release", "gap", "resumed-after-truncation", "engine-forgets",
            "checkpoint-while-preparing", "fault-while-preparing", "crash-while-preparing", "nothing-left-of-it", "power-failure-with-loss", "rewound-to-safe",
            "settled-in-block", "refused-in-block", "load-arrived-whole", "chunk-read-again", "chunk-read-locked", "load-ended-after-reading-again",
            "heartbeat", "heartbeat(spool)", "heartbeats-fail", "heartbeat-failed, stream on", "latest-silent-catch-up", "pump-while-a-heartbeat-is-unanswered",
            "spool-spooled-to-delivered", "spool-delivered-to-spooled",
            "compared-on-restart", "destination-lost-before-safe", "rewound-beyond-safe", "lost-receipt(spool)",
        ];
        var report = string.Join(" | ", Coverage.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"));
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "model-coverage.txt"), report.Replace(" | ", "\n", StringComparison.Ordinal));
        var missing = required.Where(r => !Coverage.ContainsKey(r)).ToList();
        Assert.True(missing.Count == 0, $"never reached: {string.Join(", ", missing)}; coverage: {report}");
    }

    /// <summary>
    /// Open, older than the work that found it (the blob fails the same way on c8546fa): the coverage test met, in 2 of 12 runs, a change stored at the
    /// destination after a newer one ("out of order: 00000001:00000001:0010/0 after (00000001:00000002:000A, 0)"), behind a spool whose AckOn is switched
    /// at restarts, with sends that fail and a destination restored from an older backup (docs/design.md section 6). Kept here to replay it.
    /// </summary>
    [Fact(Skip = "open: a change stored after a newer one behind a spool whose AckOn is switched (docs/design.md section 6)")]
    public void A_change_stored_after_a_newer_one_behind_a_spool_whose_AckOn_is_switched() =>
        Property.Test(tc => Every_committed_change_is_delivered_once_in_commit_order(tc), new Settings { ReproduceFailure = [OutOfOrderBehindASwitchedSpool], SuppressHealthCheck = HealthCheck.TooSlow });

    private const string OutOfOrderBehindASwitchedSpool =
        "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";

    /// <summary>
    /// Open, older than this round (found by the final Core run of fix5; the blob fails the same way with d4e500f's Snapshot.cs and DatabaseCapture.cs):
    /// after Settle the docs' replica lacks row 1, inserted just before a load was requested, a DDL and a power failure of the destination, behind a
    /// spool whose AckOn is switched at restarts, with chunk readings that fail and crashes. It has the conditions of the case under *Not covered* in
    /// docs/design.md (*Backups and restores*: a spool switched from Delivered to Spooled, and a change the destination acknowledged and lost that comes
    /// again after newer ones, which a consumer that keeps a high-water mark passes over); not shown to be it. Kept here to replay it (it replays only
    /// while the model's rules and invariants stay as they are).
    /// </summary>
    [Fact(Skip = "open: a row missing from the replica after a power failure behind a spool whose AckOn is switched (fix5's final Core run)")]
    public void A_row_missing_from_the_replica_after_a_power_failure_behind_a_spool_whose_AckOn_is_switched() =>
        Property.Test(tc => Every_committed_change_is_delivered_once_in_commit_order(tc), new Settings { ReproduceFailure = [RowMissingBehindASwitchedSpool], SuppressHealthCheck = HealthCheck.TooSlow });

    private const string RowMissingBehindASwitchedSpool =
        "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";

    [HegelTest(TestCases = 80)]
    public void Every_committed_change_is_delivered_once_in_commit_order(TestCase tc)
    {
        var useSpool = tc.Draw(Generators.Booleans(), "useSpool");
        // "Latest" start over pre-existing rows: only a historical load (snapshot) can deliver them
        var preexisting = tc.Draw(Generators.Booleans(), "latestWithHistory") ? tc.Draw(Generators.Integers().Min(1).Max(12), "historyRows") : 0;
        var finalFailures = preexisting > 0 ? tc.Draw(Generators.Integers().Min(0).Max(3), "failuresDuringFinalSnapshot") : 0;
        var maxRows = tc.Draw(Generators.Integers().Min(2).Max(40), "maxRowsPerRead");
        var maxBatch = tc.Draw(Generators.Integers().Min(1).Max(8), "maxBatchEvents");
        // 0: no heartbeats, 1: at every pump that may send one, 2: once per interval of the model's clock
        var heartbeats = tc.Draw(Generators.Integers().Min(0).Max(2), "heartbeats");
        var delivered = useSpool && tc.Draw(Generators.Booleans(), "spoolAcknowledgesDelivered");
        // the spool's AckOn changed at restarts, with what it holds
        var switchSpool = useSpool && tc.Draw(Generators.Booleans(), "spoolModeChanges");
        // a "Latest" start that does not know where the log ends catches up silently first
        var unknownEnd = preexisting > 0 && tc.Draw(Generators.Booleans(), "latestWithoutTheEndOfTheLog");
        using var m = new PipelineMachine(useSpool, preexisting, finalFailures, maxRows, maxBatch, delayed: tc.Draw(Generators.Booleans(), "delayedRelease"), heartbeats, delivered, unknownEnd, switchSpool);
        Stateful.Run(m, tc, new StatefulOptions { StepCount = 60 });
        m.Settle();
    }

    /// <summary>Found by a review: AckOn changed from Spooled to Delivered while the spool still held changes it had acknowledged because they were on its
    /// disk. The stream had moved on behind them, caught up at once, and its heartbeat went to the destination ahead of them.</summary>
    [Fact]
    public void A_heartbeat_waits_for_what_a_spool_that_acknowledged_on_its_disk_still_holds()
    {
        using var m = new PipelineMachine(useSpool: true, preexistingRows: 0, heartbeats: 1, spoolDelivered: false, switchSpool: true);
        m.SwitchToDeliveredWithABacklog();
        m.Settle();
        m.Heartbeats_say_the_truth(null!);
    }

    /// <summary>Found by a review: a destination restored from an older backup while the spool still held changes a run with AckOn=Spooled had acknowledged
    /// because they were on its disk, with AckOn back at Delivered. The spool answered with those changes, so the stream went back to its safe position only,
    /// and stored them behind the destination's new end before it was asked. The random rules lose behind a spool, but not while it holds such changes.
    /// With <paramref name="truncated"/> the log was released behind the safe position and backed up (truncated) before the restore: what the spool drops for
    /// the database may have been its only copy, so it must be published again or be in a recorded gap.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_destination_restored_while_the_spool_holds_what_a_Spooled_run_left_gets_everything_again_in_order(bool truncated)
    {
        using var m = new PipelineMachine(useSpool: true, preexistingRows: 0, delayed: true, spoolDelivered: true);
        m.DestinationRestoredWhileTheSpoolHoldsWhatASpooledRunLeft(truncated);
        m.Settle();
        // with the log truncated, what the stream goes back to is no longer in it: a recorded gap (Settle allows nothing missing outside one)
        Assert.Equal(truncated, m.RecordedGaps.Any(g => g.Continuity == LogContinuity.Unknown));
    }

    /// <summary>
    /// The server goes back without a new incarnation (a whole-server restore): <see cref="RestoreMachine"/>. Every change of the database's history is
    /// delivered, no message id stands for two changes, and nothing is handed to the destination under an identity that is not the durable position's: a new
    /// generation is saved before anything is published under it, and nothing is published under the old one after that.
    /// </summary>
    [HegelTest(TestCases = 80)]
    public void A_server_that_went_back_goes_on_as_a_new_stream_only_once_that_is_durable(TestCase tc)
    {
        using var m = new RestoreMachine(tc.Draw(Generators.Integers().Min(2).Max(40), "maxRowsPerRead"), tc.Draw(Generators.Integers().Min(1).Max(8), "maxBatchEvents"));
        Stateful.Run(m, tc, new StatefulOptions { StepCount = 60 });
        m.Settle();
    }

    /// <summary>A state restored from before a generation was made (the state database went back with the server) counts the same generations again: what
    /// it makes from the same stored identity is another identity every time, so the ids of a history published under the first are never those of the
    /// next. (The model uses a backup once; a fixed suffix survived it as a mutant.)</summary>
    [Fact]
    public void A_server_that_went_back_twice_from_the_same_state_comes_to_another_identity()
    {
        var once = Incarnations.Next("inc1");
        var again = Incarnations.Next("inc1");
        Assert.Equal((2, 2), (Incarnations.Generation(once), Incarnations.Generation(again)));
        Assert.True(Incarnations.SameDatabase(once, again) && Incarnations.SameDatabase(once, "inc1"));
        Assert.NotEqual(ChangeEvent.IncarnationId(once), ChangeEvent.IncarnationId(again));
        Assert.Equal(3, Incarnations.Generation(Incarnations.Next(once)));
    }

    /// <summary>The cases of <see cref="A_server_that_went_back_goes_on_as_a_new_stream_only_once_that_is_durable"/> one by one: three changes saved, a copy of
    /// the disks, four more published and saved, the server back from the copy. Noticed once, every change delivered.</summary>
    [Theory]
    [InlineData(true, false, 0)]  // the positions went back with the server: the destination's newest change is beyond the end of the log
    [InlineData(true, false, 6)]  // and the applications wrote before the miner started: another commit at that position (or none)
    [InlineData(false, false, 0)] // the positions did not go back: beyond the end of the log
    [InlineData(false, false, 6)]
    [InlineData(true, true, 0)]   // the capture outlived the restore: its next read is refused, the run ends
    [InlineData(false, true, 0)]
    public void A_whole_server_restore_is_noticed_once(bool stateBack, bool captureOutlives, int writesBeforeTheStart)
    {
        using var m = new RestoreMachine(40, 8);
        m.RestoredAfterPublishing(stateBack, captureOutlives, writesBeforeTheStart);
        m.Settle();
        Assert.Equal(1, m.WentBack);
    }

    /// <summary>The same copy of the disks restored twice (a restore that is done again, Instant Recovery and then the restore itself), with the positions
    /// on it: the second time the state is from before the generation the first one made, and the destination's newest change of the database is of that
    /// generation. Found by a review (before, only the newest change of the database was asked for, and one of another identity said nothing: the
    /// second restore was not noticed, and the changes written after it took the ids of what the first lost history had published).</summary>
    [Theory]
    [InlineData(0, 6)]
    [InlineData(2, 6)]
    [InlineData(2, 0)]
    public void A_server_restored_twice_from_the_same_copy_is_noticed_both_times(int publishedBetween, int writesAfter)
    {
        using var m = new RestoreMachine(40, 8);
        m.RestoredTwiceFromTheSameCopy(publishedBetween, writesAfter);
        m.Settle();
        m.No_message_id_stands_for_two_changes(null!);
        Assert.Equal(2, m.WentBack);
    }

    /// <summary>The positions are kept elsewhere (they do not go back), and the last transaction acknowledged before the restore published nothing (it
    /// changed the captured table and undid that): the destination's newest change is older than the position. The applications write past the
    /// position before the miner starts. With the same work again (a job run again) the position is a commit of the new log that began where it began:
    /// only the destination's newest change, compared with the log below the position, shows the restore. Found by a review (before, a newest change older
    /// than the position was not compared: the restore was not noticed, and the changes written after it at or below the position were passed over).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_position_kept_elsewhere_after_a_transaction_that_published_nothing_is_compared(bool sameWorkAgain)
    {
        using var m = new RestoreMachine(40, 8);
        m.RestoredWithThePositionAfterATransactionThatPublishedNothing(writes: 6, sameWorkAgain);
        m.Settle();
        m.No_message_id_stands_for_two_changes(null!);
        Assert.Equal(1, m.WentBack);
    }

    /// <summary>The positions are kept elsewhere, the bookmark was released (the log it held grew too large), and the log was read on beyond the copy
    /// with nothing captured in it: the restart position is beyond the copy, the last acknowledged commit before it. The applications write captured
    /// changes past the restart position before the miner starts. Found by a review (before, reading went on at the restart position, and what was
    /// written after the restore below it was never read).</summary>
    [Fact]
    public void A_position_kept_elsewhere_whose_bookmark_was_released_is_compared()
    {
        using var m = new RestoreMachine(40, 8);
        m.RestoredWithAReleasedBookmarkAndTheRestartPositionBeyondTheCopy(writes: 10);
        m.Settle();
        m.No_message_id_stands_for_two_changes(null!);
        Assert.Equal(1, m.WentBack);
    }

    /// <summary>
    /// A copy of the disks while three changes are stored but not acknowledged; three more stored with a resend of the first three (the acknowledgement lost
    /// again), and a resend that stopped after the first three: the destination stored an older change last (it keeps what it already holds). The server
    /// back from the copy, the positions not; one write before the miner starts, at the position of the first change the restore took. Found with the
    /// model's random rules (core3: ReproduceFailure "AXiclU5BCgAhCHRqD4vLvqDP9J3+/4EiLVAKSsHRcZQp1ILRShJ4BTIAXTygnpNgHfeKbzRRgCxYcfTX+3fB/MHpmXURli4Y1wQ88TsrQ6bCCp3ZAuw="):
    /// the destination's last stored change was in the restored log, so nothing was compared beyond it, and the write was never delivered (its id was the
    /// lost change's).
    /// </summary>
    [Fact]
    public void An_older_change_stored_last_does_not_hide_newer_ones_from_the_comparison()
    {
        using var m = new RestoreMachine(40, 8);
        m.RestoredWhileAnOlderResendWasStoredLast();
        m.Settle();
        m.No_message_id_stands_for_two_changes(null!);
        Assert.Equal(1, m.WentBack);
    }

    /// <summary>
    /// The capture outlives a restore of the server (the positions kept elsewhere, a change acknowledged after the last save) and saves its position before
    /// its run ends: nothing is released on the restored server. Found with the restore model's random rules (the coverage test; ReproduceFailure
    /// "AXicnYxRCgAgCEN92JfQgbr/xTKNID+d4OBtbInL8KdppAlwg4HEPWAVaAVU0NiY/9hRNDZ95AEq"): the model saved and released in one step there, and released the
    /// transaction acknowledged before the newest on a log that ends before it. SQL Server refuses that (error 9003, measured on lmlab2); the engine does
    /// not normally send it: it saves positions apart from releases, and asks whether SQL Server started again before each release pass (a pass already
    /// under way when it starts again can still send it, docs/design.md section 6, Open; the model no longer exercises that release).
    /// </summary>
    [Fact]
    public void A_capture_that_outlives_a_restore_releases_nothing_on_the_restored_server()
    {
        using var m = new RestoreMachine(3, 1);
        m.RestoredUnderACaptureThatSavesBeforeItsRunEnds();
        m.Settle();
        Assert.Equal(1, m.WentBack);
    }

    /// <summary>The restore model reaches what it is about: each way of going back, each way of noticing it, and restarts that notice nothing.</summary>
    [Fact]
    public void Restore_model_reaches_the_interesting_scenarios()
    {
        Coverage.Clear();
        Property.Test(tc => A_server_that_went_back_goes_on_as_a_new_stream_only_once_that_is_durable(tc), new Settings { TestCases = 240 });
        string[] required =
        [
            "restore", "restore(state goes back)", "restore(state stays)", "restore(capture outlives it)", "restore(writes before the start)",
            "went-back(position gone)", "went-back(log ends before the destination's change)",
            "went-back(another commit at the destination's position)", "restart-noticed-nothing",
        ];
        var report = string.Join(" | ", Coverage.OrderBy(k => k.Key).Select(k => $"{k.Key}={k.Value}"));
        var missing = required.Where(r => !Coverage.ContainsKey(r)).ToList();
        Assert.True(missing.Count == 0, $"never reached: {string.Join(", ", missing)}; coverage: {report}");
    }

    /// <summary>The destination is restored from a backup older than the safe position, and the log still has what it lost: published again, no gap.</summary>
    [Fact]
    public void What_a_destination_restored_from_an_older_backup_lost_is_published_again()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.LostMoreThanTheSafeWindow(truncated: false);
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>
    /// The same: the stream goes back to the transaction of the newest change the destination still has, and publishes it again. The position written
    /// back names no transaction (its last acknowledged commit is the record before that change's commit), and SQL Server refuses to release at it; once
    /// what was published again is durable, the log is released up to the transaction before the newest, without a new one. Found after the review of the
    /// reconciliation (before, that position was made releasable: every release was refused until the next transaction, and a quiet database kept its log
    /// held; PostgresSinkTests.What_an_older_backup_lost_is_published_again failed in about a third of runs).
    /// </summary>
    [Fact]
    public void After_a_destination_restored_from_an_older_backup_the_log_is_released_again_without_a_new_transaction()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.LostMoreThanTheSafeWindow(truncated: false);
        m.Settle();
        m.ReleasedAgainWithoutANewTransaction();
    }

    /// <summary>
    /// A database that goes quiet after a catch-up saved in one checkpoint (after a takeover or a restart): release intervals pass with nothing new written,
    /// and the log is released up to the transaction before the newest (the bookmark). Before, the position saved before the restart was made releasable
    /// and nothing more: what the catch-up read waited for the database's next captured change (design.md's Open item; MonitoringTests measures it on the
    /// lab). Now the transaction acknowledged before the newest takes the previous position's place when it is later: what positions saved after every
    /// transaction would have made releasable.
    /// </summary>
    [Fact]
    public void After_a_catch_up_saved_in_one_checkpoint_the_log_is_released_without_a_new_transaction()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.QuietAfterACatchUpSavedInOneCheckpoint();
        m.ReleasedAgainWithoutANewTransaction();
        m.Settle();
    }

    /// <summary>The same, and the log was released behind the safe position and backed up meanwhile: what the destination lost and the log no longer has
    /// is inside a recorded gap (Unknown, with a load); the rest is published again.</summary>
    [Fact]
    public void What_a_destination_restored_from_an_older_backup_lost_is_inside_a_gap_when_the_log_is_gone()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.LostMoreThanTheSafeWindow(truncated: true);
        m.Settle();
        Assert.Equal(1, m.Gaps);
    }

    /// <summary>The destination is restored from a backup older than the safe position, and before anything new was acknowledged from an older one still
    /// (found with the model: the position written back after the first had no receipt, so the second was not noticed, and what it lost was not published
    /// again): the position keeps the receipt of the newest change the destination still had, and the second is noticed, too.</summary>
    [Fact]
    public void A_destination_restored_twice_before_anything_new_was_acknowledged_loses_nothing()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.LostMoreThanTheSafeWindowTwice();
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>The control of the comparison with the destination's newest change after a lost receipt: an ordinary power failure of the destination,
    /// which takes only what it had not synced (all of it after the safe position), with a log backup meanwhile. Its newest change is then after the safe
    /// position (back to the safe position, as before), or in the safe position's own transaction (back to that transaction's beginning, whose log SQL
    /// Server keeps): everything is published again, and no gap is recorded.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_power_failure_of_the_destination_after_the_safe_position_is_no_gap(bool safeAtTheNewestChange)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.PowerFailureAfterTheSafePosition(nothingLast: false, safeAtTheNewestChange);
        m.Settle();
        Assert.True(m.Gaps == 0, m.DescribeGaps());
    }

    /// <summary>The same, but the safe position is a transaction that published nothing (it changed the captured table and undid it before it
    /// committed), after the newest change that was published: the destination's newest change is older than the safe position although it lost nothing
    /// before it, which nothing tells from a destination restored from an older backup. The stream goes back to that change, and since the log behind the
    /// safe position was released and backed up, what it no longer has is a gap (Unknown, with a load): nothing is lost, and nothing was missing either.
    /// A false alarm, the price of noticing what an older backup took (design.md, section 3).</summary>
    [Fact]
    public void A_power_failure_of_the_destination_after_a_safe_position_that_published_nothing_is_a_gap_that_was_none()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.PowerFailureAfterTheSafePosition(nothingLast: true);
        m.Settle();
        Assert.True(m.Gaps == 1 && m.DescribeGaps().Contains("Continuity = Unknown", StringComparison.Ordinal), m.DescribeGaps());
    }

    [Fact]
    public void What_is_gone_from_the_block_of_the_position_is_reported()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 3); // the marker, the change, the commit
        m.GoneFromTheBlockOfThePosition();
        m.Settle();
        Assert.Equal(1, m.Gaps);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public void What_is_released_is_behind_the_safe_position_that_is_stored(int looksBefore)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.PowerFailsRightAfterALook(looksBefore);
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    [Fact]
    public void What_is_lost_after_an_upgrade_is_published_again()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: 40, delayed: true);
        m.LostAfterAnUpgrade();
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>A delete that is gone was never published, and no row of a load says so. Its markers do: what a whole load does not mention is not there.</summary>
    [Fact]
    public void Deletes_that_are_gone_are_found_by_the_next_load()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.DeletesGoneInAGap(rows: 9, deleted: 3);
        m.Settle();
        Assert.Equal(1, m.Gaps);
        Assert.Equal(3, m.PhantomsFound);
    }

    /// <summary>Found by the model: the stream began again wherever the log began by then, and nothing said so.</summary>
    [Fact]
    public void What_was_lost_before_anything_was_safe_is_reported_when_it_cannot_be_published_again()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, delayed: true);
        m.LostAndTruncatedInTheFirstSeconds();
        m.Settle();
        Assert.Equal(1, m.Gaps);
    }

    /// <summary>Found by the model: the position that is saved has no safe position to go back to (then a load's markers acknowledged before any log was
    /// read, which only the model's empty log allowed; now a position written back after a destination's loss, which has none until two looks have
    /// passed), and the destination loses everything it holds of the stream. What the engine does then (CaptureEngine.CheckReceiptsAsync): a gap of
    /// unknown extent is recorded, everything SQL Server still holds is published again, and the load is requested again.</summary>
    [Fact]
    public void What_is_lost_before_there_is_a_safe_position_is_published_again()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, delayed: true);
        m.LostBeforeThereIsASafePosition();
        m.Settle();
        Assert.Equal(1, m.Gaps);
    }

    /// <summary>
    /// Found with the model's random rules (ReproduceFailure "AXichU45DoAwDLNBXWBi4ZBg45fwMl5HIXXaoVIVRXZSx/UNgLEwxMZpEAxIYugieT5KW14Gi+ZVt51Bb/CbelGiOf8V6opDxpsb/8+syz3HJLITDSlE2mnc1Y/HlEVt2cSyQcnLjWyUIM3hBQHtBOg="),
    /// a false alarm of the model: its log was empty before the first write and said that its oldest record was its end. A load's markers acknowledged
    /// before anything was written and lost by the destination made the stream start over from where the log begins, that is at its end, and the next
    /// start took the position for one beyond the end of the log: a server that went back. SQL Server's log is never empty, nor is the model's now: the
    /// first read returns a record, the stream has a safe position from it on, and goes back there.
    /// </summary>
    [Fact]
    public void A_destination_that_lost_what_it_acknowledged_before_anything_was_written_is_no_server_that_went_back()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, delayed: true);
        m.LostBeforeAnythingWasWrittenAndStartedTwice();
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>Found with the model: the same, and somebody else has released the log meanwhile, also beyond the position, and it was truncated. The gap
    /// that was recorded reached up to the position only, and the stream went on from wherever the log began, so the changes behind the position that
    /// were gone were missing outside any recorded gap. The gap reaches up to where reading starts again.</summary>
    [Fact]
    public void What_somebody_else_released_while_there_was_no_safe_position_is_inside_the_gap()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, delayed: true);
        m.LostBeforeThereIsASafePosition(releasedByOthers: true);
        m.Settle();
        Assert.Equal(1, m.Gaps);
    }

    /// <summary>Found by the model: after a restart the log is re-read from the oldest transaction that was open; what was published before is
    /// passed over again, which must not take the position back with it when a checkpoint is written meanwhile.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void Re_reading_after_a_restart_does_not_move_the_position_back(int pumps)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.RestartBehindALongTransaction(pumps);
        m.The_durable_position_never_moves_back(null!);
        m.Settle();
    }

    /// <summary>
    /// A durable position that names no transaction (a Latest start point here; the position written back after a destination's loss, too) is never
    /// released: the transaction acknowledged before the newest takes its place, and only when it is below the new durable position. While a position is
    /// saved more may be acknowledged; the transaction before the newest is then the one being saved (the bookmark) or beyond it (log the destination is not
    /// known to hold durably). Without that guard (a mutant the model's random rules caught once in their runs) sp_repldone went beyond the durable position.
    /// <paramref name="acknowledgedWhileSaving"/>: one makes the transaction before the newest the one being saved, two one beyond it.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void What_takes_the_place_of_a_position_without_a_transaction_is_below_the_durable_position(int acknowledgedWhileSaving)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 2); // Latest; no release interval: what is releasable is released at once
        var saved = m.AcknowledgedWhileAPositionAfterOneWithoutATransactionIsSaved(acknowledgedWhileSaving);
        m.Log_is_never_released_beyond_the_durable_checkpoint(null!);
        m.Log_is_released_only_at_a_commit(null!);
        Assert.True(m.ReleasedThrough < saved, $"released through {m.ReleasedThrough}: the bookmark {saved}, or beyond it");
        m.Settle();
    }

    /// <summary>Found by the model: the sink fails while a checkpoint is being saved. The stream rewinds to the previous one, then the newer one
    /// becomes durable: the next checkpoint must not claim less.</summary>
    [Fact]
    public void A_fault_while_a_checkpoint_is_saved_does_not_move_the_position_back()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.FaultWhileACheckpointIsSaved();
        m.The_durable_position_never_moves_back(null!);
        m.Settle();
        m.The_durable_position_never_moves_back(null!);
    }

    /// <summary>Found by the model: the position was truncated, reading went on behind it and was checkpointed, and then the miner was restarted
    /// before the commit of a transaction whose beginning is gone. It must still not be published in part.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void A_transaction_cut_by_a_truncation_is_not_published_in_part_after_a_restart(int pumpsBeforeRestart)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.CutATransactionAndRestart(pumpsBeforeRestart);
        m.Settle();
        Assert.True(m.Gaps > 0, "the cut transaction was not recorded");
    }

    /// <summary>
    /// Found with the model's random rules (ReproduceFailure on <see cref="Every_committed_change_is_delivered_once_in_commit_order"/>, docs/design.md section 6):
    /// an Earliest start published an insert before its first position was saved, then the stream faulted (<paramref name="how"/> 0: the sink failed; 2: it
    /// stored half a batch) or the process ended (1), and somebody else released the log, with the row's delete in it, and it was backed up. The fault went
    /// back to wherever the log began by then, the new process to wherever SQL Server said: the delete was never published and no gap was recorded. Now the
    /// start point (SQL Server's oldest unreleased transaction) is durable before anything is published, and reading again from it finds the log truncated.
    /// (The model looked at the destination's copy only when a load had been asked for, so it met this rarely, and the simpler cases looked harmless.)
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void What_was_published_before_a_position_was_saved_and_then_released_by_someone_else_is_a_gap(int how)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.PublishedBeforeAPositionWasSaved(how, releasedByOthers: true);
        m.Settle();
        m.Nothing_is_handed_over_before_a_position_is_durable(null!);
        Assert.Equal(1, m.Gaps);
    }

    /// <summary>An Earliest start without a position publishes every transaction SQL Server holds (it begins at its oldest unreleased one), whatever
    /// committed before the process started; what somebody else released before is not published. The model knows what it promises by itself: a start
    /// point at the end of the log (a mutant) published nothing of it, and the first durable position, which completeness went by before, said so too.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_Earliest_start_without_a_position_publishes_what_SQL_Server_holds(bool releasedFirst)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.CommittedBeforeAnythingWasSaved(releasedFirst);
        m.Settle();
        m.Nothing_is_handed_over_before_a_position_is_durable(null!);
        Assert.Equal(releasedFirst ? 1 : 2, m.Delivered);
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>The same with an ordinary log backup instead of a release by someone else: nothing is lost, and no gap is recorded (a gap means a load).</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void What_was_published_before_a_position_was_saved_is_no_gap_after_an_ordinary_log_backup(int how)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.PublishedBeforeAPositionWasSaved(how, releasedByOthers: false);
        m.Settle();
        m.Nothing_is_handed_over_before_a_position_is_durable(null!);
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>
    /// Found by a review: the start point is durable, somebody else releases the log and it is backed up beyond the start point, and changes follow that the
    /// destination refuses. The first read records the gap and goes on from where the log begins; nothing is acknowledged, so the position saved keeps the
    /// start point's restart (PendingCheckpoint), and every reset (a fault, or <paramref name="newProcess"/>: a new process) read from where the log begins,
    /// found it beginning after the start point and recorded the same gap again: a row in the gaps table, a critical line and possibly a load each time, at
    /// the fault backoff for as long as the destination refused. Where reading resumed after the gap is part of the saved position: what lies before it is in
    /// the gap already: a reset to the start point reads on from there, and it is the restart of the position saved after it, as before the clamp. Also when
    /// the pump that faults comes before the save (<paramref name="saveAfterEachPump"/> false: found by a review of the first version of this fix, which went
    /// by the saved place of resuming, and a save after the fault had none). (A Latest start, <paramref name="preexisting"/> 3, and an Earliest one, 0,
    /// behave alike.) Nothing holds the log where reading resumed: an ordinary log backup after it (<paramref name="backupAfter"/>) truncates past it, and the
    /// next reset records one more gap, which loses nothing (read from the code: so it was with the restart point before the clamp); then reading resumes at
    /// the oldest unreleased transaction, which SQL Server holds, and that is the last. Every new process here comes after a save that followed the gap: one
    /// that comes before records it once more (the next case).
    /// </summary>
    [Theory]
    [InlineData(0, false, false)]
    [InlineData(0, true, false)]
    [InlineData(3, false, false)]
    [InlineData(3, true, false)]
    [InlineData(0, false, true)]
    [InlineData(3, true, true)]
    [InlineData(0, false, false, false)]
    [InlineData(3, false, false, false)]
    [InlineData(0, true, false, false)]
    public void A_start_point_the_log_was_truncated_past_is_one_gap_however_often_reading_starts_again(int preexisting, bool newProcess, bool backupAfter, bool saveAfterEachPump = true)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: preexisting);
        var trace = m.StartPointTruncatedWhileTheDestinationRefuses(pumps: 8, newProcess, backupAfter, saveAfterEachPump);
        var gaps = backupAfter ? 2 : 1;
        Assert.True(m.Gaps == gaps, $"{m.Gaps} gaps while the destination refused: {trace}");
        m.HealTheDestination();
        m.Settle();
        Assert.True(m.Gaps == gaps && m.Delivered == 2, $"{m.Gaps} gaps, {m.Delivered} delivered: {trace}");
    }

    /// <summary>
    /// The limit of the fix above, pinned: the gap is written to the gap log before the position that restarts where reading resumed is saved (a gap is never
    /// skipped), and what remembers until then that the gap was recorded is in memory only (DatabaseCapture._resumedFor; the stored position is unchanged).
    /// A process that ends between the two (here after the first pump, before the first save: a pod killed within the checkpoint interval, or saves that fail
    /// until it ends) leaves the start point as the stored position, and the next process records the same gap once more: a second identical row, critical
    /// line and count, nothing lost. Once the position after it is saved, no more, also over more new processes (<paramref name="newProcess"/>). Found by a
    /// review; not changed (docs/design.md, Starting without a checkpoint). This passes on the code before it: a pin, not a fix.
    /// </summary>
    [Theory]
    [InlineData(0, false)]
    [InlineData(3, false)]
    [InlineData(0, true)]
    public void A_process_that_ends_before_the_position_after_the_gap_is_saved_records_it_once_more(int preexisting, bool newProcess)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: preexisting);
        var trace = m.StartPointTruncatedWhileTheDestinationRefuses(pumps: 8, newProcess, backupAfter: false, endsBeforeTheFirstSave: true);
        Assert.True(m.Gaps == 2, $"{m.Gaps} gaps while the destination refused: {trace}");
        var (first, second) = (m.RecordedGaps[0], m.RecordedGaps[1]);
        Assert.Equal((first.Database, first.Incarnation, first.AfterCommit, first.ResumedAt, first.Continuity), (second.Database, second.Incarnation, second.AfterCommit, second.ResumedAt, second.Continuity));
        m.HealTheDestination();
        m.Settle();
        Assert.True(m.Gaps == 2 && m.Delivered == 2, $"{m.Gaps} gaps, {m.Delivered} delivered: {trace}");
    }

    /// <summary>Where reading resumed after a gap excuses only what that gap covers: a stream that goes back to its start point later (the destination lost
    /// everything, the safe position was still the start point) and finds the log beginning where it resumed has lost a change published before that gap.
    /// Found by a review of the fix above, which at first took the stored place of resuming as covering any position: T0 was neither published again nor in
    /// a gap.</summary>
    [Fact]
    public void Where_reading_resumed_after_a_gap_does_not_cover_a_change_published_before_it()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, delayed: true);
        var start = m.GapAfterAChangeThenTheDestinationLosesEverything();
        m.Settle();
        Assert.True(m.GapsAfter(start) == 1, m.GapList);
    }

    /// <summary>Found by the model: the start point of a "Latest" start is durable, and before the first read somebody else releases the log and it is
    /// truncated. The read then begins behind the changes that are gone, which must be reported.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Log_that_is_gone_before_the_first_read_is_reported(bool releasedByOthers)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 3);
        m.TruncateBeforeTheFirstRead(releasedByOthers);
        m.Settle();
        Assert.Equal(releasedByOthers, m.Gaps > 0);
    }

    /// <summary>An acknowledgement may come before the destination has the event on disk. SQL Server keeps every change for at least the release
    /// interval after its checkpoint, however many follow.</summary>
    [Fact]
    public void Log_is_released_no_sooner_than_the_release_interval()
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0);
        m.ReleaseWaits(TimeSpan.FromMilliseconds(400));
    }

    /// <summary>A transaction that cannot be decoded stops the stream. What committed before it still goes out; it and everything behind it waits,
    /// however often it is tried again and whatever is checkpointed meanwhile - and comes out once it can be decoded.</summary>
    [HegelTest(TestCases = 60)]
    public void A_transaction_that_cannot_be_decoded_holds_back_what_follows_and_nothing_else(TestCase tc)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: tc.Draw(Generators.Integers().Min(2).Max(40), "maxRowsPerRead"), maxBatch: tc.Draw(Generators.Integers().Min(1).Max(8), "maxBatchEvents"));
        m.UndecodableTransaction(tc);
        m.Settle();
    }

    /// <summary>The restart position is only where reading starts again: the commit records say where each transaction began. One that is too
    /// late (by whatever mistake) must not lose anything.</summary>
    [HegelTest(TestCases = 60)]
    public void A_restart_position_that_is_too_late_loses_nothing(TestCase tc)
    {
        using var m = new PipelineMachine(useSpool: false, preexistingRows: 0, maxRows: tc.Draw(Generators.Integers().Min(2).Max(40), "maxRowsPerRead"), maxBatch: tc.Draw(Generators.Integers().Min(1).Max(8), "maxBatchEvents"));
        m.RestartTooLate(tc);
        m.Settle();
        Assert.Equal(0, m.Gaps);
    }

    /// <summary>One database with its own log, destination and stored position (several of them share one release pass, as in the engine).</summary>
    private sealed class Tenant : IDisposable
    {
        public void Dispose() => Sink.Shutdown();
        public readonly MemoryCheckpointStore Store = new();
        public readonly FaultySink Sink = new();
        public readonly SimulatedLog Db;
        public DatabaseCapture Capture;
        private readonly EventEncoder _encoder = new(new EncoderOptions { ServerName = "test" });
        private readonly CaptureSettings _settings = new() { StartPosition = StartPosition.Earliest, MaxRowsPerRead = 40, MaxBatchEvents = 8 };
        private readonly int _id;

        public Tenant(int id)
        {
            _id = id;
            Db = new SimulatedLog(() => Sync(() => Store.LoadAsync("db", CancellationToken.None))?.LastCommitLsn ?? default);
            Db.HasPosition = () => true;
            Capture = new DatabaseCapture(id, "db", "inc1", null, StartPosition.Earliest);
        }

        public void Pump()
        {
            for (var i = 0; i < 1000 && Sync(() => Capture.PumpAsync(Db, _encoder, Sink, _settings, CancellationToken.None, Db, null)); i++) { }
        }
        /// <summary>One pass: at most one chunk read.</summary>
        public bool PumpOnce() => Sync(() => Capture.PumpAsync(Db, _encoder, Sink, _settings, CancellationToken.None, Db, null));
        public void Save() => Sync(() => CheckpointCoordinator.SaveAsync([Capture], Store, CancellationToken.None, Sink.ReceiptOf));
        public void Work() { Db.CommitNewInsert(); Pump(); Save(); }

        /// <summary>The process starts again; what CaptureEngine.CheckReceiptsAsync does before anything is sent.</summary>
        public ReceiptState Restart()
        {
            var position = Sync(() => Store.LoadAsync("db", CancellationToken.None))!;
            var state = position.Receipt is { } receipt
                ? Sync(() => Sink.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None).AsTask())["db"] : ReceiptState.Unknown;
            if (state == ReceiptState.Lost)
            {
                position = position.Rewound() ?? throw new Xunit.Sdk.XunitException("no safe position");
                Sync(() => Store.SaveAsync([position], CancellationToken.None));
            }
            Sink.NewProducer();
            Capture = new DatabaseCapture(_id, "db", "inc1", position, StartPosition.Earliest);
            return state;
        }
    }

    private sealed class StallingReleaser(Tenant a, Tenant b) : ILogReleaser
    {
        /// <summary>What happens while the next sp_repldone of database a waits.</summary>
        public Action? Stall { get; set; }
        public async Task ReleaseAsync(DatabaseRef database, Lsn beginLsn, Lsn commitLsn, CancellationToken ct)
        {
            if (database.Id != 5) { await b.Db.ReleaseAsync(database, beginLsn, commitLsn, ct); return; }
            var stall = Stall;
            Stall = null;
            if (stall is not null) await Task.Run(stall, ct);
            await a.Db.ReleaseAsync(database, beginLsn, commitLsn, ct);
        }
    }

    /// <summary>
    /// "The position that was durable at the last look is an interval old" holds only if a look is stamped with the time it happens at. A release pass
    /// stamps every look with the time the pass began, and waits for sp_repldone database by database (30 s command timeout): behind one that waits,
    /// a position that is milliseconds old is recorded as looked at when the pass began, and the next pass makes it the safe position at once.
    /// </summary>
    [Fact]
    public void A_release_that_waits_in_one_database_does_not_make_a_fresh_position_of_another_safe()
    {
        var interval = TimeSpan.FromMilliseconds(1500);
        using var a = new Tenant(5);
        using var b = new Tenant(6);
        var releaser = new StallingReleaser(a, b);
        void Pass() => Sync(() => CheckpointCoordinator.ReleaseAsync([a.Capture, b.Capture], releaser, interval, null, CancellationToken.None)); // as CaptureEngine.ReleaseAsync calls it
        void Wait() => Thread.Sleep(interval + TimeSpan.FromMilliseconds(50));
        try
        {
            a.Work(); b.Work(); Pass();
            Wait(); a.Work(); b.Work(); Pass();
            Wait(); a.Work(); b.Work(); Pass(); a.Save(); b.Save();
            Wait(); Pass(); a.Save(); b.Save();
            // the premise: both are idle, their newest position is the safe one, and a release of each is due
            Assert.Equal(a.Capture.Durable!.LastCommitLsn, a.Capture.Durable.Safe!.CommitLsn);
            Assert.Equal(b.Capture.Durable!.LastCommitLsn, b.Capture.Durable.Safe!.CommitLsn);
            Wait();

            // sp_repldone waits in database a for longer than the interval; at the end of that time a change of b is published and its position saved
            Stopwatch? durableSince = null;
            Lsn fresh = default;
            releaser.Stall = () =>
            {
                Thread.Sleep(interval + TimeSpan.FromMilliseconds(300));
                b.Sink.Sync(); // the destination has everything up to here on disk
                b.Db.CommitNewInsert();
                b.Pump();
                b.Save();
                fresh = b.Capture.Durable!.LastCommitLsn;
                durableSince = Stopwatch.StartNew();
            };
            Pass();     // a's release waits; then b is looked at, with the time at which the pass began
            Assert.NotNull(durableSince);
            Pass();     // the next tick of the timer (which is overdue)
            b.Save();   // the checkpoint loop
            var age = durableSince!.Elapsed;
            var safe = b.Capture.Durable!.Safe!.CommitLsn;
            Pass();     // releases behind it

            // the power fails before the destination's next sync
            var lost = b.Sink.LoseTail(12);
            var state = b.Restart();
            b.Pump();
            b.Save();
            var delivered = b.Sink.Stored.Select(m => m.MessageId).Distinct().Count();
            Assert.True(delivered == b.Db.Expected.Count,
                $"{b.Db.Expected.Count - delivered} committed change(s) of b are not in the destination and are not published again: the position {fresh} became the safe position ({safe}) " +
                $"{age.TotalMilliseconds:F0} ms after it was saved (release interval {interval.TotalMilliseconds:F0} ms); the destination lost {lost} message(s), the receipt was {state}, " +
                $"the stream went back to {b.Capture.Durable!.LastCommitLsn}, sp_repldone through {b.Db.ReleasedThrough}");
        }
        finally { a.Sink.Shutdown(); b.Sink.Shutdown(); }
    }

    /// <summary>
    /// Rows of a load do not move the position, so no checkpoint is saved for them, and the receipt that is stored stays that of an older message. The
    /// destination loses the end of the load; the receipt is still there; nothing says that anything was lost, and the request stays "done".
    /// </summary>
    [Fact]
    public void The_end_of_a_load_that_the_destination_lost_is_noticed_at_the_next_start()
    {
        using var t = new Tenant(5);
        try
        {
            for (var i = 0; i < 4; i++) t.Work();
            t.Sink.Sync(); // on disk
            var load = new TableSnapshot(SimulatedLog.Layout, "load1", 3);
            t.Capture.RequestSnapshot(load);
            var sw = Stopwatch.StartNew();
            while (!load.Done && sw.Elapsed < TimeSpan.FromSeconds(10)) { t.Pump(); t.Save(); }
            Assert.True(load.Done && !load.Failed, "the load ended (the engine reports its request as done)");
            t.Save();
            var acknowledged = t.Sink.ReceiptOf("db");
            var stored = Sync(() => t.Store.LoadAsync("db", CancellationToken.None))!.Receipt;
            var lost = t.Sink.LoseTail(12); // the power fails before the destination's next sync
            Assert.True(lost > 0);
            var state = t.Restart();
            Assert.True(state == ReceiptState.Lost,
                $"the destination lost {lost} acknowledged message(s) of the load (rows and its end marker); the newest acknowledged message was {acknowledged}, the receipt stored with the position " +
                $"is {stored}, and it is {state}: nothing is published or requested again");
        }
        finally { t.Sink.Shutdown(); }
    }

    /// <summary>
    /// A transaction that brings a row onto a key and takes it away again commits while every chunk of a load is read. Each reading was discarded and the
    /// chunk read again at once, without end and without a word, holding the load and every load queued behind it (a review of 40ff5e8). Now the first
    /// <see cref="TableSnapshot.MaxReadsAgain"/> readings of a chunk in a row are read again and counted, and the next one takes a shared lock on the
    /// table, which no change commits through: the load ends, and what was delivered makes the table.
    /// </summary>
    [Fact]
    public void A_load_ends_when_its_chunks_are_read_again_at_every_reading_that_does_not_lock_the_table()
    {
        using var t = new Tenant(5);
        for (var i = 0; i < 7; i++) t.Work();
        t.Db.DuringChunkRead = after => t.Db.CommitCameAndLeft(after);
        var load = new TableSnapshot(SimulatedLog.Layout, "load1", 3) { RetryDelay = TimeSpan.FromMilliseconds(1) };
        t.Capture.RequestSnapshot(load);
        var sw = Stopwatch.StartNew();
        while (!load.Done && sw.Elapsed < TimeSpan.FromSeconds(10)) { t.Pump(); t.Save(); }
        Assert.True(load.Done && !load.Failed,
            $"the load did not end in 10 s: {load.ReadsAgain} reading(s) discarded, {load.Chunks} chunk(s) acknowledged, {t.Db.LockedChunkReads} read under the table's lock, error {load.Error}");
        // 7 rows in chunks of 3: three chunks, each read three times and then under the lock
        Assert.Equal((3, 9, 3, 3), (load.Chunks, load.ReadsAgain, load.LockedReads, t.Db.LockedChunkReads));
        Assert.Equal(9, t.Capture.ChunksReadAgain);
        Assert.Contains(Notices(t.Capture), n => n.Contains("is read again", StringComparison.Ordinal) && n.Contains("load1", StringComparison.Ordinal));
        t.Db.DuringChunkRead = null;
        t.Pump();
        Assert.Equal(string.Join(",", t.Db.Committed.Select(kv => $"{kv.Key}={kv.Value}")), string.Join(",", Replica(t.Sink.Stored).Select(kv => $"{kv.Key}={kv.Value}")));
    }

    /// <summary>
    /// A chunk read under the table's lock is said in the log when it first happens in a load (once per load and table), apart from the lines about
    /// readings read again, which come at most once a minute; and a reading that fails is said the first time in a row and every tenth, with the error
    /// and whether it waited for the table's lock. Before, the only line about the lock came with the first reading discarded ("after 3 in a row a
    /// reading takes a shared lock"), its limit was per database, and a failed reading said nothing: a locked reading that waited behind a long
    /// transaction held the table's writers up at every attempt, for about half an hour, while the counters stood still (a review).
    /// </summary>
    [Fact]
    public void A_chunk_read_under_the_table_lock_and_a_reading_that_fails_are_said_in_the_log()
    {
        using var t = new Tenant(5);
        for (var i = 0; i < 7; i++) t.Work();
        t.Db.DuringChunkRead = after => t.Db.CommitCameAndLeft(after);
        var load = new TableSnapshot(SimulatedLog.Layout, "load1", 3) { RetryDelay = TimeSpan.FromMilliseconds(1) };
        t.Capture.RequestSnapshot(load);
        var (armed, notices, sw) = (false, new List<string>(), Stopwatch.StartNew());
        while (!load.Done && sw.Elapsed < TimeSpan.FromSeconds(20))
        {
            // the first locked reading cannot get the lock ten times in a row (an error of the server: the load goes on)
            if (load.LockNextRead && !armed) (t.Db.FailChunkReads, t.Db.ChunkReadFailure, armed) = (10, () => new SimulatedServerException("Lock request time out period exceeded."), true);
            t.PumpOnce(); // one reading at most, so that the first locked one is the one that fails
            t.Save();
            notices.AddRange(Notices(t.Capture));
        }
        Assert.True(load.Done && !load.Failed, $"the load did not end in 20 s: {load.Chunks} chunk(s), error {load.Error}\n{string.Join("\n", notices)}");
        var table = $"{SimulatedLog.Layout.Schema}.{SimulatedLog.Layout.Table}";
        // every chunk was read under the lock; the log says so once for the load and table
        Assert.Equal(3, load.LockedReads);
        Assert.Single(notices, n => n.Contains($"load1: a chunk of {table} is read under a shared lock on the table", StringComparison.Ordinal));
        var failed = notices.Where(n => n.Contains(" failed, ", StringComparison.Ordinal)).ToList();
        Assert.True(failed.Count == 2
            && failed[0].Contains($"reading a chunk of {table} under a shared lock on the table failed, 1 time(s) in a row: SimulatedServerException: Lock request time out period exceeded.", StringComparison.Ordinal)
            && failed[1].Contains("failed, 10 time(s) in a row", StringComparison.Ordinal) && failed[1].Contains("under the lock again", StringComparison.Ordinal), string.Join("\n", notices));
    }

    /// <summary>
    /// After a fault the capture goes back to its checkpoint and reads the pending chunk again: without the table's lock the first time. Before, the
    /// readings discarded in a row survived the fault, so every retry while the destination was down read the chunk under the table's lock, and its
    /// writers waited each time for a chunk nothing acknowledged (a review). If that reading is discarded too, the next one locks again.
    /// </summary>
    [Fact]
    public void After_a_fault_a_chunk_is_read_without_the_table_lock_before_it_takes_it_again()
    {
        using var t = new Tenant(5);
        for (var i = 0; i < 7; i++) t.Work();
        t.Db.DuringChunkRead = after => t.Db.CommitCameAndLeft(after);
        var load = new TableSnapshot(SimulatedLog.Layout, "load1", 3) { RetryDelay = TimeSpan.FromMilliseconds(1) };
        t.Capture.RequestSnapshot(load);
        var sw = Stopwatch.StartNew();
        while (!load.LockNextRead && sw.Elapsed < TimeSpan.FromSeconds(10)) t.PumpOnce();
        Assert.True(load.LockNextRead && t.Db.LockedChunkReads == 0, $"{load.ReadsAgainInARow} reading(s) discarded in a row, {t.Db.LockedChunkReads} locked");
        t.Capture.SetFault(new IOException("the destination is down"));
        Assert.Equal((false, 2), (load.LockNextRead, load.ReadsAgainInARow));
        // the transactions go on: the reading after the fault, without the lock, is discarded too, and the one after it locks
        while (!load.LockNextRead && sw.Elapsed < TimeSpan.FromSeconds(10)) t.PumpOnce();
        Assert.Equal((true, 0), (load.LockNextRead, t.Db.LockedChunkReads));
        while (t.Db.LockedChunkReads == 0 && sw.Elapsed < TimeSpan.FromSeconds(10)) t.PumpOnce();
        Assert.Equal(1, t.Db.LockedChunkReads);
    }

    private sealed class SimulatedServerException(string message) : System.Data.Common.DbException(message);

    private static List<string> Notices(DatabaseCapture capture)
    {
        var notices = new List<string>();
        while (capture.TryTakeNotice(out var notice)) notices.Add(notice);
        return notices;
    }

    /// <summary>What a consumer of the docs makes of what was delivered (first delivery of each message, in order): changes and a load's rows applied, and
    /// at the end of a load that arrived whole what it neither read nor saw changed deleted.</summary>
    private static SortedDictionary<int, int> Replica(IEnumerable<SinkMessage> stored)
    {
        var replica = new SortedDictionary<int, int>();
        var seen = new HashSet<string>();
        var loads = new Dictionary<string, (HashSet<int> Mentioned, HashSet<int> Loaded)>();
        foreach (var m in stored)
        {
            if (!seen.Add(m.MessageId)) continue;
            using var doc = JsonDocument.Parse(m.Payload);
            var root = doc.RootElement;
            var op = root.GetProperty("op").GetString();
            if (op == "h") continue;
            var load = root.GetProperty("source").TryGetProperty("snapshot", out var x) ? x.GetString() : null;
            if (op == "l")
            {
                var marker = root.GetProperty("load");
                if (marker.GetProperty("phase").GetString() == "begin") { loads[load!] = ([], []); continue; }
                if (!loads.Remove(load!, out var whole) || marker.GetProperty("rows").GetInt64() > whole.Loaded.Count) continue;
                foreach (var k in replica.Keys.Where(k => !whole.Mentioned.Contains(k)).ToList()) replica.Remove(k);
                continue;
            }
            var image = root.GetProperty(op == "d" ? "before" : "after");
            var id = image.GetProperty("id").GetInt32();
            foreach (var (_, l) in loads) l.Mentioned.Add(id);
            if (op == "d") { replica.Remove(id); continue; }
            replica[id] = image.GetProperty("v").GetInt32();
            if (op == "r" && loads.TryGetValue(load!, out var its)) its.Loaded.Add(id);
        }
        return replica;
    }

    private static T Sync<T>(Func<Task<T>> f) => LogMiner.Tests.Blocking.Run(f);
    private static void Sync(Func<Task> f) => LogMiner.Tests.Blocking.Run(f);

    private sealed record Expected(Lsn CommitLsn, int Seq, string Op, int Id, int? Before, int? After);

    /// <summary>Checkpoint store whose next save can be held open, to interleave work between "save" and "release".</summary>
    private sealed class GatedCheckpointStore : ICheckpointStore
    {
        private readonly MemoryCheckpointStore _inner = new();
        private TaskCompletionSource? _gate;   // consumed by the next save
        private TaskCompletionSource? _armed;  // what Open() releases, even after the save consumed _gate
        private TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;
        public void Arm()
        {
            _armed = _gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        public void Open() { _armed?.TrySetResult(); _gate = null; }

        public Task<Checkpoint?> LoadAsync(string database, CancellationToken ct) => _inner.LoadAsync(database, ct);

        /// <summary>First time a checkpoint was saved that claims less than the one before it.</summary>
        public string? Regression { get; private set; }
        /// <summary>The destination lost what it had acknowledged: the position goes back on purpose.</summary>
        public bool Rewinding { get; set; }
        /// <summary>The first checkpoint ever saved: where the stream's guaranteed range starts.</summary>
        public Checkpoint? First { get; private set; }
        public Checkpoint? Last { get; private set; }
        /// <summary>After every save that is not a rewind.</summary>
        public Action? Saved { get; set; }

        public async Task SaveAsync(IReadOnlyCollection<Checkpoint> checkpoints, CancellationToken ct)
        {
            var gate = _gate;
            _gate = null;
            if (gate is not null) { _entered.TrySetResult(); await gate.Task; }
            foreach (var c in checkpoints)
                if (!Rewinding && await _inner.LoadAsync(c.Database, ct) is { } before && c.LastCommitLsn < before.LastCommitLsn)
                    Regression ??= $"the durable position went back from {before.LastCommitLsn} to {c.LastCommitLsn}";
            await _inner.SaveAsync(checkpoints, ct);
            First ??= checkpoints.FirstOrDefault();
            Last = checkpoints.LastOrDefault() ?? Last;
            if (!Rewinding) Saved?.Invoke();
        }
    }

    /// <summary>A single-table database whose log the pipeline mines.</summary>
    private sealed class SimulatedLog : ILogSource, ILogReleaser, ISnapshotSource, ILogHistory
    {
        public const long UntrackedAu = 999;
        private sealed record Op(LogOperation Kind, long Au, int Id, int? Before, int? After, Lsn Previous, bool Hidden = false, Action? UndoDdl = null);
        private sealed class Txn
        {
            public required ulong Xid;
            public required Lsn Begin;
            /// <summary>The transaction's newest record (head of its backward chain).</summary>
            public required Lsn Last;
            public readonly List<Op> Ops = [];
            public readonly Stack<int> Savepoints = new();
            /// <summary>Replicated records written so far (even if later rolled back to a savepoint): with any, replication holds its log.</summary>
            public int Replicated;
            public bool HadTracked => Replicated > 0;

            public Txn Copy()
            {
                var copy = new Txn { Xid = Xid, Begin = Begin, Last = Last, Replicated = Replicated };
                copy.Ops.AddRange(Ops);
                foreach (var s in Savepoints.Reverse()) copy.Savepoints.Push(s);
                return copy;
            }
        }

        private readonly List<LogRecord> _log = [];
        private readonly Dictionary<ulong, Txn> _open = [];
        private readonly Dictionary<int, (int? Value, ulong? Lock)> _rows = []; // value null = deleted (row slot kept while locked)
        private readonly List<(Lsn Begin, Lsn Commit)> _replicatedCommits = [];
        private readonly SortedDictionary<int, int> _committed = []; // committed table state (what a locking reader sees)

        /// <summary>A physical layout of the table: id, then every column "v" ever had (all but the last are dropped).</summary>
        private sealed record Physical(long Rowset, IReadOnlyList<int> VSizes)
        {
            public TableLayout Layout { get; } = MakeLayout(Rowset, VSizes);
        }

        private readonly List<(Lsn After, Physical Version)> _versions = [(default, new Physical(100, [4]))];
        private Physical Now => _versions[^1].Version;
        private long _nextRowset = 100;
        private long Au => Now.Rowset;
        /// <summary>DDL that commits while the catalog is being read.</summary>
        public Action? DuringCatalogRead { get; set; }
        public Lsn LastDdl { get; private set; }

        public IReadOnlyDictionary<int, int> Committed => _committed;
        /// <summary>Database activity while a snapshot chunk is being read (commits land inside [L, H)); argument: the chunk's lower key bound.</summary>
        public Action<int>? DuringChunkRead { get; set; }
        private readonly Func<Lsn> _durableCommit;
        private uint _block = 1;
        private ushort _slot;
        private ulong _nextXid = 0x400;
        private int _nextId = 1, _nextValue = 1;

        /// <summary>SQL Server's log is never empty: it holds at least its active part (a checkpoint's records, say), so log_min_lsn is a record before
        /// log_end_lsn. An empty simulated log said that its oldest record was its end: a stream started over from where the log begins (the destination
        /// lost what it acknowledged before anything was read) was at the end of the log, and the next start took that for a server that went back (found
        /// with the model's random rules: a false alarm).</summary>
        public SimulatedLog(Func<Lsn> durableCommit)
        {
            _durableCommit = durableCommit;
            Append(new LogRecord { Lsn = Next(), Operation = LogOperation.Other, Context = LogContext.Null, TransactionId = 0 });
        }

        public List<Expected> Expected { get; } = [];
        public Lsn ReleasedThrough { get; private set; }
        public Lsn LogEnd => End();
        public int OpenCount => _open.Count;

        public static readonly TableLayout Layout = MakeLayout(100, [4]);

        private static TableLayout MakeLayout(long rowset, IReadOnlyList<int> vSizes)
        {
            var columns = new List<ColumnLayout>
            {
                new() { ColumnId = 1, PartitionColumnId = 1, Name = "id", Type = SqlType.Int, MaxLength = 4, MaxInRowLength = 4, LeafOffset = 4, LeafNullBit = 1, KeyOrdinal = 1 },
            };
            var offset = 8;
            for (var i = 0; i < vSizes.Count; i++)
            {
                var live = i == vSizes.Count - 1;
                columns.Add(new ColumnLayout
                {
                    ColumnId = live ? 2 : 0, PartitionColumnId = live ? 2 : 1000 + i, Name = live ? "v" : $"#{i}", Type = vSizes[i] == 8 ? SqlType.BigInt : SqlType.Int,
                    MaxLength = (short)vSizes[i], MaxInRowLength = (short)vSizes[i], LeafOffset = (short)offset, LeafNullBit = (short)(i + 2), IsNullable = true, IsDropped = !live,
                });
                offset += vSizes[i];
            }
            return new TableLayout(5, "db", 1, "dbo", "t", rowset, DataCompression.None, columns);
        }

        /// <summary>A row as the current layout stores it. Dropped columns keep junk: decoding with the wrong layout shows.</summary>
        private byte[] Row(int id, int v)
        {
            var sizes = Now.VSizes;
            var end = 8 + sizes.Sum();
            var columns = sizes.Count + 1;
            var b = new byte[end + 2 + (columns + 7) / 8];
            b[0] = 0x10;
            BitConverter.GetBytes((ushort)end).CopyTo(b, 2);
            BitConverter.GetBytes(id).CopyTo(b, 4);
            var offset = 8;
            for (var i = 0; i < sizes.Count; i++)
            {
                var value = i == sizes.Count - 1 ? v : -7777 - i;
                if (sizes[i] == 8) BitConverter.GetBytes((long)value).CopyTo(b, offset); else BitConverter.GetBytes(value).CopyTo(b, offset);
                offset += sizes[i];
            }
            BitConverter.GetBytes((ushort)columns).CopyTo(b, end);
            return b;
        }

        /// <summary>Schema modification lock: no open transaction may have touched the table.</summary>
        private bool CanAlter(Txn? self) => _open.Values.All(t => t == self || (!t.HadTracked && t.Ops.All(o => o.Au == UntrackedAu)));

        public bool DdlOp(bool rebuild)
        {
            if (!CanAlter(null)) return false;
            var t = BeginTxn();
            Alter(t, rebuild);
            Commit(t);
            return true;
        }

        /// <summary>Row changes and DDL in one transaction: every record has the layout of its own moment.</summary>
        public bool DdlTransactionOp(bool rebuildFirst, bool abort)
        {
            if (!CanAlter(null)) return false;
            var t = BeginTxn();
            Insert(t, untracked: false);
            Alter(t, rebuildFirst);
            Insert(t, untracked: false);
            Alter(t, !rebuildFirst);
            Insert(t, untracked: false);
            if (abort) Abort(t); else Commit(t);
            return true;
        }

        /// <summary>The catalog change, then the marker the engine writes for replicated tables.</summary>
        private void Alter(Txn t, bool rebuild)
        {
            var at = Log(t, LogOperation.Other);
            var next = rebuild ? new Physical(++_nextRowset, [Now.VSizes[^1]]) : new Physical(Now.Rowset, [.. Now.VSizes, Now.VSizes[^1] == 4 ? 8 : 4]);
            var count = _versions.Count;
            t.Ops.Add(new Op(LogOperation.Other, Au, 0, null, null, t.Last, Hidden: true, UndoDdl: () => _versions.RemoveRange(count, _versions.Count - count)));
            _versions.Add((at, next));
            Log(t, LogOperation.ReplCommand, LogRecordBits.Replicated);
            t.Replicated++;
            LastDdl = at;
        }

        private Lsn Log(Txn t, LogOperation operation, LogRecordBits flags = LogRecordBits.None)
        {
            t.Last = Next();
            Append(new LogRecord { Lsn = t.Last, Operation = operation, Context = LogContext.Null, TransactionId = t.Xid, Flags = flags });
            return t.Last;
        }

        private Lsn Next()
        {
            if (++_slot > 30) { _block++; _slot = 1; }
            return new Lsn(1, _block, _slot);
        }

        /// <summary>log_end_lsn: the LSN the next record will get.</summary>
        private Lsn End() => _slot + 1 > 30 ? new Lsn(1, _block + 1, 1) : new Lsn(1, _block, (ushort)(_slot + 1));

        /// <summary>The next n chunk reads fail (lock timeout, ...).</summary>
        public int FailChunkReads { get; set; }
        /// <summary>What they fail with (default a TimeoutException, which is not the server's: a load gives up after a few).</summary>
        public Func<Exception>? ChunkReadFailure { get; set; }

        /// <summary>Chunks read under the table's lock.</summary>
        public int LockedChunkReads { get; private set; }

        public async Task<SnapshotChunk> ReadChunkAsync(TableLayout table, object?[]? afterKey, int chunkSize, bool lockTable, CancellationToken ct)
        {
            await Task.Yield();
            if (FailChunkReads > 0) { FailChunkReads--; throw ChunkReadFailure?.Invoke() ?? new TimeoutException("simulated lock timeout"); }
            if (lockTable) LockedChunkReads++;
            var low = End();
            var after = afterKey is null ? int.MinValue : (int)afterKey[0]!;
            if (!lockTable) DuringChunkRead?.Invoke(after);  // commits before the rows are read (none under the table's lock: they wait for it)
            var rows = _committed.Where(kv => kv.Key > after).Take(chunkSize)
                .Select(kv => new LogMiner.Rows.RowImage(table, [kv.Key, kv.Value])).ToList();
            if (!lockTable) DuringChunkRead?.Invoke(after);  // commits after the rows were read: the chunk now holds older values
            var high = End();
            return new SnapshotChunk { Table = table, Low = low, High = high, Rows = rows, LastKey = rows.Count == 0 ? null : [rows[^1].Values[0]], Locked = lockTable };
        }

        /// <summary>A block is closed when it is full or written to disk, and what a read returns is on disk: nothing is added to a block that was read
        /// (experiments/40).</summary>
        private void Append(LogRecord r)
        {
            if (_blockClosed || _inBlock == 7) { _logBlock++; _inBlock = 0; _blockClosed = false; }
            _inBlock++;
            _logBlockOf[r.Lsn] = _logBlock;
            _log.Add(r);
        }

        /// <summary>Other activity filled or wrote the block: the next record begins another.</summary>
        public void CloseBlock() => _blockClosed = true;

        private readonly Dictionary<Lsn, int> _logBlockOf = [];
        private int _logBlock, _inBlock;
        private bool _blockClosed;

        private Txn? Pick(TestCase tc) =>
            _open.Count == 0 ? null : _open[tc.Draw(Generators.SampledFrom(_open.Keys.Order().ToList()), "txn")];

        private Txn PickOrBegin(TestCase tc) => Pick(tc) ?? BeginTxn();

        public void Begin() => BeginTxn();

        /// <summary>A small committed transaction on the captured table (sets up work that the pipeline will acknowledge).</summary>
        /// <summary>Commits an update (or delete) of the first committed, unlocked row above <paramref name="afterKey"/> - i.e. a row
        /// of the chunk being read - to land conflicting changes inside chunk reads.</summary>
        public void MutateCommittedRow(bool delete, int afterKey = int.MinValue)
        {
            var id = _rows.Where(r => r.Key > afterKey && r.Value.Value is not null && r.Value.Lock is null).Select(r => r.Key).Order().FirstOrDefault();
            if (id == 0) { CommitNewInsert(); return; }
            var t = BeginTxn();
            if (delete) DeleteRow(t, id); else UpdateRow(t, id);
            Commit(t);
        }

        public void CommitNewInsert()
        {
            var t = BeginTxn();
            Insert(t, untracked: false);
            Commit(t);
        }

        /// <summary>A transaction in which a row comes onto a key and a row leaves it later: on the first row above <paramref name="afterKey"/> (a row of
        /// the chunk being read) "d K, c K, d K, c K", deleted and inserted again twice, so the row stays with another value; without such a row "c K, d K",
        /// a row inserted and deleted again. A chunk that it commits while being read is read again, the first because its key is among the chunk's rows,
        /// the second because the simulated table's layout does not say its key is the clustered index.</summary>
        public void CommitCameAndLeft(int afterKey = int.MinValue)
        {
            var id = _rows.Where(r => r.Key > afterKey && r.Value.Value is not null && r.Value.Lock is null).Select(r => r.Key).Order().FirstOrDefault();
            var t = BeginTxn();
            if (id == 0) { Insert(t, untracked: false); DeleteRow(t, _nextId - 1); }
            else { DeleteRow(t, id); Insert(t, untracked: false, id); DeleteRow(t, id); Insert(t, untracked: false, id); }
            Commit(t);
        }

        /// <summary>A transaction that changes the captured table and undoes it before it commits (a rollback to a savepoint): replicated, and it
        /// publishes nothing.</summary>
        public void CommitWithoutAChange()
        {
            var t = BeginTxn();
            Insert(t, untracked: false);
            Undo(t, 0);
            Commit(t);
        }

        private Txn BeginTxn()
        {
            var begin = Next();
            var t = new Txn { Xid = _nextXid++, Begin = begin, Last = begin };
            Append(new LogRecord { Lsn = t.Begin, Operation = LogOperation.BeginXact, Context = LogContext.Null, TransactionId = t.Xid, Flags = LogRecordBits.None });
            _open[t.Xid] = t;
            return t;
        }

        public void InsertOp(TestCase tc) => Insert(PickOrBegin(tc), untracked: false);
        public void UntrackedOp(TestCase tc) => Insert(PickOrBegin(tc), untracked: true);
        public void UpdateOp(TestCase tc) { var t = PickOrBegin(tc); if (PickRow(tc, t) is { } id) UpdateRow(t, id); }
        public void DeleteOp(TestCase tc) { var t = PickOrBegin(tc); if (PickRow(tc, t) is { } id) DeleteRow(t, id); }

        /// <summary>A change of the captured table's rows that is not logged for replication (a statement's internal work, LOB chunks): the
        /// miner never reads it, but it does read its undo.</summary>
        public void HiddenOp(TestCase tc)
        {
            var t = PickOrBegin(tc);
            var previous = t.Last;
            t.Last = Next();
            Append(new LogRecord { Lsn = t.Last, Operation = LogOperation.ModifyRow, Context = LogContext.Clustered, TransactionId = t.Xid, AllocUnitId = Au, PartitionId = Au });
            t.Ops.Add(new Op(LogOperation.ModifyRow, Au, 0, null, null, previous, Hidden: true));
        }
        public void SavepointOp(TestCase tc) { if (Pick(tc) is { } t) t.Savepoints.Push(t.Ops.Count); }
        public void RollbackToSavepointOp(TestCase tc) { if (Pick(tc) is { } t) Undo(t, t.Savepoints.Count > 0 ? t.Savepoints.Pop() : 0); }
        public void CommitOp(TestCase tc) { if (Pick(tc) is { } t) Commit(t); }
        public void AbortOp(TestCase tc) { if (Pick(tc) is { } t) Abort(t); }

        private void Insert(Txn t, bool untracked, int? key = null)
        {
            var id = key ?? _nextId++;
            var v = _nextValue++;
            var au = untracked ? UntrackedAu : Au;
            if (!untracked) { _rows[id] = (v, t.Xid); t.Replicated++; }
            t.Ops.Add(new Op(LogOperation.InsertRows, au, id, null, v, t.Last));
            t.Last = Next();
            Append(new LogRecord { Lsn = t.Last, Operation = LogOperation.InsertRows, Context = LogContext.Clustered, TransactionId = t.Xid, AllocUnitId = au, PartitionId = au,
                Flags = untracked ? LogRecordBits.None : LogRecordBits.Replicated, RowLog0 = Row(id, v) });
        }

        private int? PickRow(TestCase tc, Txn t)
        {
            var candidates = _rows.Where(r => r.Value.Value is not null && (r.Value.Lock is null || r.Value.Lock == t.Xid)).Select(r => r.Key).Order().ToList();
            return candidates.Count == 0 ? null : tc.Draw(Generators.SampledFrom(candidates), "row");
        }

        private void UpdateRow(Txn t, int id)
        {
            var before = _rows[id].Value!.Value;
            var after = _nextValue++;
            _rows[id] = (after, t.Xid);
            t.Replicated++;
            t.Ops.Add(new Op(LogOperation.ModifyRow, Au, id, before, after, t.Last));
            t.Last = Next();
            Append(new LogRecord { Lsn = t.Last, Operation = LogOperation.ModifyRow, Context = LogContext.Clustered, TransactionId = t.Xid, AllocUnitId = Au, PartitionId = Au,
                Flags = LogRecordBits.Replicated, OffsetInRow = 0, RowLog0 = Row(id, before), RowLog1 = Row(id, after) });
        }

        private void DeleteRow(Txn t, int id)
        {
            var before = _rows[id].Value!.Value;
            _rows[id] = (null, t.Xid);
            t.Replicated++;
            t.Ops.Add(new Op(LogOperation.DeleteRows, Au, id, before, null, t.Last));
            t.Last = Next();
            Append(new LogRecord { Lsn = t.Last, Operation = LogOperation.DeleteRows, Context = LogContext.MarkAsGhost, TransactionId = t.Xid, AllocUnitId = Au, PartitionId = Au,
                Flags = LogRecordBits.Replicated, RowLog0 = Row(id, before) });
        }

        /// <summary>SQL Server undoes backwards with one compensation record per undone change; each names the record before the undone one.</summary>
        private void Undo(Txn t, int keep)
        {
            for (var i = t.Ops.Count - 1; i >= keep; i--)
            {
                var op = t.Ops[i];
                op.UndoDdl?.Invoke();
                if (op.Au != UntrackedAu && !op.Hidden)
                    _rows[op.Id] = op.Kind switch { LogOperation.InsertRows => (null, t.Xid), _ => (op.Before, t.Xid) };
                var inverse = op.Kind switch { LogOperation.InsertRows => LogOperation.DeleteRows, LogOperation.DeleteRows => LogOperation.InsertRows, _ => LogOperation.ModifyRow };
                t.Last = Next();
                Append(new LogRecord { Lsn = t.Last, Operation = inverse, Context = inverse == LogOperation.DeleteRows ? LogContext.MarkAsGhost : LogContext.Clustered,
                    TransactionId = t.Xid, AllocUnitId = op.Au, PartitionId = op.Au, Flags = LogRecordBits.Compensation, UndoneAfter = op.Previous });
            }
            t.Ops.RemoveRange(keep, t.Ops.Count - keep);
            while (t.Savepoints.Count > 0 && t.Savepoints.Peek() > keep) t.Savepoints.Pop();
        }

        private void ReleaseLocks(Txn t)
        {
            foreach (var id in _rows.Where(r => r.Value.Lock == t.Xid).Select(r => r.Key).ToList())
            {
                if (_rows[id].Value is null) _rows.Remove(id); else _rows[id] = (_rows[id].Value, null);
            }
        }

        private void Commit(Txn t)
        {
            var tracked = t.Ops.Where(o => o.Au != UntrackedAu && !o.Hidden).ToList();
            var lsn = Next();
            Append(new LogRecord { Lsn = lsn, Operation = LogOperation.CommitXact, Context = LogContext.Null, TransactionId = t.Xid, TransactionBegin = t.Begin,
                Flags = t.HadTracked ? LogRecordBits.Replicated : LogRecordBits.None, EndTime = DateTime.UnixEpoch.AddMilliseconds(++_commits), ReplicatedRecords = t.Replicated });
            for (var i = 0; i < tracked.Count; i++)
            {
                var o = tracked[i];
                Expected.Add(new Expected(lsn, i, o.Kind switch { LogOperation.InsertRows => "c", LogOperation.DeleteRows => "d", _ => "u" }, o.Id, o.Before, o.After));
            }
            if (t.HadTracked) _replicatedCommits.Add((t.Begin, lsn));
            foreach (var o in tracked)
                if (o.Kind == LogOperation.DeleteRows) _committed.Remove(o.Id); else _committed[o.Id] = o.After!.Value;
            ReleaseLocks(t);
            _open.Remove(t.Xid);
        }

        private void Abort(Txn t)
        {
            Undo(t, 0);
            Append(new LogRecord { Lsn = Next(), Operation = LogOperation.AbortXact, Context = LogContext.Null, TransactionId = t.Xid, Flags = LogRecordBits.None });
            ReleaseLocks(t);
            _open.Remove(t.Xid);
        }

        /// <summary>Log backup: drop everything older than what active transactions and undistributed replicated transactions need.</summary>
        public void Truncate()
        {
            if (_log.Count == 0) return;
            var min = _log[^1].Lsn; // the active portion always holds the end of the log
            foreach (var t in _open.Values) if (t.Begin < min) min = t.Begin;
            foreach (var (begin, commit) in _replicatedCommits)
                if (commit > ReleasedThrough && begin < min && !(ForgetsLongTransactions && commit > _replicatedCommits.First(c => c.Commit > ReleasedThrough).Commit)) min = begin;
            _log.RemoveAll(r => r.Lsn < min);
            // before the stream's first durable position nothing is promised: what is gone by then was never in its range
            if (!HasPosition()) foreach (var (begin, commit) in _replicatedCommits) if (begin < min) GoneBeforeStart.Add(commit);
        }

        private static bool PassesServerFilter(LogRecord r) =>
            (r.Flags & (LogRecordBits.Replicated | LogRecordBits.Compensation)) != 0 || r.Operation is LogOperation.CommitXact or LogOperation.AbortXact;

        /// <summary>Called when a read begins.</summary>
        public Action? OnRead { get; set; }

        public async IAsyncEnumerable<LogRecord> ReadAsync(DatabaseRef database, Lsn? start, int maxRows, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct, bool settled = false)
        {
            OnRead?.Invoke();
            await Task.Yield();
            var snapshot = _log.ToList();
            _blockClosed = true;
            (LastReadReachedEnd, LastReadThrough) = (snapshot.Count == 0, default);
            if (snapshot.Count == 0) yield break;
            // like the engine source: behind a settled position the beginning of its log block may be missing
            if (settled && start is { } s && s < snapshot[0].Lsn && _logBlockOf[s] == _logBlockOf[snapshot[0].Lsn]) { Cover("settled-in-block"); start = null; }
            if (start is { } wanted && wanted < snapshot[0].Lsn) { Cover(_logBlockOf[wanted] == _logBlockOf[snapshot[0].Lsn] ? "refused-in-block" : "truncated-before-read"); throw new LogTruncatedException(wanted, snapshot[0].Lsn); }
            if (start is { } beyond && beyond >= End()) { Cover("refused-beyond-the-end"); throw new LogWentBackException($"error 50004: the log ends at {End()}, before {beyond} which was read earlier"); }
            var from = start ?? snapshot[0].Lsn;
            if (!snapshot.Any(r => r.Lsn == from)) throw new InvalidOperationException($"error 9005: LSN {from} is not in the log");
            var n = 0;
            foreach (var r in snapshot)
            {
                if (r.Lsn < from || (r.Lsn != from && !PassesServerFilter(r))) continue;
                if (n++ >= maxRows) yield break;
                LastReadThrough = r.Lsn;
                // the record a read starts at always comes, as a marker if it is nothing else (so the beginning of the log is known from the first row on)
                yield return PassesServerFilter(r) ? r : new LogRecord { Lsn = r.Lsn, Operation = LogOperation.Other, Context = LogContext.Null, TransactionId = r.TransactionId };
            }
            LastReadReachedEnd = true;
        }

        /// <summary>The last read returned everything the log had when it began, and this was the last record it returned.</summary>
        public bool LastReadReachedEnd { get; private set; }
        public Lsn LastReadThrough { get; private set; }

        /// <summary>The catalog as of now, and (like the engine source) layouts as of every LSN from <paramref name="from"/> on - and not before.</summary>
        public Task VerifyAsync(DatabaseRef database, CancellationToken ct) => Task.CompletedTask;

        /// <summary>Runs at the start of a catalog read (once), and may fail it.</summary>
        public Action? BeforeCatalogRead { get; set; }
        /// <summary>Until then no layout is known for rows written from here on.</summary>
        public Lsn? UndecodableFrom { get; set; }

        public async Task<DatabaseSchema> LoadSchemaAsync(DatabaseRef database, Lsn? from, IReadOnlySet<long> unresolvedRowsets, CancellationToken ct)
        {
            await Task.Yield();
            var before = BeforeCatalogRead;
            BeforeCatalogRead = null;
            before?.Invoke();
            var asOf = new Lsn(1, End().Block, 1); // like log_end_lsn: the start of the last block
            var versions = _versions.ToList();
            var covers = from ?? default;
            var changed = versions.Where(v => v.After > covers).ToList();
            var first = versions.Last(v => v.After <= covers);
            var boundaries = changed.Prepend((After: default(Lsn), first.Version)).ToList();
            if (UndecodableFrom is { } bad)
            {
                var known = boundaries.Select(b => new LayoutVersion(b.After, b.Version.Layout)).Where(v => v.After < bad).Append(new LayoutVersion(bad, (TableLayout?)null)).ToList();
                return new DatabaseSchema(database.Id, database.Name, [versions[^1].Version.Layout], asOf, history: new LayoutHistory(covers, versions.Select(v => v.Version.Rowset).Distinct().ToDictionary(r => r, _ => (IReadOnlyList<LayoutVersion>)known)));
            }
            var history = changed.Count == 0 ? [] : boundaries.Select(b => b.Version.Rowset).Distinct().ToDictionary(r => r,
                r => (IReadOnlyList<LayoutVersion>)boundaries.Select(b => new LayoutVersion(b.After, b.Version.Rowset == r ? b.Version.Layout : null)).ToList());
            DuringCatalogRead?.Invoke();
            return new DatabaseSchema(database.Id, database.Name, [versions[^1].Version.Layout], asOf, history: new LayoutHistory(covers, history));
        }

        /// <summary>An open transaction that changed the captured table; returns how to end it.</summary>
        public Action<bool> LongTransaction()
        {
            var t = BeginTxn();
            Insert(t, untracked: false);
            return commit => { if (_open.ContainsKey(t.Xid)) { if (commit) { Insert(t, untracked: false); Commit(t); } else Abort(t); } };
        }

        /// <summary>The engine keeps only what the bookmark's own transaction needs, not what later transactions need (worse than documented).</summary>
        public bool ForgetsLongTransactions { get; set; }

        public Lsn LastLsn => _log.Count == 0 ? default : _log[^1].Lsn;
        /// <summary>log_min_lsn: the record the log begins with (empty: the one it will begin with).</summary>
        public Lsn Oldest => _log.Count == 0 ? End() : _log[0].Lsn;
        public IReadOnlyList<Lsn> Records => _log.Select(r => r.Lsn).ToList();
        public Lsn LastReplicatedCommitNot(Func<Lsn, bool> excluded) => _replicatedCommits.LastOrDefault(c => !excluded(c.Commit)).Commit;

        public Lsn LastReplicatedCommit => _replicatedCommits.Count == 0 ? default : _replicatedCommits[^1].Commit;

        /// <summary>The replicated commit before <paramref name="commit"/> (zero: none).</summary>
        public Lsn ReplicatedCommitBefore(Lsn commit) => _replicatedCommits.LastOrDefault(c => c.Commit < commit).Commit;
        public void NewTransaction(int rows, bool ddl)
        {
            var t = BeginTxn();
            for (var i = 0; i < rows; i++) Insert(t, untracked: false);
            if (ddl && CanAlter(t)) { Alter(t, rebuild: false); Insert(t, untracked: false); }
            Commit(t);
        }
        /// <summary>A replicated transaction of which nothing is left.</summary>
        public void UndoneTransaction()
        {
            var t = BeginTxn();
            Insert(t, untracked: false);
            Undo(t, 0);
            Commit(t);
        }

        public Func<bool> HasPosition { get; set; } = () => false;
        public HashSet<Lsn> GoneBeforeStart { get; } = [];

        private Lsn? OldestUnreleased()
        {
            Lsn? oldest = null;
            foreach (var (begin, commit) in _replicatedCommits) if (commit > ReleasedThrough && (oldest is null || begin < oldest)) oldest = begin;
            return oldest;
        }

        /// <summary>DBCC OPENTRAN's REPL_NONDIST_OLD_LSN: where the oldest replicated transaction that is not released began (null: none).</summary>
        public Lsn? OldestUnreleasedBegin => OldestUnreleased();

        public Task<(Lsn Oldest, Lsn End)> BoundsAsync(DatabaseRef database, CancellationToken ct) => Task.FromResult((Oldest, End()));

        public Task<LoggedCommit?> CommitAtAsync(DatabaseRef database, Lsn position, CancellationToken ct) =>
            Task.FromResult(_log.FirstOrDefault(r => r.Lsn == position) is { Operation: LogOperation.CommitXact } r ? new LoggedCommit(r.Lsn, r.TransactionId, r.TransactionBegin, r.EndTime) : null);

        public Task<LogRange> RangeAsync(DatabaseRef database, Lsn after, Lsn through, CancellationToken ct) =>
            Task.FromResult(new LogRange(_log.FirstOrDefault(r => r.Lsn > after && r.Lsn < through && r.Operation == LogOperation.CommitXact && (r.Flags & LogRecordBits.Replicated) != 0)?.Lsn,
                _log.Any(r => r.Lsn == through)));

        private int _commits;

        /// <summary>Everything the server's disks hold: the log, the rows, open transactions, the replication state. Not the ids, values and the clock: the
        /// changes written after a restore are other rows at other times, at the positions of what was written after the backup.</summary>
        public object Snapshot() => new Disks(
            [.. _log], _open.ToDictionary(t => t.Key, t => t.Value.Copy()), new(_rows), [.. _replicatedCommits], new(_committed), [.. _versions], _nextRowset, _block, _slot, _nextXid,
            new(_logBlockOf), _logBlock, _inBlock, _blockClosed, [.. Expected], ReleasedThrough, LastDdl, [.. GoneBeforeStart]);

        /// <summary>The server comes back from <paramref name="snapshot"/>: a whole-VM restore. Nothing in it says so.</summary>
        public void Restore(object snapshot)
        {
            var d = (Disks)snapshot;
            _log.Clear(); _log.AddRange(d.Log);
            _open.Clear(); foreach (var (xid, t) in d.Open) _open[xid] = t.Copy();
            _rows.Clear(); foreach (var (k, v) in d.Rows) _rows[k] = v;
            _replicatedCommits.Clear(); _replicatedCommits.AddRange(d.ReplicatedCommits);
            _committed.Clear(); foreach (var (k, v) in d.Committed) _committed[k] = v;
            _versions.Clear(); _versions.AddRange(d.Versions);
            (_nextRowset, _block, _slot, _nextXid) = (d.NextRowset, d.Block, d.Slot, d.NextXid);
            _logBlockOf.Clear(); foreach (var (k, v) in d.LogBlockOf) _logBlockOf[k] = v;
            (_logBlock, _inBlock, _blockClosed) = (d.LogBlock, d.InBlock, d.BlockClosed);
            Expected.Clear(); Expected.AddRange(d.Expected);
            (ReleasedThrough, LastDdl) = (d.ReleasedThrough, d.LastDdl);
            GoneBeforeStart.Clear(); GoneBeforeStart.UnionWith(d.GoneBeforeStart);
        }

        private sealed record Disks(List<LogRecord> Log, Dictionary<ulong, Txn> Open, Dictionary<int, (int? Value, ulong? Lock)> Rows, List<(Lsn Begin, Lsn Commit)> ReplicatedCommits,
            SortedDictionary<int, int> Committed, List<(Lsn After, Physical Version)> Versions, long NextRowset, uint Block, ushort Slot, ulong NextXid, Dictionary<Lsn, int> LogBlockOf,
            int LogBlock, int InBlock, bool BlockClosed, List<Expected> Expected, Lsn ReleasedThrough, Lsn LastDdl, List<Lsn> GoneBeforeStart);

        /// <summary>What the engine source does: is the held-back transaction still unreleased?</summary>
        public Task<(LogContinuity Continuity, string Detail)> CheckContinuityAsync(DatabaseRef database, Checkpoint position, CancellationToken ct)
        {
            if (!position.Held || position.LastBeginLsn.IsZero) return Task.FromResult((LogContinuity.Unknown, "not held"));
            var intact = OldestUnreleased() is { } oldest && oldest <= position.LastBeginLsn;
            if (intact) Cover("resumed-after-truncation");
            return Task.FromResult(intact ? (LogContinuity.Intact, "held") : (LogContinuity.Broken, "released by someone else"));
        }

        /// <summary>Somebody else marks everything as distributed (sp_repldone @reset = 1, a CDC capture job, CDC disabled).</summary>
        public void ForeignRelease()
        {
            if (_replicatedCommits.Count == 0) return;
            ReleasedThrough = _replicatedCommits[^1].Commit;
            ForeignReleases++;
        }

        public int ForeignReleases { get; private set; }

        /// <summary>Activity on tables that are not captured (moves the end of the log).</summary>
        public void UntrackedTransaction()
        {
            var t = BeginTxn();
            for (var i = 0; i < 12; i++) Insert(t, untracked: true);
            Commit(t);
        }

        public Lsn BeginOf(Lsn commit) => _replicatedCommits.First(c => c.Commit == commit).Begin;

        /// <summary>First sp_repldone call beyond the durable checkpoint (recorded, because the coordinator deliberately
        /// swallows release errors - an assertion thrown here would never reach the test).</summary>
        public string? ReleaseViolation { get; private set; }

        /// <summary>The first sp_repldone that SQL Server refuses: beyond what is released, at a record that is no commit ("The specified LSN
        /// {00000038:00000150:0002} for repldone log scan is not a replicated commit record", measured on the lab with the position written back to read a
        /// transaction again from its beginning). A commit behind what is released is a no-op (experiments/08); one that is not replicated is taken here
        /// (not measured; nothing the miner releases is one). At or beyond the end of the log, error 9003 (measured on lmlab2, at log_end_lsn, two slots,
        /// 4,000 blocks and three VLFs beyond it: "The log scan number (56:232:1) passed to log scan in database '...' is not valid. This error may indicate
        /// data corruption ...", and nothing released).</summary>
        public string? ReleaseRefused { get; private set; }

        public Task ReleaseAsync(DatabaseRef database, Lsn beginLsn, Lsn commitLsn, CancellationToken ct)
        {
            var durable = _durableCommit();
            if (commitLsn > durable) ReleaseViolation ??= $"sp_repldone({commitLsn}) beyond the durable checkpoint {durable}";
            if (commitLsn >= End())
            {
                ReleaseRefused ??= $"sp_repldone({beginLsn}, {commitLsn}) refused: the log ends at {End()} (released through {ReleasedThrough})";
                return Task.FromException(new InvalidOperationException($"The log scan number {commitLsn} passed to log scan in database '{database.Name}' is not valid (error 9003)."));
            }
            if (commitLsn > ReleasedThrough && !_replicatedCommits.Any(c => c.Commit == commitLsn) && !(_log.Count > 0 && commitLsn < _log[0].Lsn)
                && !_log.Any(r => r.Lsn == commitLsn && r.Operation == LogOperation.CommitXact))
            {
                ReleaseRefused ??= $"sp_repldone({beginLsn}, {commitLsn}) refused: no commit there (released through {ReleasedThrough})";
                return Task.FromException(new InvalidOperationException($"The specified LSN {commitLsn} for repldone log scan is not a replicated commit record."));
            }
            if (commitLsn > ReleasedThrough) ReleasedThrough = commitLsn;
            return Task.CompletedTask;
        }
    }

    private sealed class PipelineMachine : IDisposable
    {
        private readonly GatedCheckpointStore _store = new();
        private readonly FaultySink _remote = new();
        private readonly EventEncoder _encoder = new(new EncoderOptions { ServerName = "test" });
        private readonly CaptureSettings _settings;
        private readonly bool _useSpool;
        private readonly string _spoolDir = Path.Combine(Path.GetTempPath(), "lm-pipe-" + Guid.NewGuid().ToString("N"));
        private readonly SimulatedLog _db;
        private SpoolSink? _spool;
        private DatabaseCapture _capture;

        private readonly StartPosition _start;
        private int _snapshotCount;
        /// <summary>Every load requested, for the coverage of the ones read again.</summary>
        private readonly List<TableSnapshot> _loadsMade = [];
        private string? _lastFault;

        private readonly int _finalFailures;

        // With a release interval (the engine's way) the clock is the model's; without one everything that is behind a durable position is released at once.
        private static readonly TimeSpan Interval = TimeSpan.FromSeconds(10);
        private readonly bool _delayed;
        private DateTimeOffset _now = DateTimeOffset.UnixEpoch + TimeSpan.FromDays(1);

        public PipelineMachine(bool useSpool, int preexistingRows, int finalFailures = 0, int maxRows = 7, int maxBatch = 3, bool delayed = false, int heartbeats = 0,
                               bool spoolDelivered = false, bool latestUnknownEnd = false, bool switchSpool = false)
        {
            _switchSpool = switchSpool && useSpool;
            _delayed = delayed; // with a spool too: the destination loses what it acknowledged behind it (while it acknowledges on delivery, below)
            _heartbeats = heartbeats;
            var (interval, clock) = heartbeats switch { 1 => (TimeSpan.FromTicks(1), TimeProvider.System), 2 => (Interval, (TimeProvider)new ModelClock(this)), _ => (TimeSpan.Zero, TimeProvider.System) };
            _settings = new() { StartPosition = StartPosition.Earliest, MaxRowsPerRead = maxRows, MaxBatchEvents = maxBatch, HeartbeatInterval = interval, Time = clock };
            _remote.OnHeartbeat = CheckHeartbeat;
            _spoolDelivered = spoolDelivered;
            _latestUnknownEnd = latestUnknownEnd;
            _finalFailures = finalFailures;
            _useSpool = useSpool;
            _db = new SimulatedLog(() => Sync(() => _store.LoadAsync("db", CancellationToken.None))?.LastCommitLsn ?? default);
            _db.HasPosition = () => _store.First is not null;
            // a position saved while the spool acknowledged on its own disk has no receipt of the destination's, until one is saved on delivery
            _store.Saved = () => _withoutReceipt = _useSpool && !_spoolDelivered;
            _db.OnRead = () =>
            {
                if (_heartbeats != 2) return;
                _readBeganAt = HeartbeatNow;
                _readTime += TimeSpan.FromMilliseconds(1);
            };
            for (var i = 0; i < preexistingRows; i++) _db.CommitNewInsert();   // history committed before capture starts
            _start = preexistingRows > 0 ? StartPosition.Latest : StartPosition.Earliest;
            if (_start == StartPosition.Latest) Cover("latest-start");
            _capture = NewCapture();
            _recorder = new AckRecorder(() => Sink, () => _capture, messages => _handedOverEarly ??= _store.First is null ? $"{messages.Count} message(s) handed over before any position was durable" : null);
            if (useSpool) OpenSpool();
        }

        private ISink Sink => _useSpool ? _spool! : _remote;

        private DatabaseCapture NewCapture()
        {
            var position = Sync(() => _store.LoadAsync("db", CancellationToken.None));
            var loadAgain = false;
            // what the engine does first (CaptureEngine.TakeOverAsync). The server never goes back here (crashes, power failures, truncations, foreign
            // releases, a destination that loses what it had): it must never be taken for one that did
            if (position is not null)
            {
                var positions = new Dictionary<string, Checkpoint>(StringComparer.Ordinal) { ["db"] = position };
                var (went, notChecked, _) = Sync(() => Reconciliation.ReconcileAsync(positions, new Dictionary<string, DatabaseRef>(StringComparer.Ordinal) { ["db"] = new(5, "db", "inc1") }, Sink,
                    cp => _encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), _db, _store, new GapRecorder(this), GapPolicy.Resync, CancellationToken.None));
                Assert.True(went.Count == 0 && notChecked.Count == 0, $"a restart was taken for a server that went back: {string.Join("; ", went.Select(w => w.Why))}{string.Join("; ", notChecked.Select(n => n.Error.ToString()))}");
                Cover("compared-on-restart");
            }
            // what the engine does before anything is sent (CaptureEngine.CheckReceiptsAsync)
            // through the sink, as the engine asks: a spool drops what it holds of a database whose receipt is lost, and answers with what the destination holds.
            // What it holds and has not delivered is read before it is asked: its forwarder passes over what it dropped at once, which a read after the answer
            // raced (the fixed case below then found "not lost while the spool held" now and then)
            var undelivered = _useSpool && _spool is { } spool && spool.DeliveredSeq < spool.LastSeq; // none yet in the constructor
            if (position?.Receipt is { } receipt && Sync(() => Sink.VerifyAsync(new Dictionary<string, string> { ["db"] = receipt }, CancellationToken.None).AsTask())["db"] == ReceiptState.Lost)
            {
                if (_useSpool) Cover((_lostWithUndelivered |= undelivered) ? "lost-receipt(spool, records not delivered)" : "lost-receipt(spool)");
                // how far back the destination went: its newest change of the stream
                var held = Sync(() => Sink.NewestChangesAsync(new Dictionary<string, StreamQuery> { ["db"] = _encoder.QueryOf("db", position.Incarnation, position.Receipt, position.LastCommitLsn) with { Lost = true } }, CancellationToken.None).AsTask());
                var decision = Reconciliation.AfterLoss(position, held.TryGetValue("db", out var holding), holding);
                if (decision is { Gap: { } extent, Position: not null })
                {
                    // the destination cannot tell how much it lost (the model's always can: a change that is not this source's, a transaction that cannot be found)
                    Assert.True(_powerFailures > 0, "a receipt is lost although the destination lost nothing");
                    Sync(() => new GapRecorder(this).RecordAsync(new CaptureGap("db", position.Incarnation, default, decision.Position!.RestartLsn, LogContinuity.Unknown, extent, DateTimeOffset.UtcNow), true, CancellationToken.None));
                }
                if (decision.Position is { } earlier)
                {
                    if (earlier.LastCommitLsn == position.LastCommitLsn && earlier.RestartLsn == position.RestartLsn) Cover("position-stands");
                    else if (earlier.Held || earlier.LastCommitLsn == position.Safe?.CommitLsn)
                    {
                        Cover("rewound-to-safe");
                        // what it goes back to is still held by SQL Server, unless somebody else released it
                        Assert.True(!earlier.Held || _db.ForeignReleases > 0 || _db.ReleasedThrough < earlier.LastCommitLsn, $"going back to {earlier.LastCommitLsn}, but {_db.ReleasedThrough} is released");
                    }
                    else Cover(position.Safe is null ? "rewound-to-newest-held" : "rewound-beyond-safe");
                    position = earlier;
                }
                else
                {
                    // Nothing was looked at yet (a load's markers were acknowledged before any log was read, say): everything SQL Server still holds is
                    // published again from its oldest record, and what began before that record is a gap of unknown extent.
                    Cover("lost-before-safe");
                    Assert.True(_powerFailures > 0, "a receipt is lost although the destination lost nothing"); // no gap invented
                    var oldest = _db.Oldest;
                    Sync(() => new GapRecorder(this).RecordAsync(new CaptureGap("db", position.Incarnation, default, oldest, LogContinuity.Unknown,
                        "the destination lost what it had acknowledged before there was a position to go back to", DateTimeOffset.UtcNow), true, CancellationToken.None));
                    position = position.StartingOver(oldest);
                }
                loadAgain = _snapshotCount > 0; // the loads that had ended shortly before are requested again (SnapshotRequests.RequestAgainAsync)
                _store.Rewinding = true;
                Sync(() => _store.SaveAsync([position], CancellationToken.None));
                _store.Rewinding = false;
            }
            if (position is null && _start == StartPosition.Latest && _latestUnknownEnd) Cover("latest-silent-catch-up");
            // where SQL Server holds the log from, as the engine asks it without a position (CaptureEngine.ResolveStartAsync): for Earliest its oldest unreleased
            // transaction, or the end of the log; for Latest the end
            var holdFrom = _start == StartPosition.Earliest ? _db.OldestUnreleasedBegin ?? _db.LogEnd : _latestUnknownEnd ? default : _db.LogEnd;
            // what an Earliest start promises, as the model knows it (not from the engine's start point): every transaction that is not released
            if (position is null && _store.First is null) _releasedBeforeTheStart = _db.ReleasedThrough;
            var capture = new DatabaseCapture(5, "db", "inc1", position, _start, holdFrom);
            if (loadAgain) capture.RequestSnapshot(NewSnapshot($"again{++_snapshotCount}", 3));
            return capture;
        }

        private readonly bool _latestUnknownEnd, _switchSpool;
        /// <summary>What was released when the Earliest start without a position that saved the first position was made: the rest is promised.</summary>
        private Lsn _releasedBeforeTheStart;
        private bool _spoolDelivered; // changed at restarts, with _switchSpool
        private readonly int _heartbeats;

        /// <summary>The spool's AckOn is changed at a restart (a clean one, or a crash), with whatever it holds. Records a run with AckOn=Spooled acknowledged
        /// because they were on its disk stay and are delivered; until they are, no heartbeat may say that the destination has them.</summary>
        [Rule]
        public void SpoolModeChanges(TestCase tc)
        {
            if (!_switchSpool) return;
            Cover(_spoolDelivered ? "spool-delivered-to-spooled" : "spool-spooled-to-delivered");
            if (tc.Draw(Generators.Booleans(), "crashed")) Sync(() => _spool!.SimulateCrashAsync());
            else Sync(async () => await _spool!.DisposeAsync());
            _spoolDelivered = !_spoolDelivered;
            OpenSpool();
            _remote.NewProducer();
            _capture = NewCapture();
        }

        /// <summary>AckOn=Spooled while the destination is down: changes are acknowledged from the spool's disk, and the position moves past them. AckOn is
        /// changed to Delivered at a restart, with them still in the spool: the stream catches up at once, and a heartbeat must wait until they are delivered.</summary>
        public void SwitchToDeliveredWithABacklog()
        {
            SaveTheStartPoint();
            _remote.Paused = true;
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            for (var i = 0; i < 20 && PumpOnce(); i++) { }
            Flush();
            Assert.Equal(_db.LastReplicatedCommit, _capture.AcknowledgedCommit); // on the spool's disk only
            Sync(async () => await _spool!.DisposeAsync());
            _spoolDelivered = true;
            OpenSpool();
            _remote.NewProducer();
            _capture = NewCapture();
            for (var i = 0; i < 3; i++) { PumpOnce(); Flush(); }
            Assert.True(_capture.HeartbeatsSent == 0 && _capture.HeartbeatError?.Contains("still holds", StringComparison.Ordinal) == true, $"{_capture.HeartbeatsSent} sent, {_capture.HeartbeatError}");
            _remote.Paused = false;
            var sw = Stopwatch.StartNew();
            while (_spool!.DeliveredSeq < _spool.LastSeq && sw.Elapsed < TimeSpan.FromSeconds(10)) Thread.Sleep(5);
            for (var i = 0; i < 200 && _capture.HeartbeatsSent == 0; i++) { PumpOnce(); Thread.Sleep(5); }
            Assert.True(_capture.HeartbeatsSent > 0, "no heartbeat once the spool had delivered what it held");
        }

        /// <summary>AckOn=Delivered: changes delivered, acknowledged and synced, with a receipt saved. Then AckOn=Spooled while the destination is down: more
        /// changes acknowledged on the spool's disk, the position past them with the receipt it had. The destination is restored from a backup that has its
        /// first change only, and AckOn is back at Delivered at the restart, the spool still holding what the Spooled run acknowledged.</summary>
        public void DestinationRestoredWhileTheSpoolHoldsWhatASpooledRunLeft(bool truncated)
        {
            SaveTheStartPoint();
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            for (var i = 0; i < 20 && PumpOnce(); i++) { }
            for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            Assert.NotNull(_store.Last?.Receipt);
            Sync(async () => await _spool!.DisposeAsync());
            _spoolDelivered = false;
            _remote.Paused = true;
            OpenSpool();
            _remote.NewProducer();
            _capture = NewCapture();
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            for (var i = 0; i < 20 && PumpOnce(); i++) { }
            Flush();
            Assert.Equal(_db.LastReplicatedCommit, _capture.AcknowledgedCommit); // on the spool's disk only
            if (truncated)
            {
                // release intervals pass (what is behind the safe position is released), and the log is backed up: what was released is gone from it
                for (var look = 0; look < 2; look++) { _now += Interval; Flush(); }
                var released = _db.ReleasedThrough;
                _db.UntrackedTransaction();
                _db.Truncate();
                Assert.False(released.IsZero, "nothing was released before the backup of the log");
            }
            Assert.True(_remote.LoseBeyondSync(_remote.Stored.Count - 1) > 0);
            _powerFailures++;
            Sync(async () => await _spool!.DisposeAsync());
            // what the Spooled run handed over again after the restore went with it: stored once the destination is up, it would be behind its new end
            // before the take-over asked (a restored destination that a Spooled run forwards to is not covered, docs/design.md)
            Assert.Equal(0, _remote.Pending);
            _spoolDelivered = true;
            _remote.Paused = false;
            OpenSpool(TimeSpan.FromMinutes(5)); // the service's hold: only the take-over's check of the receipts ends it, however long it takes to come
            _remote.NewProducer();
            _capture = NewCapture();
            Assert.True(_lostWithUndelivered, "the receipt was not lost while the spool held what the Spooled run left");
        }

        private bool _lostWithUndelivered;

        /// <summary>The model's time: what the release interval is waited for with, and (heartbeats once per interval) when one is due. The heartbeats' clock
        /// goes on by a millisecond in every read, so that a heartbeat stamped later than when its read began says another read_at.</summary>
        private sealed class ModelClock(PipelineMachine m) : TimeProvider
        {
            public override DateTimeOffset GetUtcNow() => m.HeartbeatNow;
            public override long GetTimestamp() => m.HeartbeatNow.UtcTicks;
            public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        }

        private TimeSpan _readTime; // what the reads added to the heartbeats' clock
        private DateTimeOffset HeartbeatNow => _now + _readTime;
        private DateTimeOffset? _readBeganAt; // by the heartbeats' clock, of the read before (with it, mode 2)

        /// <summary>The changes each capture saw acknowledged, between it and its sink.</summary>
        private readonly AckRecorder _recorder;

        /// <summary>The first thing a heartbeat said that is not true (thrown at the next step: inside the sink it would count as a failed heartbeat).</summary>
        private string? _heartbeatLie;
        private (DatabaseCapture Capture, DateTimeOffset At)? _lastHeartbeat;

        /// <summary>
        /// When a heartbeat is handed over: the read before it reached the end of the log and ended at the record it names; a "Latest" start had its start
        /// point durable; it does not go through a spool that acknowledges on its own disk; every committed change up to that record that is to be published
        /// at all (not in a recorded gap, not before the stream began) was acknowledged before it; its last commit is that of a change acknowledged before it;
        /// once per interval at most. It is on a key no change has, and the one before it is answered: the pump does not wait for it, so a sink that orders by
        /// key alone would otherwise fail the changes behind one that fails. Its read_at is when the read before it began (with the model's clock, where a
        /// later stamp differs), and its last_commit_lsn the newest change at or before its lsn that this capture saw acknowledged: not an older one.
        /// </summary>
        private void CheckHeartbeat(SinkMessage m)
        {
            Cover(_useSpool ? "heartbeat(spool)" : "heartbeat");
            using var doc = JsonDocument.Parse(m.Payload);
            var root = doc.RootElement;
            var through = Lsn.Parse(root.GetProperty("source").GetProperty("lsn").GetString()!);
            var last = root.GetProperty("heartbeat").GetProperty("last_commit_lsn") is { ValueKind: JsonValueKind.String } l ? Lsn.Parse(l.GetString()!) : (Lsn?)null;
            var readAt = DateTimeOffset.Parse(root.GetProperty("heartbeat").GetProperty("read_at").GetString()!, System.Globalization.CultureInfo.InvariantCulture);
            string? Lie()
            {
                if (_heartbeats == 2 && readAt != _readBeganAt) return $"the heartbeat's read_at is {readAt:O}, but the read before it began at {_readBeganAt:O}";
                var newest = _recorder.Newest(_capture, through);
                if ((last ?? default) != newest)
                    return $"the heartbeat's last_commit_lsn is {(last?.ToString() ?? "null")}, but the newest change at or before {through} this capture saw acknowledged is {(newest.IsZero ? "none" : newest.ToString())}";
                if (root.GetProperty("op").GetString() != "h") return "a heartbeat whose op is not h";
                if (m.Key == "db") return "a heartbeat on its database's changes' key: one that fails would fail the changes sent after it";
                if (_remote.UnansweredHeartbeats(m.Key) > 0) return "a heartbeat while the one before it is unanswered";
                if (_useSpool && !_spoolDelivered) return "a heartbeat through a spool that acknowledges what is on its own disk";
                if (!_db.LastReadReachedEnd || _db.LastReadThrough != through)
                    return $"a heartbeat says the log was read through {through}, but the read before it {(_db.LastReadReachedEnd ? $"ended at {_db.LastReadThrough}" : "did not reach the end of the log")}";
                if (_store.First is null) return "a heartbeat before the start point was durable";
                var acknowledged = new HashSet<(Lsn Commit, int Seq)>();
                foreach (var a in _remote.Acknowledged)
                {
                    using var change = JsonDocument.Parse(a.Payload);
                    if (change.RootElement.GetProperty("op").GetString() is not ("c" or "u" or "d")) continue;
                    var src = change.RootElement.GetProperty("source");
                    acknowledged.Add((Lsn.Parse(src.GetProperty("commit_lsn").GetString()!), src.GetProperty("seq").GetInt32()));
                }
                // what the start point promises: for Earliest every transaction that was not released when it was made
                var since = _start == StartPosition.Latest ? _store.First!.LastCommitLsn : _releasedBeforeTheStart;
                foreach (var e in _db.Expected)
                    if (e.CommitLsn <= through && e.CommitLsn > since && !InGap(e.CommitLsn) && !_db.GoneBeforeStart.Contains(e.CommitLsn) && !acknowledged.Contains((e.CommitLsn, e.Seq)))
                        return $"a heartbeat says the log was read through {through} and everything up to there is acknowledged, but {e} is not";
                if (last is { } commit && !acknowledged.Any(a => a.Commit == commit))
                    return $"the heartbeat's last_commit_lsn {commit} is not the commit of a change the destination acknowledged";
                if (_heartbeats == 2 && _lastHeartbeat is { } previous && ReferenceEquals(previous.Capture, _capture) && HeartbeatNow - previous.At < Interval)
                    return $"two heartbeats {(HeartbeatNow - previous.At).TotalSeconds} s apart, the interval is {Interval.TotalSeconds} s";
                return null;
            }
            _heartbeatLie ??= Lie();
            _lastHeartbeat = (_capture, HeartbeatNow);
        }

        /// <summary>
        /// Between a capture and its sink: the changes each capture saw acknowledged. It waits for this sink's acknowledgements, so what it knows is here
        /// before it goes on; changes (not rows of a load), as the capture counts them for last_commit_lsn.
        /// </summary>
        private sealed class AckRecorder(Func<ISink> inner, Func<DatabaseCapture> current, Action<IReadOnlyList<SinkMessage>> handingOver) : ISink
        {
            private readonly Lock _gate = new();
            private readonly List<(DatabaseCapture Capture, Lsn Commit)> _acknowledged = [];
            public string Name => "recorder";
            public SinkHealth Health => inner().Health;
            public long MaxPayloadBytes => inner().MaxPayloadBytes;
            // what is asked of the destination is the destination's to answer (ISink's defaults would say "cannot tell", and nothing would show it)
            public string? ReceiptOf(string database) => inner().ReceiptOf(database);
            public ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct) => inner().VerifyAsync(receipts, ct);
            public ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct) => inner().NewestChangesAsync(streams, ct);
            public ValueTask<IReadOnlyDictionary<string, string>> AuditAsync(IReadOnlyCollection<string> databases, CancellationToken ct) => inner().AuditAsync(databases, ct);
            public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
            public async ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
            {
                var capture = current();
                handingOver(messages);
                var acknowledged = await inner().SendAsync(messages, ct);
                return RecordAsync(acknowledged, capture, messages);
            }
            private async Task RecordAsync(Task acknowledged, DatabaseCapture capture, IReadOnlyList<SinkMessage> messages)
            {
                await acknowledged;
                lock (_gate)
                    foreach (var m in messages.Where(m => m.Kind == SinkMessageKind.Change))
                    {
                        using var doc = JsonDocument.Parse(m.Payload);
                        if (doc.RootElement.GetProperty("op").GetString() is "c" or "u" or "d")
                            _acknowledged.Add((capture, Lsn.Parse(doc.RootElement.GetProperty("source").GetProperty("commit_lsn").GetString()!)));
                    }
            }
            /// <summary>The commit of the newest change at or before <paramref name="through"/> that the capture saw acknowledged (zero: none).</summary>
            public Lsn Newest(DatabaseCapture capture, Lsn through)
            {
                lock (_gate) return _acknowledged.Where(a => ReferenceEquals(a.Capture, capture) && a.Commit <= through).Select(a => a.Commit).DefaultIfEmpty().Max();
            }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        [Rule]
        public void HeartbeatsFail(TestCase tc)
        {
            if (_heartbeats == 0) return;
            for (var n = tc.Draw(Generators.Integers().Min(1).Max(3), "heartbeatFailures"); n > 0; n--)
                _remote.ScriptHeartbeats([tc.Draw(Generators.SampledFrom(new[] { SinkOutcome.FailWithoutStore, SinkOutcome.FailAfterStore, SinkOutcome.Throw, SinkOutcome.Unanswered }), "heartbeatOutcome")]);
            Cover("heartbeats-fail");
        }

        [Invariant]
        public void Heartbeats_say_the_truth(TestCase tc) => Assert.True(_heartbeatLie is null, _heartbeatLie);

        /// <summary>The receipt of a position names the newest change, never a heartbeat: a JetStream roll-up removes heartbeats, and the audit would then
        /// stop every release.</summary>
        [Invariant]
        public void A_heartbeat_is_never_a_receipt(TestCase tc)
        {
            foreach (var receipt in new[] { _remote.ReceiptOf("db"), _store.Last?.Receipt })
                Assert.False(receipt?.Contains(":hb:", StringComparison.Ordinal) == true, $"the receipt {receipt} is a heartbeat's");
        }

        /// <summary>Time passes: longer than the destination takes to have everything on disk.</summary>
        [Rule(Weight = 2)]
        public void TimePasses(TestCase tc)
        {
            _remote.Sync();
            _now += Interval;
        }

        /// <summary>The destination is restored from an older backup: it loses what it had on disk, too, also what was acknowledged before the safe position (whose
        /// log may have been released since). Optionally the log is backed up first, so that what is released is gone from it. Then the miner starts again.</summary>
        [Rule]
        public void DestinationRestoredFromAnOlderBackup(TestCase tc)
        {
            if (!Losing || _remote.Stored.Count == 0) return;
            // time passes first: the destination syncs, and two looks move the safe position on to what was acknowledged (and release what is behind it)
            for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            if (tc.Draw(Generators.Booleans(), "log backup first")) { _db.UntrackedTransaction(); _db.Truncate(); }
            var safe = _store.Last?.Safe?.CommitLsn;
            var before = FirstDeliveries();
            // the backup is of a moment before: it holds a prefix of what was stored; with a safe position, one from before the first change beyond it (so
            // that the newest change it holds is not newer than the safe position, whose log may be released and truncated)
            var stored = _remote.Stored;
            var upTo = stored.Count - 1;
            if (safe is { IsZero: false } older)
                for (var i = 0; i < stored.Count; i++)
                    if (stored[i].Position is { } p && SqlServerPosition.TryRead(p, out var commit, out _) && commit > older) { upTo = Math.Min(upTo, i); break; }
            if (_remote.LoseBeyondSync(stored.Count - tc.Draw(Generators.Integers().Min(0).Max(upTo), "kept by the backup")) == 0) return;
            _powerFailures++;
            if (safe is { } s && before.Any(d => d.Commit <= s && !FirstDeliveries().Any(x => x.Commit == d.Commit && x.Seq == d.Seq))) Cover("destination-lost-before-safe");
            Crash(tc);
        }

        /// <summary>Power failure of the host everything runs on: the destination comes back without (some of) what it has not synced, the miner with its
        /// durable position, which may be behind that.</summary>
        [Rule]
        public void PowerFailure(TestCase tc)
        {
            if (!Losing) return;
            var flush = tc.Draw(Generators.Booleans(), "a checkpoint just before");
            if (flush) Flush();
            if (_remote.LoseTail(tc.Draw(Generators.Integers().Min(0).Max(12), "lost")) > 0) { Cover("power-failure-with-loss"); _powerFailures++; }
            Crash(tc);
        }

        /// <summary>The destination may lose what it acknowledged: with a release interval, and behind a spool only while it acknowledges on delivery. With
        /// AckOn=Spooled positions keep no receipt of the destination's (an earlier one at most), so a destination that loses what it acknowledged then is not
        /// noticed (not modelled; docs/design.md).</summary>
        private bool Losing => _delayed && (!_useSpool || _spoolDelivered) && !_withoutReceipt;

        /// <summary>
        /// The stored position was saved while the spool acknowledged on its own disk (AckOn=Spooled): it has no receipt of the destination's, also after a
        /// switch to Delivered until a position is saved on delivery, so what the destination loses meanwhile is not noticed (not covered, docs/design.md).
        /// Found with the model's random rules in a longer run (800 cases; ReproduceFailure
        /// "AXicfY5LCgAgCERH2kTQon3RZdp2/+uUST/IENHhjTIVABEBrjeyDCuDAbMhynYFwlULJBEvZOeinMbfTwV5liuqOSJPbwMo2gIM"): a change acknowledged by a Spooled run and
        /// saved, a switch to Delivered, then the destination restored from a backup without it before anything new was acknowledged: never delivered, no gap
        /// (the same on the code before this step). Losing went by the spool's mode only.
        /// </summary>
        private bool _withoutReceipt;

        private void OpenSpool(TimeSpan? hold = null)
        {
            _spool = new SpoolSink(_remote, new SpoolOptions
            {
                Directory = _spoolDir, AckOn = _spoolDelivered ? SpoolAck.Delivered : SpoolAck.Spooled, SegmentBytes = 4096, ForwardBatchMessages = 3, LiveQueueMessages = 4,
                CursorFlushInterval = TimeSpan.FromMilliseconds(5), RetryMin = TimeSpan.FromMilliseconds(1), RetryMax = TimeSpan.FromMilliseconds(5),
                HoldAtStart = hold ?? TimeSpan.FromSeconds(3), // the service holds for 5 minutes; the take-over comes at once here
            });
            Sync(() => _spool.StartAsync(CancellationToken.None));
        }

        [Rule(Weight = 2)] public void BeginTransaction(TestCase tc) => _db.Begin();
        [Rule(Weight = 5)] public void InsertRow(TestCase tc) => _db.InsertOp(tc);
        [Rule(Weight = 1)] public void UntrackedTableWrite(TestCase tc) => _db.UntrackedOp(tc);
        [Rule(Weight = 2)] public void UpdateRow(TestCase tc) => _db.UpdateOp(tc);
        [Rule(Weight = 1)] public void DeleteRow(TestCase tc) => _db.DeleteOp(tc);
        [Rule(Weight = 1)] public void Savepoint(TestCase tc) => _db.SavepointOp(tc);
        [Rule(Weight = 1)] public void RollbackToSavepoint(TestCase tc) => _db.RollbackToSavepointOp(tc);
        [Rule(Weight = 4)] public void CommitTransaction(TestCase tc) => _db.CommitOp(tc);
        [Rule(Weight = 1)] public void AbortTransaction(TestCase tc) => _db.AbortOp(tc);
        [Rule(Weight = 1)] public void HiddenChange(TestCase tc) { _db.HiddenOp(tc); Cover("hidden-change"); }

        [Rule(Weight = 2)]
        public void Ddl(TestCase tc) { if (_db.DdlOp(tc.Draw(Generators.Booleans(), "rebuild"))) Cover("ddl"); }

        [Rule(Weight = 1)]
        public void DdlInTransaction(TestCase tc)
        {
            var abort = tc.Draw(Generators.Booleans(), "abort");
            if (_db.DdlTransactionOp(tc.Draw(Generators.Booleans(), "rebuildFirst"), abort)) Cover(abort ? "ddl-rolled-back" : "ddl-in-transaction");
        }

        /// <summary>DDL (and row changes right after it) commits between the catalog read and its use, once.</summary>
        [Rule]
        public void ArmDdlDuringCatalogRead(TestCase tc)
        {
            var rebuild = tc.Draw(Generators.Booleans(), "rebuild");
            _db.DuringCatalogRead = () =>
            {
                _db.DuringCatalogRead = null;
                if (!_db.DdlOp(rebuild)) return;
                Cover("ddl-during-catalog-read");
                _db.CommitNewInsert();
            };
        }

        /// <summary>Preparing a committed transaction takes a catalog read. A checkpoint is taken at that very moment; then the read fails, or the
        /// process dies: the transaction is neither open nor published, and must not be lost between the two.</summary>
        [Rule(Weight = 2)]
        public void CheckpointWhilePreparing(TestCase tc)
        {
            var fails = tc.Draw(Generators.Booleans(), "catalogReadFails");
            var dies = tc.Draw(Generators.Booleans(), "processDies");
            if (!_db.DdlTransactionOp(tc.Draw(Generators.Booleans(), "rebuildFirst"), abort: false)) return;
            for (var i = 0; i < 200 && _capture.LastLsn < _db.LastReplicatedCommit; i++)
            {
                var preparing = false;
                _db.BeforeCatalogRead = () =>
                {
                    preparing = _capture.LastLsn >= _db.LastReplicatedCommit;
                    Flush();
                    Cover("checkpoint-while-preparing");
                    if (!preparing || !(fails || dies)) return;
                    Cover(dies ? "crash-while-preparing" : "fault-while-preparing");
                    throw new TimeoutException("simulated catalog lock");
                };
                var faultsBefore = _capture.ConsecutiveFaults;
                var more = PumpOnce();
                if (preparing && dies) { Flush(); Crash(tc); }
                if (preparing || (!more && _capture.ConsecutiveFaults == faultsBefore) || _capture.HoldingForBaseline) break;
            }
            _db.BeforeCatalogRead = null;
        }

        [Rule]
        public void NothingLeftOfATransaction(TestCase tc) { _db.UndoneTransaction(); Cover("nothing-left-of-it"); }

        public void UndecodableTransaction(TestCase tc)
        {
            SaveTheStartPoint();
            for (var n = tc.Draw(Generators.Integers().Min(0).Max(3), "committedAndDelivered"); n > 0; n--) _db.CommitNewInsert();
            while (PumpOnce()) { }
            Flush();
            var good = tc.Draw(Generators.Integers().Min(0).Max(4), "committedBefore");
            for (var i = 0; i < good; i++) _db.NewTransaction(tc.Draw(Generators.Integers().Min(1).Max(4), "rows"), ddl: false);
            var lastGood = _db.Expected.Count == 0 ? default : _db.Expected.Max(e => e.CommitLsn);
            _db.UndecodableFrom = _db.LastLsn;
            _capture = NewCapture(); // the layouts are loaded again
            for (var n = tc.Draw(Generators.Integers().Min(1).Max(4), "undecodable"); n > 0; n--) _db.NewTransaction(tc.Draw(Generators.Integers().Min(1).Max(4), "rows"), ddl: tc.Draw(Generators.Booleans(), "ddl"));
            _expectUndecodable = true;
            for (var attempts = tc.Draw(Generators.Integers().Min(1).Max(8), "attempts"); attempts > 0; attempts--)
            {
                if (tc.Draw(Generators.Booleans(), "checkpointWhilePreparing")) _db.BeforeCatalogRead = Flush;
                PumpOnce();
                if (tc.Draw(Generators.Booleans(), "checkpoint")) Flush();
                if (tc.Draw(Generators.Integers().Min(0).Max(3), "crash") == 0) Crash(tc);
                var delivered = FirstDeliveries();
                Assert.True(delivered.All(d => d.Commit <= lastGood), "something behind the undecodable transaction was delivered");
                Assert.True(_store.Last is not { } cp || cp.LastCommitLsn <= Lsn.Max(lastGood, _store.First!.LastCommitLsn), "the durable position passed the undecodable transaction"); // the start point names none
            }
            for (var i = 0; i < 200 && FirstDeliveries().Count < _db.Expected.Count(e => e.CommitLsn <= lastGood); i++) PumpOnce();
            Assert.Equal(_db.Expected.Where(e => e.CommitLsn <= lastGood).Select(e => e.Id), FirstDeliveries().Select(d => d.Id)); // not withheld
            _db.UndecodableFrom = null;
            _db.BeforeCatalogRead = null;
            _expectUndecodable = false;
        }

        private bool _expectUndecodable;

        public void RestartTooLate(TestCase tc)
        {
            SaveTheStartPoint();
            // one that was open when the position was saved: reading again from the last commit does not reach back to its beginning, only its commit
            // says what is missing
            var open = tc.Draw(Generators.Booleans(), "open at the checkpoint") ? _db.LongTransaction() : null;
            for (var n = tc.Draw(Generators.Integers().Min(1).Max(3), "delivered"); n > 0; n--) _db.CommitNewInsert();
            while (PumpOnce()) { }
            Flush();
            open?.Invoke(true);
            for (var n = tc.Draw(Generators.Integers().Min(1).Max(4), "transactions"); n > 0; n--) _db.NewTransaction(tc.Draw(Generators.Integers().Min(1).Max(5), "rows"), ddl: tc.Draw(Generators.Booleans(), "ddl"));
            var end = _db.LongTransaction();
            _db.CommitNewInsert();
            end(true);
            var cp = _store.Last!;
            var late = tc.Draw(Generators.SampledFrom(_db.Records.Where(l => l > cp.RestartLsn).ToList()), "restartAt");
            Sync(() => _store.SaveAsync([cp with { RestartLsn = late }], CancellationToken.None));
            _capture = NewCapture();
        }

        /// <summary>A pump lands while a checkpoint save is in flight: acknowledgements advance between the save and the release.</summary>
        [Rule]
        public void CheckpointWhilePumping(TestCase tc)
        {
            _db.CommitNewInsert();
            PumpOnce();                      // something acknowledged that is not checkpointed yet
            _store.Arm();
            var flush = Task.Run(FlushAsync);
            var entered = Sync(() => Task.WhenAny(_store.Entered, flush)) == _store.Entered;
            _db.CommitNewInsert();
            PumpOnce();                      // acknowledgements advance while the save is in flight
            _store.Open();
            try { Sync(() => flush); }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException) { }
            if (entered) Cover("checkpoint-while-pumping");
        }

        [Rule(Weight = 4)]
        public void Pump(TestCase tc) => PumpOnce();

        private (DatabaseCapture? Capture, long Failures) _heartbeatFailuresSeen;

        private bool PumpOnce()
        {
            Cover("pump");
            // what became of a heartbeat is counted when it comes, after the pump that sent it
            var failures = _capture.HeartbeatFailures;
            if (failures > (ReferenceEquals(_heartbeatFailuresSeen.Capture, _capture) ? _heartbeatFailuresSeen.Failures : 0)) Cover("heartbeat-failed, stream on");
            _heartbeatFailuresSeen = (_capture, failures);
            if (_remote.UnansweredHeartbeats("db/_heartbeat") > 0) Cover("pump-while-a-heartbeat-is-unanswered");
            try
            {
                var capture = _capture;
                var pump = Task.Run(() => capture.PumpAsync(_db, _encoder, _recorder, _settings, CancellationToken.None, _db, new GapRecorder(this)));
                // nothing a pump waits for may be something nobody answers: a heartbeat that never gets an answer must not hold up the database's changes
                if (!Sync(() => LogMiner.Tests.Waits.EndsWithinAsync(pump, TimeSpan.FromSeconds(20))))
                    throw new Xunit.Sdk.XunitException("a pump has waited 20 s for something nobody answers (a heartbeat?)");
                return Sync(() => pump);
            }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
            {
                Cover("pump-fault:" + ex.GetType().Name);
                _lastFault = ex.Message;
                Assert.False(ex.ToString().Contains(FaultySink.HeartbeatRefused, StringComparison.Ordinal), $"a heartbeat that failed faulted the stream: {ex}");
                // every layout is derivable in this model: needing a rewind to find one is a defect even if the retry succeeds
                Assert.False(ex is CatalogHistoryException or UndecodableChangeException && !_expectUndecodable, $"{ex.GetType().Name}: {ex.Message}");
                _capture.SetFault(ex);
                return true;
            }
        }

        [Rule(Weight = 2)]
        public void Checkpoint(TestCase tc) => Flush();

        private Task FlushAsync() => CheckpointCoordinator.FlushAsync([_capture], _store, _db, _delayed ? Interval : TimeSpan.Zero, null, CancellationToken.None, Sink.ReceiptOf, _now); // the sink's, as the engine's (a spool with AckOn=Spooled gives none)
        private void Flush() => Sync(FlushAsync);

        [Rule]
        public void LogBackup(TestCase tc) => _db.Truncate();

        /// <summary>Other tables are busy and the log is backed up while the miner does not read: its position may be truncated, harmlessly.</summary>
        [Rule]
        public void UntrackedActivityAndLogBackup(TestCase tc) { _db.UntrackedTransaction(); _db.Truncate(); }

        [Rule]
        public void ForeignRelease(TestCase tc)
        {
            if (tc.Draw(Generators.Integers().Min(0).Max(2), "rarely") != 0) return;
            if (tc.Draw(Generators.Booleans(), "afterMoreChanges")) _db.CommitNewInsert();
            _db.ForeignRelease();
            Cover("foreign-release");
            if (tc.Draw(Generators.Booleans(), "truncate")) { _db.UntrackedTransaction(); _db.Truncate(); }
        }

        /// <summary>The durable position lies at a long transaction that is rolled back while the miner is down; the log is then truncated up
        /// to the held-back transaction. The position is gone, but nothing is missing.</summary>
        [Rule]
        public void PositionTruncatedHarmlessly(TestCase tc)
        {
            var end = _db.LongTransaction();
            for (var i = 0; i < 2; i++) { _db.CommitNewInsert(); PumpOnce(); Flush(); }
            Crash(tc);
            end(tc.Draw(Generators.Booleans(), "longTransactionCommits"));
            _db.UntrackedTransaction();
            // also against an engine that would not keep the long transaction's beginning: it must be reported, never published in part
            _db.ForgetsLongTransactions = tc.Draw(Generators.Integers().Min(0).Max(3), "engineForgets") == 0;
            if (_db.ForgetsLongTransactions) Cover("engine-forgets");
            _db.Truncate();
            _db.ForgetsLongTransactions = false;
            if (tc.Draw(Generators.Booleans(), "moreChanges")) _db.CommitNewInsert();
        }

        /// <summary>The log comes to begin inside the block the position is in: nothing is missing when the block was read to its end, and captured
        /// changes may be when it was not. (Found by a review.)</summary>
        [Rule]
        public void LogStartInTheBlockOfThePosition(TestCase tc)
        {
            var sw = Stopwatch.StartNew();
            while (PumpOnce() && sw.Elapsed < TimeSpan.FromMilliseconds(200)) { }
            _db.CloseBlock();
            _db.CommitNewInsert();
            if (tc.Draw(Generators.Booleans(), "moreInTheBlock")) _db.CommitNewInsert();
            _db.Begin(); // seven records: one block, the last of them keeps the log
            for (var i = tc.Draw(Generators.Integers().Min(1).Max(3), "reads"); i > 0; i--) PumpOnce();
            Flush();
            if (tc.Draw(Generators.Booleans(), "crash")) Crash(tc);
            _db.ForeignRelease();
            _db.Truncate();
        }

        /// <summary>Transactions commit before the first position is saved (somebody else releases the first one, <paramref name="releasedFirst"/>), and
        /// the process ends: the next one starts without a position.</summary>
        public void CommittedBeforeAnythingWasSaved(bool releasedFirst)
        {
            _db.CommitNewInsert();
            if (releasedFirst) _db.ForeignRelease();
            _db.CommitNewInsert();
            Crash(null!);
        }

        /// <summary>What the engine does within its first checkpoint interval: the start point is saved (nothing is published before), and publishing begins.</summary>
        public void SaveTheStartPoint()
        {
            for (var i = 0; i < 3 && _store.First is null; i++) { PumpOnce(); Flush(); }
            Assert.NotNull(_store.First);
        }

        /// <summary>An insert is published (and acknowledged) before a position that has it is saved; its row is deleted, then the stream faults (<paramref
        /// name="how"/> 0: the sink fails; 2: it stores half a batch) or the process ends (1). The log is backed up, released by someone else first or not.</summary>
        public void PublishedBeforeAPositionWasSaved(int how, bool releasedByOthers)
        {
            SaveTheStartPoint();
            _db.CommitNewInsert();
            PumpOnce();
            Assert.True(_capture.AcknowledgedCommit == _db.LastReplicatedCommit && (_store.Last?.LastCommitLsn ?? default) < _db.LastReplicatedCommit,
                $"the premise: acknowledged, not saved: acknowledged {_capture.AcknowledgedCommit}, saved {_store.Last?.LastCommitLsn}");
            _db.MutateCommittedRow(delete: true);
            var delete = _db.LastReplicatedCommit;
            if (how == 0) { _remote.Script([SinkOutcome.Throw]); _db.CommitNewInsert(); PumpOnce(); }
            if (how == 1) Crash(null!);
            if (how == 2) { _remote.Script([SinkOutcome.FailHalfStored]); _db.CommitNewInsert(); PumpOnce(); }
            Assert.True(how == 1 || _capture.State == CaptureState.Faulted, "the premise: the stream faulted");
            if (releasedByOthers) _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            Assert.True(_db.Oldest > _db.BeginOf(delete) == releasedByOthers, $"the premise: the delete is gone from the log (or not): the log begins at {_db.Oldest}");
        }

        /// <summary>The start point is durable; an insert, then somebody else releases the log and it is backed up beyond the start point; two inserts follow,
        /// and the destination refuses <paramref name="pumps"/> sends, a checkpoint after each pump (<paramref name="newProcess"/>: halfway the process ends).
        /// Returns the gaps counted after each pump.</summary>
        /// <param name="endsBeforeTheFirstSave">The process ends after the first pump (which records the gap) and before its save: a new one goes on.</param>
        public string StartPointTruncatedWhileTheDestinationRefuses(int pumps, bool newProcess, bool backupAfter, bool saveAfterEachPump = true, bool endsBeforeTheFirstSave = false)
        {
            SaveTheStartPoint();
            var start = _store.Last!;
            _db.CommitNewInsert();
            _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            Assert.True(_db.Oldest > new Lsn(start.LastCommitLsn.Vlf, start.LastCommitLsn.Block, (ushort)(start.LastCommitLsn.Slot + 1)), $"the premise: the log begins after the start point {start.LastCommitLsn}: at {_db.Oldest}");
            for (var i = 0; i < 4; i++) _db.UntrackedTransaction(); // more than one read: a reset reads from where the log begins again
            _db.CommitNewInsert();
            _db.CommitNewInsert();
            for (var i = 0; i < 4; i++) _db.UntrackedTransaction();
            _remote.Script(Enumerable.Repeat(SinkOutcome.Throw, pumps));
            var trace = new System.Text.StringBuilder();
            for (var i = 0; i < pumps; i++)
            {
                if (newProcess && i == pumps / 2) Crash(null!);
                if (endsBeforeTheFirstSave && i == 1) Crash(null!);
                if (backupAfter && i == 3) { _db.UntrackedTransaction(); _db.Truncate(); } // an ordinary log backup after the gap
                PumpOnce();
                if ((saveAfterEachPump || i % 2 == 1) && !(endsBeforeTheFirstSave && i == 0)) Flush(); // or after every second: the pump that faults comes before the save
                trace.Append(System.Globalization.CultureInfo.InvariantCulture, $"{_gaps.Count} ");
            }
            return trace.Append(System.Globalization.CultureInfo.InvariantCulture, $"(saved: {_store.Last?.Serialize()})").ToString();
        }

        public void HealTheDestination() => _remote.Heal();

        /// <summary>The start point is durable and a change T0 is published and saved, the safe position still the start point; somebody else releases the log,
        /// it is backed up beyond T0, and a fault reads again from the position: a gap after T0, and the stream goes on. Then the destination loses everything
        /// it had (T0 with it) and a new process goes back to the safe position, the start point, with where reading resumed after the gap.</summary>
        public Lsn GapAfterAChangeThenTheDestinationLosesEverything()
        {
            SaveTheStartPoint();
            var start = _store.Last!;
            _db.CommitNewInsert();
            var t0 = _db.LastReplicatedCommit;
            PumpOnce();
            Flush();
            Assert.True(_store.Last is { } p && p.LastCommitLsn == t0 && p.Safe?.CommitLsn == start.LastCommitLsn, $"the premise: T0 saved, the start point safe: {_store.Last?.Serialize()}");
            _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            Assert.True(_db.Oldest > t0, $"the premise: T0 is gone from the log, which begins at {_db.Oldest}");
            _remote.Script([SinkOutcome.Throw]);
            _db.CommitNewInsert();
            while (PumpOnce()) { }
            Flush();
            // (recorded twice: the fault came before where reading resumed was saved, and the position's restart point is gone; read from the code, the same
            // before this work, which changed only what a start point does)
            Assert.True(_gaps.Count > 0 && _gaps.All(g => g.AfterCommit == t0) && _store.Last is { ResumedInGap: true } q && q.LastCommitLsn > t0,
                $"the premise: a gap after T0, a position beyond it: {string.Join(" | ", _gaps)}; {_store.Last?.Serialize()}");
            Assert.True(_remote.LoseTail(_remote.Stored.Count) > 0);
            _powerFailures++;
            Crash(null!);
            Assert.True(_store.Last is { RestartLsn.IsZero: true } back && back.LastCommitLsn == start.LastCommitLsn, $"the premise: back to the start point: {_store.Last?.Serialize()}");
            return start.LastCommitLsn;
        }

        /// <summary>Gaps recorded after this commit.</summary>
        public int GapsAfter(Lsn commit) => _gaps.Count(g => g.AfterCommit == commit);
        public string GapList => string.Join(" | ", _gaps);

        public void FaultWhileACheckpointIsSaved()
        {
            _db.CommitNewInsert();
            PumpOnce();
            Flush();
            _db.CommitNewInsert();
            PumpOnce();                      // acknowledged, not checkpointed yet
            _store.Arm();
            var flush = Task.Run(FlushAsync);
            Sync(() => _store.Entered);
            _remote.Script([SinkOutcome.FailWithoutStore]);
            _db.CommitNewInsert();
            PumpOnce();                      // faults and rewinds to the first checkpoint
            _store.Open();
            Sync(() => flush);               // the second one is durable
            Flush();
        }

        /// <summary>A Latest start point is durable (it names no transaction: the record before the end of the log); a change is acknowledged, and while its
        /// position is being saved <paramref name="more"/> are, each in a batch of its own: the transaction acknowledged before the newest is then the one being
        /// saved (one) or beyond it (two). Returns that position's commit.</summary>
        public Lsn AcknowledgedWhileAPositionAfterOneWithoutATransactionIsSaved(int more)
        {
            Flush(); // the start point is durable
            Assert.True(_store.Last is { LastBeginLsn.IsZero: true, LastCommitLsn.IsZero: false }, $"the premise: the durable position names no transaction: {_store.Last}");
            _db.CommitNewInsert();
            while (PumpOnce()) { }
            var saving = _capture.AcknowledgedCommit;
            _store.Arm();
            var flush = Task.Run(FlushAsync);
            Sync(() => _store.Entered);
            for (var i = 0; i < more; i++) { _db.CommitNewInsert(); while (PumpOnce()) { } }
            var acknowledged = _capture.AcknowledgedCommit;
            _store.Open();
            Sync(() => flush);
            var before = _db.ReplicatedCommitBefore(acknowledged);
            Assert.True(_store.Last!.LastCommitLsn == saving && acknowledged > before && (more == 1 ? before == saving : before > saving),
                $"the premise: {saving} was saved while {more} more were acknowledged, up to {acknowledged}");
            return saving;
        }

        public Lsn ReleasedThrough => _db.ReleasedThrough;

        /// <summary>Two changes published, saved and looked at twice; the miner stops (a takeover, a restart) while six more are written; the next run catches
        /// up and saves that in one checkpoint; nothing more is written.</summary>
        public void QuietAfterACatchUpSavedInOneCheckpoint()
        {
            for (var i = 0; i < 2; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            var before = _store.Last!.LastCommitLsn;
            for (var i = 0; i < 6; i++) _db.CommitNewInsert();
            _remote.NewProducer();
            _capture = NewCapture();
            while (PumpOnce()) { }
            Assert.Equal(_db.LastReplicatedCommit, _capture.AcknowledgedCommit); // the premise: caught up, nothing saved yet
            Assert.Equal(before, _store.Last!.LastCommitLsn);
            Flush();
            Assert.True(_store.Last!.LastCommitLsn == _db.LastReplicatedCommit && _db.ReplicatedCommitBefore(_db.LastReplicatedCommit) > before,
                $"the premise: the catch-up saved in one checkpoint, beyond {before}: {_store.Last}");
        }

        public int PhantomsFound { get; private set; }

        /// <summary>Two transactions and the beginning of a third in one block: the first is read, the second is not, and the third is what the log begins
        /// with from then on.</summary>
        public void GoneFromTheBlockOfThePosition()
        {
            SaveTheStartPoint();
            _db.CommitNewInsert();
            var first = _db.LastReplicatedCommit;
            _db.CommitNewInsert();
            _db.Begin();
            PumpOnce();
            Flush();
            Assert.Equal(first, _capture.Durable!.RestartLsn); // the premise
            Assert.False(_capture.Durable.Settled);
            _db.ForeignRelease();
            _db.Truncate();
            _capture = NewCapture();
        }

        /// <summary>The power fails right after a look: what was looked at then is not stored yet.</summary>
        public void PowerFailsRightAfterALook(int looksBefore)
        {
            for (var i = 0; i < looksBefore; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                _remote.Sync();
                _now += Interval;
                Flush();
            }
            _db.CommitNewInsert();
            PumpOnce();
            _now += Interval;
            Flush(); // saved, then looked at
            Assert.Equal(1, _remote.LoseTail(1));
            _powerFailures++;
            _capture = NewCapture();
        }

        /// <summary>Six changes, each looked at twice (so the safe position moves on and what is behind it is released), then the destination is restored to
        /// a backup that has the first two only. <paramref name="truncated"/>: the log was backed up after the releases.</summary>
        public void LostMoreThanTheSafeWindow(bool truncated)
        {
            for (var i = 0; i < 6; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            var safe = _store.Last!.Safe!.CommitLsn;
            Assert.True(_db.ReleasedThrough >= _db.Expected[2].CommitLsn && safe > _db.Expected[2].CommitLsn, $"released through {_db.ReleasedThrough}, safe {safe}"); // the premise
            if (truncated) { _db.UntrackedTransaction(); _db.Truncate(); Assert.True(_db.Oldest > _db.BeginOf(_db.Expected[1].CommitLsn), $"the log begins at {_db.Oldest}"); }
            Assert.Equal(4, _remote.LoseBeyondSync(4));
            _powerFailures++;
            _capture = NewCapture();
        }

        /// <summary>The same, the backup keeping four of the six changes; and before anything new is acknowledged, the destination is restored from an older
        /// backup still, which keeps two.</summary>
        public void LostMoreThanTheSafeWindowTwice()
        {
            for (var i = 0; i < 6; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            Assert.Equal(2, _remote.LoseBeyondSync(2));
            _powerFailures++;
            _capture = NewCapture();
            Assert.NotNull(_store.Last!.Receipt); // of the newest change it still has: shown to it again at the next start
            Assert.Equal(2, _remote.LoseBeyondSync(2));
            _powerFailures++;
            _capture = NewCapture();
        }

        /// <summary>Four changes, each synced and looked at twice (the safe position is at or right behind the newest of them), optionally a transaction that
        /// publishes nothing, looked at until it is the safe position; two more changes acknowledged and saved, not synced; the destination loses them
        /// (power), the log is backed up, and the miner starts again.</summary>
        public void PowerFailureAfterTheSafePosition(bool nothingLast, bool safeAtTheNewestChange = false)
        {
            for (var i = 0; i < 4; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            for (var look = 0; safeAtTheNewestChange && look < 6 && _store.Last!.Safe?.CommitLsn != _store.Last.LastCommitLsn; look++) { _remote.Sync(); _now += Interval; Flush(); }
            if (nothingLast)
            {
                _db.CommitWithoutAChange();
                PumpOnce();
                // looked at until the safe position is that transaction
                for (var look = 0; look < 6 && _store.Last!.Safe?.CommitLsn != _store.Last.LastCommitLsn; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            Safe = _store.Last!.Safe!.CommitLsn;
            // the premise: the safe position is behind the newest change, the newest change's own transaction, or after it
            Assert.True(nothingLast ? Safe > _db.Expected[3].CommitLsn : safeAtTheNewestChange ? Safe == _db.Expected[3].CommitLsn : Safe < _db.Expected[3].CommitLsn, DescribeGaps());
            for (var i = 0; i < 2; i++) { _db.CommitNewInsert(); PumpOnce(); Flush(); }
            Assert.Equal(2, _remote.LoseTail(2));
            _powerFailures++;
            _db.UntrackedTransaction();
            _db.Truncate();
            _capture = NewCapture();
        }

        public Lsn Safe { get; private set; }
        public string DescribeGaps() => $"safe {Safe}, newest change {_db.Expected[3].CommitLsn}, newest replicated commit {_db.LastReplicatedCommit}, durable {_store.Last?.LastCommitLsn} (restart {_store.Last?.RestartLsn}); {_gaps.Count} gap(s): {string.Join(" | ", _gaps)}";

        /// <summary>The stored position is one of the version before receipts; then the destination loses what it got after the upgrade.</summary>
        public void LostAfterAnUpgrade()
        {
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            PumpOnce();
            Flush();
            _remote.Sync();
            var old = Sync(() => _store.LoadAsync("db", CancellationToken.None))! with { Receipt = null, Safe = null, Settled = false };
            Sync(() => _store.SaveAsync([old], CancellationToken.None));
            _capture = NewCapture();
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            PumpOnce();
            Flush();
            Assert.True(_capture.Durable!.LastCommitLsn > old.LastCommitLsn);
            Assert.Equal(old.LastCommitLsn, _capture.Durable.Safe!.CommitLsn);
            Assert.Equal(3, _remote.LoseTail(3));
            _powerFailures++;
            _capture = NewCapture();
        }

        /// <summary>Rows are deleted while the miner is down, and that part of the log is released and truncated by somebody else.</summary>
        public void DeletesGoneInAGap(int rows, int deleted)
        {
            SaveTheStartPoint();
            for (var i = 0; i < rows; i++) _db.CommitNewInsert();
            var sw = Stopwatch.StartNew();
            while (PumpOnce() && sw.Elapsed < TimeSpan.FromSeconds(5)) { }
            Flush();
            for (var i = 0; i < deleted; i++) _db.MutateCommittedRow(delete: true);
            _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            _db.CommitNewInsert();
            _capture = NewCapture();
        }

        /// <summary>Before anything was safe, somebody else releases the log and then the destination loses what it had acknowledged.</summary>
        public void LostAndTruncatedInTheFirstSeconds()
        {
            SaveTheStartPoint();
            _db.CommitNewInsert();
            PumpOnce();
            Flush();
            Assert.NotNull(_capture.Durable);
            _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            Assert.True(_remote.LoseTail(12) > 0);
            _powerFailures++;
            _capture = NewCapture();
        }

        /// <summary>A position without a safe one: four changes, each looked at twice, then the destination is restored from a backup that has the first only,
        /// and the stream goes back to that change's transaction (the position written back has no safe position until two looks have passed). A load and
        /// three changes are published again and saved, before the first look; then the destination loses everything it holds of the stream (restored once
        /// more, from a backup older still). <paramref name="releasedByOthers"/>: before that, somebody else released the log, also two changes behind the
        /// position that were not read yet, and it was truncated. (Before SQL Server's log was never empty in the model, this began with a load of an empty
        /// table in an empty log, acknowledged before anything was read. A stream that starts without a position has a safe one from its first read on: a
        /// read returns the record it starts at.)</summary>
        public void LostBeforeThereIsASafePosition(bool releasedByOthers = false)
        {
            for (var i = 0; i < 4; i++)
            {
                _db.CommitNewInsert();
                PumpOnce();
                for (var look = 0; look < 2; look++) { _remote.Sync(); _now += Interval; Flush(); }
            }
            Assert.Equal(3, _remote.LoseBeyondSync(3));
            _powerFailures++;
            _capture = NewCapture();
            Assert.True(_store.Last is { Safe: null, LastBeginLsn.IsZero: true }, $"the premise: back to the first change's transaction, without a safe position: {_store.Last}");
            _capture.RequestSnapshot(NewSnapshot($"s{++_snapshotCount}", 3));
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            while (PumpOnce()) { }
            Flush();
            Assert.True(_capture.Durable is { Safe: null } d && d.LastCommitLsn == _db.LastReplicatedCommit, $"the premise: published again and saved, before a safe position: {_capture.Durable}");
            if (releasedByOthers)
            {
                for (var i = 0; i < 2; i++) _db.CommitNewInsert();
                _db.ForeignRelease();
                _db.UntrackedTransaction();
                _db.Truncate();
            }
            Assert.True(_remote.LoseBeyondSync(_remote.Stored.Count) > 0);
            _powerFailures++;
            var reached = Coverage.TryGetValue("lost-before-safe", out var n) ? n : 0;
            _capture = NewCapture();
            Assert.True(Coverage.TryGetValue("lost-before-safe", out var now) && now > reached, "the premise: nothing to go back to");
        }

        /// <summary>A load of an empty table before anything else was written: its markers are acknowledged and saved with a receipt; the destination loses
        /// them (power), and the miner starts again, and again before anything more is read.</summary>
        public void LostBeforeAnythingWasWrittenAndStartedTwice()
        {
            SaveTheStartPoint();
            _capture.RequestSnapshot(NewSnapshot($"s{++_snapshotCount}", 3));
            while (PumpOnce()) { }
            Flush();
            Assert.NotNull(_store.Last?.Receipt); // the premise: the markers were acknowledged, and saved with the destination's receipt
            Assert.True(_remote.LoseTail(12) > 0);
            _powerFailures++;
            _capture = NewCapture();
            _capture = NewCapture(); // compared with the log once more: never a server that went back
        }

        public void TruncateBeforeTheFirstRead(bool releasedByOthers)
        {
            Flush(); // the start point is durable; nothing was read
            _db.CommitNewInsert();
            if (releasedByOthers) _db.ForeignRelease();
            _db.UntrackedTransaction();
            _db.Truncate();
            _db.CommitNewInsert();
        }

        public void ReleaseWaits(TimeSpan interval)
        {
            var durable = new List<(Lsn Commit, DateTime At)>();
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var releases = 0;
            var last = default(Lsn);
            while (sw.Elapsed < 6 * interval)
            {
                _db.CommitNewInsert();
                PumpOnce();
                Sync(() => CheckpointCoordinator.SaveAsync([_capture], _store, CancellationToken.None));
                durable.Add((_capture.Durable!.LastCommitLsn, DateTime.UtcNow));
                Sync(() => CheckpointCoordinator.ReleaseAsync([_capture], _db, interval, null, CancellationToken.None));
                if (_db.ReleasedThrough != last)
                {
                    last = _db.ReleasedThrough;
                    releases++;
                    var age = DateTime.UtcNow - durable.First(d => d.Commit >= last).At;
                    Assert.True(age >= interval, $"released {age.TotalMilliseconds:F0} ms after its checkpoint");
                }
                Thread.Sleep(5);
            }
            Assert.True(releases >= 3, $"{releases} releases"); // it does not wait for ever either, while changes keep coming
            var newest = _capture.Releasable!.Value.Commit;
            for (var i = 0; i < 4; i++)
            {
                Thread.Sleep(interval + TimeSpan.FromMilliseconds(20));
                Sync(() => CheckpointCoordinator.SaveAsync([_capture], _store, CancellationToken.None));
                Sync(() => CheckpointCoordinator.ReleaseAsync([_capture], _db, interval, null, CancellationToken.None));
            }
            Assert.Equal(newest, _db.ReleasedThrough); // nor when none come any more
        }

        public void RestartBehindALongTransaction(int pumps)
        {
            _ = _db.LongTransaction(); // stays open: the restart point
            for (var i = 0; i < 12; i++) _db.CommitNewInsert();
            while (PumpOnce()) { }
            Flush();
            _capture = NewCapture();
            for (var i = 0; i < pumps; i++) { PumpOnce(); Flush(); }
        }

        public void CutATransactionAndRestart(int pumpsBeforeRestart)
        {
            var end = _db.LongTransaction();
            for (var i = 0; i < 2; i++) { _db.CommitNewInsert(); PumpOnce(); Flush(); }
            _capture = NewCapture();
            for (var i = 0; i < 12; i++) _db.CommitNewInsert(); // more than the pumps below read
            end(true);
            _db.ForgetsLongTransactions = true;
            _db.Truncate();
            _db.ForgetsLongTransactions = false;
            for (var i = 0; i < pumpsBeforeRestart; i++) PumpOnce(); // the first one notices the truncation
            Flush();
            _capture = NewCapture();
        }

        public int Gaps => _gaps.Count;
        public int Delivered => FirstDeliveries().Count;
        private readonly List<CaptureGap> _gaps = [];
        public IReadOnlyList<CaptureGap> RecordedGaps => _gaps;
        private int _powerFailures;

        private sealed class GapRecorder(PipelineMachine m) : IGapLog
        {
            public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct)
            {
                Cover("gap");
                if (gap.Continuity == LogContinuity.Broken) Assert.True(m._db.ForeignReleases > 0, $"false alarm: {gap}");
                m._gaps.Add(gap);
                return Task.CompletedTask;
            }
        }

        /// <summary>A change whose transaction lost records to a recorded gap: it may be missing (and nothing is said about it).</summary>
        private bool InGap(Lsn commit) => _gaps.Any(g => commit > g.AfterCommit && _db.BeginOf(commit) < g.ResumedAt);

        /// <summary>Request a historical load; commits may land while its chunks are read.</summary>
        [Rule]
        public void RequestSnapshot(TestCase tc)
        {
            var chunk = tc.Draw(Generators.Integers().Min(1).Max(4), "chunkSize");
            ArmChunkReadNoise(tc);
            if (!_capture.Live) return;
            _capture.RequestSnapshot(NewSnapshot($"s{++_snapshotCount}", chunk));
            Cover("snapshot-requested");
        }

        private TableSnapshot NewSnapshot(string id, int chunkSize)
        {
            // a chunk read under the table's lock after one reading discarded (the default, three, is shown by
            // A_load_ends_when_its_chunks_are_read_again_at_every_reading_that_does_not_lock_the_table): with three, 160 cases reached the lock 2 to 8
            // times, once not at all
            var load = new TableSnapshot(SimulatedLog.Layout, id, chunkSize) { RetryDelay = TimeSpan.FromMilliseconds(1), MaxConsecutiveFailures = 4, MaxReadsAgain = 1 };
            _loadsMade.Add(load);
            return load;
        }

        /// <summary>Chunk reads fail for a while (fewer times in a row than the load tolerates).</summary>
        [Rule]
        public void ChunkReadsFail(TestCase tc)
        {
            _db.FailChunkReads = tc.Draw(Generators.Integers().Min(1).Max(3), "chunkReadFailures");
            Cover("chunk-read-fails");
        }

        /// <summary>Choose what commits while chunks are read (drawn here: the hook runs later, on the pump's thread).</summary>
        [Rule]
        public void ArmChunkReadNoise(TestCase tc)
        {
            var insert = tc.Draw(Generators.Booleans(), "insertDuringChunkRead");
            var mutate = tc.Draw(Generators.Booleans(), "mutateChunkRowDuringChunkRead");
            var delete = tc.Draw(Generators.Booleans(), "deleteInsteadOfUpdate");
            // a transaction that brings a row onto a key and takes it away again, at every reading that does not lock the table: the chunk is read again
            // each time, until it is read under the table's lock (before, the model had no such transaction and said nothing of a chunk read again)
            var cameAndLeft = tc.Draw(Generators.Booleans(), "insertAndDeleteDuringChunkRead");
            _db.DuringChunkRead = !insert && !mutate && !cameAndLeft ? null : after =>
            {
                if (mutate) _db.MutateCommittedRow(delete, after);
                if (insert) _db.CommitNewInsert();
                if (cameAndLeft) _db.CommitCameAndLeft(after);
            };
        }

        [Rule]
        public void RemoteFails(TestCase tc)
        {
            Cover(_useSpool ? "remote-fails(spool)" : "remote-fails(direct)");
            var n = tc.Draw(Generators.Integers().Min(1).Max(3), "failures");
            for (var i = 0; i < n; i++)
                _remote.Script([tc.Draw(Generators.SampledFrom(new[] { SinkOutcome.FailAfterStore, SinkOutcome.FailWithoutStore, SinkOutcome.FailHalfStored, SinkOutcome.Throw }), "outcome")]);
        }

        [Rule]
        public void Crash(TestCase tc)
        {
            Cover("crash");
            if (_db.OpenCount > 0) Cover("crash-with-open-txn");
            if (_db.LastDdl > _capture.AcknowledgedCommit) Cover("crash-behind-ddl");
            if (_capture.OpenTransactions > 0) Cover("crash-with-buffered-txn");
            if (Sync(() => _store.LoadAsync("db", CancellationToken.None)) is not null) Cover("crash-with-checkpoint");
            if (_useSpool)
            {
                var (path, durable, current) = Sync(() => _spool!.SimulateCrashAsync());
                if (path is not null && File.Exists(path) && tc.Draw(Generators.Booleans(), "appendGarbage"))
                {
                    using var fs = new FileStream(path, FileMode.Open, FileAccess.Write);
                    fs.Seek(0, SeekOrigin.End);
                    fs.Write(tc.Draw(Generators.Binary().MinSize(1).MaxSize(30), "garbage"));
                }
                OpenSpool();
            }
            _remote.NewProducer();
            _capture = NewCapture(); // everything in memory is gone; resume from the durable checkpoint
        }

        [Rule]
        public void SettleNow(TestCase tc) => Settle();

        [Invariant]
        public void Delivered_events_are_committed_changes_in_commit_order(TestCase tc) => CheckDelivered(complete: false);

        [Invariant]
        public void Log_is_never_released_beyond_the_durable_checkpoint(TestCase tc) => Assert.Null(_db.ReleaseViolation);

        /// <summary>Only at a transaction: SQL Server refuses a position that is no commit, and what such a position held back stays held.</summary>
        [Invariant]
        public void Log_is_released_only_at_a_commit(TestCase tc) => Assert.Null(_db.ReleaseRefused);

        /// <summary>Release intervals pass with nothing new written (the destination synced): the log is released up to the transaction before the newest
        /// (the bookmark), and SQL Server refused nothing on the way.</summary>
        public void ReleasedAgainWithoutANewTransaction()
        {
            for (var look = 0; look < 4; look++) { _remote.Sync(); _now += Interval; Flush(); }
            Assert.Null(_db.ReleaseRefused);
            var before = _db.ReplicatedCommitBefore(_db.LastReplicatedCommit);
            Assert.True(_db.ReleasedThrough >= before, $"released through {_db.ReleasedThrough}, the transaction before the newest is {before}; durable {_store.Last?.LastCommitLsn}, safe {_store.Last?.Safe?.CommitLsn}");
        }

        [Invariant]
        public void The_durable_position_never_moves_back(TestCase tc) => Assert.Null(_store.Regression);

        /// <summary>The start point is durable before anything is handed to the destination: a run that ends, or faults, after it published something
        /// reads again from there, and log that is gone since is noticed.</summary>
        [Invariant]
        public void Nothing_is_handed_over_before_a_position_is_durable(TestCase tc) => Assert.Null(_handedOverEarly);

        private string? _handedOverEarly;

        private List<(Lsn Commit, int Seq, string Op, int Id, int? Before, int? After)> FirstDeliveries()
        {
            var seen = new HashSet<string>();
            var result = new List<(Lsn, int, string, int, int?, int?)>();
            foreach (var m in _remote.Stored)
            {
                if (!seen.Add(m.MessageId)) continue;
                using var doc = JsonDocument.Parse(m.Payload);
                var root = doc.RootElement;
                if (root.GetProperty("op").GetString() is "r" or "l" or "h") continue; // snapshot rows are checked by the replica comparison; heartbeats have no row
                var src = root.GetProperty("source");
                int? V(string image) => root.GetProperty(image).ValueKind == JsonValueKind.Null ? null : root.GetProperty(image).GetProperty("v").GetInt32();
                var id = (root.GetProperty("after").ValueKind != JsonValueKind.Null ? root.GetProperty("after") : root.GetProperty("before")).GetProperty("id").GetInt32();
                result.Add((Lsn.Parse(src.GetProperty("commit_lsn").GetString()!), src.GetProperty("seq").GetInt32(), root.GetProperty("op").GetString()!, id, V("before"), V("after")));
            }
            return result;
        }

        private void CheckDelivered(bool complete)
        {
            var delivered = FirstDeliveries();
            var expected = _db.Expected.ToDictionary(e => (e.CommitLsn, e.Seq));
            (Lsn, int)? prev = null;
            foreach (var d in delivered)
            {
                if (_gaps.Count > 0 && InGap(d.Commit)) continue; // delivered before its transaction was cut by a gap
                Assert.True(expected.TryGetValue((d.Commit, d.Seq), out var e), $"delivered an event that was never committed: {d}");
                Assert.Equal((e.Op, e.Id, e.Before, e.After), (d.Op, d.Id, d.Before, d.After));
                if (prev is { } p) Assert.True(p.Item1 < d.Commit || (p.Item1 == d.Commit && p.Item2 < d.Seq), $"out of order: {d.Commit}/{d.Seq} after {p}");
                prev = (d.Commit, d.Seq);
            }
            if (complete)
            {
                // Earliest: every transaction that was not released when the start without a position was made (what was released before is not published).
                // Latest: everything after the first durable position. Both: no gap once delivery started.
                bool Required(Lsn commit) => (_start == StartPosition.Earliest ? commit > _releasedBeforeTheStart : _store.First is { } f && commit > f.LastCommitLsn)
                    || (delivered.Count > 0 && commit >= delivered[0].Commit);
                var missing = _db.Expected.Where(e => Required(e.CommitLsn) && !InGap(e.CommitLsn) && !_db.GoneBeforeStart.Contains(e.CommitLsn) && !delivered.Any(d => d.Commit == e.CommitLsn && d.Seq == e.Seq)).ToList();
                Assert.True(missing.Count == 0, $"{missing.Count} committed change(s) never delivered, first: {missing.FirstOrDefault()} (last fault: {_lastFault})");
            }
        }

        /// <summary>Heal the remote and let the pipeline catch up; then every committed change must have been delivered.</summary>
        public void Settle()
        {
            Cover("settle");
            Cover(_db.Expected.Count == 0 ? "settle-with-0-events" : _db.Expected.Count < 5 ? "settle-with-1-4-events" : "settle-with-5+-events");
            _db.DuringChunkRead = null; // quiesce: no new commits while waiting for everything to be delivered
            _db.DuringCatalogRead = null;
            _remote.Heal();
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                var holding = _capture.HoldingForBaseline; // a pump that holds for the start point does nothing yet: not the end of the work
                var more = PumpOnce();
                Flush();
                var spoolDrained = !_useSpool || _spool!.DeliveredSeq >= _spool.LastSeq;
                if (!more && !holding && _capture.State != CaptureState.Faulted && spoolDrained && _capture.AcknowledgedCommit >= LastCommittedLsn()) break;
                if (!more) Thread.Sleep(1);
            }
            CheckDelivered(complete: true);
            if (_loadsMade.Any(l => l.ReadsAgain > 0)) Cover("chunk-read-again");
            if (_loadsMade.Any(l => l.LockedReads > 0)) Cover("chunk-read-locked");
            if (_loadsMade.Any(l => l is { Done: true, Failed: false, ReadsAgain: > 0 })) Cover("load-ended-after-reading-again");
            // also when log was gone before the first position: what was published before it may be in the destination's copy (a delete that is gone behind
            // an insert that was published). Without that, the model met a change lost without a gap only when a load had been asked for as well
            if (_gaps.Count > 0 || _start == StartPosition.Latest || _snapshotCount > 0 || _db.GoneBeforeStart.Count > 0) CheckReplica();
        }

        /// <summary>
        /// Applying every delivered event once (stream changes and snapshot rows, in first-delivery order) must reproduce the
        /// committed table: nothing missing (a gap in the historical load) and nothing stale (a snapshot row overwriting a newer change).
        /// A load's markers say which rows should be there: at the end of a load that arrived whole, a row that was not mentioned since its beginning
        /// does not exist. Without a gap there is none; behind one, the deletes that were never conveyed are found that way.
        /// </summary>
        private void CheckReplica()
        {
            // make sure one complete historical load ran after the start point (needed when history predates the capture, or was released and
            // truncated by someone else before there was a position to notice it by; a load requested earlier may have died in a crash)
            if (_start == StartPosition.Latest || _db.GoneBeforeStart.Count > 0 || _gaps.Count > 0)
            {
                _db.DuringChunkRead = null;
                var s = NewSnapshot($"final{++_snapshotCount}", 3);
                var sw = Stopwatch.StartNew();
                while (!_capture.Live && sw.Elapsed < TimeSpan.FromSeconds(3)) PumpOnce();
                _capture.RequestSnapshot(s);
                _remote.Script(Enumerable.Repeat(SinkOutcome.FailWithoutStore, _finalFailures)); // chunks are lost in flight
                while (!s.Done && sw.Elapsed < TimeSpan.FromSeconds(30)) { var more = PumpOnce(); Flush(); if (!more) Thread.Sleep(1); } // a sleep takes 16 ms
                Assert.True(s.Done, $"historical load did not finish: live {_capture.Live}, {_capture.State} {_capture.Fault}, faults {_capture.ConsecutiveFaults}, queued {_capture.QueuedSnapshots}, active {_capture.ActiveSnapshot is not null}, holding {_capture.HoldingForBaseline}, last fault {_lastFault}");
                Assert.False(s.Failed, $"historical load failed: {s.Error}");
                Cover("snapshot-finished");
                while (sw.Elapsed < TimeSpan.FromSeconds(35) && (_useSpool && _spool!.DeliveredSeq < _spool.LastSeq || _remote.Pending > 0)) Thread.Sleep(2);
            }
            var replica = new SortedDictionary<int, int>();
            var seen = new HashSet<string>();
            var loads = new Dictionary<string, (HashSet<int> Mentioned, HashSet<int> Loaded)>();
            var ended = new HashSet<string>();
            var lossless = _gaps.Count == 0 && _powerFailures == 0;
            foreach (var m in _remote.Stored)
            {
                if (!seen.Add(m.MessageId)) continue;
                using var doc = JsonDocument.Parse(m.Payload);
                var root = doc.RootElement;
                var op = root.GetProperty("op").GetString();
                if (op == "h") continue;
                var load = root.GetProperty("source").TryGetProperty("snapshot", out var x) ? x.GetString() : null;
                if (op == "l")
                {
                    var marker = root.GetProperty("load");
                    Assert.Equal(load, marker.GetProperty("id").GetString());
                    if (marker.GetProperty("phase").GetString() == "begin") { loads[load!] = ([], []); continue; }
                    if (!loads.Remove(load!, out var whole)) { Assert.True(!lossless || ended.Contains(load!), $"load {load} ends without having begun"); continue; }
                    ended.Add(load!);
                    if (marker.GetProperty("rows").GetInt64() > whole.Loaded.Count) { Assert.False(lossless, $"load {load}: {marker.GetProperty("rows")} rows were loaded, {whole.Loaded.Count} arrived"); Cover("load-arrived-in-part"); continue; }
                    var gone = replica.Keys.Where(k => !whole.Mentioned.Contains(k)).ToList();
                    Assert.True(!lossless || gone.Count == 0, $"load {load} mentions rows {string.Join(",", gone)} neither as loaded nor as changed");
                    PhantomsFound += gone.Count;
                    foreach (var k in gone) replica.Remove(k);
                    Cover("load-arrived-whole");
                    continue;
                }
                var image = root.GetProperty(op == "d" ? "before" : "after");
                var id = image.GetProperty("id").GetInt32();
                if (op == "d") { replica.Remove(id); continue; }
                replica[id] = image.GetProperty("v").GetInt32();
                foreach (var (_, l) in loads) l.Mentioned.Add(id);
                if (op != "r") continue;
                // behind the end: a chunk that was stored, not acknowledged and read again
                Assert.True(!lossless || loads.ContainsKey(load!) || ended.Contains(load!), $"a row of load {load} before its beginning");
                if (loads.TryGetValue(load!, out var its)) its.Loaded.Add(id);
            }
            Assert.Equal(string.Join(",", _db.Committed.Select(kv => $"{kv.Key}={kv.Value}")), string.Join(",", replica.Select(kv => $"{kv.Key}={kv.Value}")));
        }

        /// <summary>Also of transactions of which nothing is left: what is not acknowledged is not released either, and holds log for ever.</summary>
        private Lsn LastCommittedLsn() => _db.LastReplicatedCommitNot(InGap);

        public void Dispose()
        {
            _remote.Shutdown();
            if (_spool is not null) try { Sync(async () => await _spool.DisposeAsync()); } catch (InvalidOperationException) { }
            try { if (Directory.Exists(_spoolDir)) Directory.Delete(_spoolDir, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>The positions of one database, which a restore of the server can take back (the state database is on it).</summary>
    private sealed class RestorableStore : ICheckpointStore
    {
        public Checkpoint? Current { get; private set; }
        public Task<Checkpoint?> LoadAsync(string database, CancellationToken ct) => Task.FromResult(Current);
        public Task SaveAsync(IReadOnlyCollection<Checkpoint> checkpoints, CancellationToken ct)
        {
            if (checkpoints.LastOrDefault() is { } c) Current = c;
            return Task.CompletedTask;
        }
        public void Restore(Checkpoint? position) => Current = position;
    }

    /// <summary>
    /// A whole-server restore (experiments/41): the simulated server comes back from a copy of its disks, with the positions on them (the state database) or
    /// not (State: File elsewhere), and the engine either outlives it (the run ends at its next connection: SQL Server started again) or the process
    /// starts again, maybe after the applications wrote. The destination keeps what it got. Before anything is sent, what the engine does is
    /// <see cref="Reconciliation.ReconcileAsync"/>, as CaptureEngine.TakeOverAsync calls it. Ids, values and commit times only go forward: what is written
    /// after a restore are other rows at other times, at the positions and with the transaction ids of what was written after the backup.
    /// <para>A copy is used once by the random rules (<see cref="A_server_restored_twice_from_the_same_copy_is_noticed_both_times"/> uses one twice). A capture
    /// does not outlive a restore: the engine ends the run when SQL Server started again, before anything is read.</para>
    /// </summary>
    private sealed class RestoreMachine : IDisposable
    {
        private readonly RestorableStore _store = new();
        private readonly FaultySink _remote = new();
        private readonly EventEncoder _encoder = new(new EncoderOptions { ServerName = "test" });
        private readonly CaptureSettings _settings;
        private readonly SimulatedLog _db;
        private readonly List<CaptureGap> _gaps = [];
        private DatabaseCapture _capture;
        private (object Disks, Checkpoint Position)? _backup;
        private int _restores;
        private string? _handedOver;

        public RestoreMachine(int maxRows, int maxBatch)
        {
            _settings = new() { StartPosition = StartPosition.Earliest, MaxRowsPerRead = maxRows, MaxBatchEvents = maxBatch };
            _db = new SimulatedLog(() => _store.Current?.LastCommitLsn ?? default) { HasPosition = () => true };
            _remote.OnChange = HandedOver;
            _capture = NewCapture();
        }

        /// <summary>The generation rule, when a change is handed over: under the identity of the durable position (the database's own while there is none).</summary>
        private void HandedOver(SinkMessage m)
        {
            using var doc = JsonDocument.Parse(m.Payload);
            var under = doc.RootElement.GetProperty("source").GetProperty("incarnation").GetString();
            var durable = _store.Current?.Incarnation ?? "inc1";
            if (under != ChangeEvent.IncarnationId(durable))
                _handedOver ??= $"a change was handed over under {under}, but the durable position is of {durable} ({ChangeEvent.IncarnationId(durable)}): {System.Text.Encoding.UTF8.GetString(m.Payload.Span)}";
        }

        /// <summary>What CaptureEngine.TakeOverAsync does before anything is sent.</summary>
        private DatabaseCapture NewCapture()
        {
            var positions = new Dictionary<string, Checkpoint>(StringComparer.Ordinal);
            if (_store.Current is { } p) positions["db"] = p;
            var databases = new Dictionary<string, DatabaseRef>(StringComparer.Ordinal) { ["db"] = new DatabaseRef(5, "db", "inc1") };
            var gaps = _gaps.Count;
            var (went, notChecked, _) = Sync(() => Reconciliation.ReconcileAsync(positions, databases, _remote, cp => _encoder.QueryOf(cp.Database, cp.Incarnation, cp.Receipt, cp.LastCommitLsn), _db, _store, new Recorder(this), GapPolicy.Resync, CancellationToken.None));
            Assert.Empty(notChecked);
            if (went.Count == 0 && _gaps.Count == gaps) Cover("restart-noticed-nothing");
            foreach (var (_, why) in went)
                Cover(why.Contains("its log ends at", StringComparison.Ordinal) ? "went-back(position gone)"
                    : why.Contains("and the log ends at", StringComparison.Ordinal) ? "went-back(log ends before the destination's change)"
                    : why.Contains("and the commit at that position is", StringComparison.Ordinal) ? "went-back(another commit at the destination's position)" : "went-back(no commit at the destination's position)");
            return new DatabaseCapture(5, "db", "inc1", positions.GetValueOrDefault("db"), StartPosition.Earliest);
        }

        private sealed class Recorder(RestoreMachine m) : IGapLog
        {
            public Task RecordAsync(CaptureGap gap, bool resync, CancellationToken ct)
            {
                // never a false alarm: the server went back, or log that was not read is gone
                Assert.True(gap.Continuity == LogContinuity.Unknown || m._restores > 0, $"false alarm: {gap}");
                m._gaps.Add(gap);
                return Task.CompletedTask;
            }
        }

        private bool PumpOnce()
        {
            try { return Sync(() => _capture.PumpAsync(_db, _encoder, _remote, _settings, CancellationToken.None, null, new Recorder(this))); }
            catch (LogWentBackException)
            {
                // the run ends; the next one compares before anything is sent
                Cover("run-ended(went back)");
                Restart();
                return true;
            }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
            {
                _capture.SetFault(ex);
                return true;
            }
        }

        private void Restart()
        {
            _remote.NewProducer();
            _capture = NewCapture();
        }

        private void Flush() => Sync(() => CheckpointCoordinator.FlushAsync([_capture], _store, _db, TimeSpan.Zero, null, CancellationToken.None, _remote.ReceiptOf));

        /// <summary>
        /// What the engine does while its run outlives a restore of the server, before the run ends: a checkpoint may still be saved (positions are saved apart
        /// from releases, CaptureEngine.CheckpointLoopAsync), and normally nothing is released (the release loop asks on a new connection whether SQL Server
        /// started again before each pass, CaptureEngine.ReleaseLoopAsync, and the run ends instead; a pass already under way can still release, which this
        /// model does not exercise: docs/design.md section 6, Open). Found with the model: it saved and released in one step here,
        /// and released the transaction acknowledged before the newest on the restored server, whose log ends before it (SQL Server refuses that: error 9003).
        /// </summary>
        private void SaveBeforeTheRunEnds() => Sync(() => CheckpointCoordinator.SaveAsync([_capture], _store, CancellationToken.None, _remote.ReceiptOf));

        [Rule(Weight = 2)] public void BeginTransaction(TestCase tc) => _db.Begin();
        [Rule(Weight = 5)] public void InsertRow(TestCase tc) => _db.InsertOp(tc);
        [Rule(Weight = 2)] public void UpdateRow(TestCase tc) => _db.UpdateOp(tc);
        [Rule(Weight = 1)] public void DeleteRow(TestCase tc) => _db.DeleteOp(tc);
        [Rule(Weight = 4)] public void CommitTransaction(TestCase tc) => _db.CommitOp(tc);
        [Rule(Weight = 1)] public void AbortTransaction(TestCase tc) => _db.AbortOp(tc);
        [Rule(Weight = 2)] public void CommitAnInsert(TestCase tc) => _db.CommitNewInsert();
        [Rule(Weight = 4)] public void Pump(TestCase tc) => PumpOnce();
        [Rule(Weight = 3)] public void Checkpoint(TestCase tc) => Flush();
        [Rule] public void LogBackup(TestCase tc) => _db.Truncate();

        [Rule]
        public void Crash(TestCase tc) => Restart();

        [Rule]
        public void RemoteFails(TestCase tc)
        {
            for (var n = tc.Draw(Generators.Integers().Min(1).Max(3), "failures"); n > 0; n--)
                _remote.Script([tc.Draw(Generators.SampledFrom(new[] { SinkOutcome.FailAfterStore, SinkOutcome.FailWithoutStore, SinkOutcome.FailHalfStored, SinkOutcome.Throw }), "outcome")]);
        }

        /// <summary>Gaps of a restore that were recorded.</summary>
        public int WentBack => _gaps.Count(g => g.Continuity == LogContinuity.Broken);

        public void RestoredAfterPublishing(bool stateBack, bool captureOutlives, int writes)
        {
            Publish(3);
            _backup = (_db.Snapshot(), _store.Current!);
            Publish(4);
            _db.Restore(_backup.Value.Disks);
            _restores++;
            if (stateBack) _store.Restore(_backup.Value.Position);
            if (captureOutlives) { PumpOnce(); return; }
            for (var i = 0; i < writes; i++) if (i % 2 == 0) _db.CommitNewInsert(); else _db.MutateCommittedRow(delete: false);
            Restart();
        }

        private void Publish(int n) { for (var i = 0; i < n; i++) { _db.CommitNewInsert(); while (PumpOnce()) { } Flush(); } }

        /// <summary>A change published and saved, a copy of the disks, a second published and saved, a third acknowledged and not saved; the server back from
        /// the copy, the positions not; the capture outlives the restore and saves its position before its run ends.</summary>
        public void RestoredUnderACaptureThatSavesBeforeItsRunEnds()
        {
            Publish(1);
            var copy = _db.Snapshot();
            Publish(1);
            _db.CommitNewInsert();
            while (PumpOnce()) { }
            var saved = _store.Current!.LastCommitLsn;
            Assert.True(_capture.AcknowledgedCommit > saved, $"the premise: acknowledged beyond the saved position {saved}");
            _db.Restore(copy);
            _restores++;
            SaveBeforeTheRunEnds();
            Assert.True(_store.Current!.LastCommitLsn > saved && saved >= _db.LogEnd, $"the premise: saved after the restore beyond {saved}, and the log ends before that at {_db.LogEnd}");
            Restart();
        }

        /// <summary>Three changes, a copy of the disks with the positions on it, four more; the server back from the copy (noticed: a new generation); some
        /// published under it; the server back from the same copy again, and the applications write before the miner starts.</summary>
        public void RestoredTwiceFromTheSameCopy(int publishedBetween, int writesAfter)
        {
            Publish(3);
            var copy = (Disks: _db.Snapshot(), Position: _store.Current!);
            Publish(4);
            _db.Restore(copy.Disks);
            _restores++;
            _store.Restore(copy.Position);
            Restart();
            while (PumpOnce()) { }
            Flush();
            Assert.NotEqual(copy.Position.Incarnation, _store.Current!.Incarnation); // the premise: the first one was noticed
            Publish(publishedBetween);
            _db.Restore(copy.Disks);
            _restores++;
            _store.Restore(copy.Position);
            for (var i = 0; i < writesAfter; i++) _db.CommitNewInsert();
            Restart();
        }

        /// <summary>Three changes, a copy of the disks, two more and a transaction that publishes nothing, acknowledged and saved; the server back from the
        /// copy, the positions not; the applications write before the miner starts.</summary>
        public void RestoredWithThePositionAfterATransactionThatPublishedNothing(int writes, bool sameWorkAgain = false)
        {
            Publish(3);
            var copy = _db.Snapshot();
            Publish(2);
            var newestChange = _store.Current!.LastCommitLsn;
            _db.CommitWithoutAChange();
            while (PumpOnce()) { }
            Flush();
            Assert.True(_store.Current!.LastCommitLsn > newestChange, "the premise: the position is the transaction that published nothing");
            _db.Restore(copy);
            _restores++;
            if (sameWorkAgain)
            {
                // the same records at the same positions, other rows at other times
                for (var i = 0; i < 2; i++) _db.CommitNewInsert();
                _db.CommitWithoutAChange();
                var position = _store.Current!;
                Assert.True(Sync(() => _db.CommitAtAsync(default!, position.LastCommitLsn, CancellationToken.None)) is { } own && own.BeginLsn == position.LastBeginLsn, "the premise: the position is a commit of the new log");
            }
            for (var i = 0; i < writes; i++) _db.CommitNewInsert();
            Assert.True(_db.LogEnd > _store.Current!.LastCommitLsn, "the premise: the log grew past the position");
            Restart();
        }

        /// <summary>Three changes, a copy of the disks; activity on tables that are not captured, read; the bookmark released, saved: the restart position is
        /// beyond the copy, the last acknowledged commit before it. The server back from the copy, the positions not; the applications write captured changes
        /// past the restart position before the miner starts.</summary>
        /// <summary>A copy of the disks while changes are stored but not acknowledged; newer changes stored, then a resend that stops before them; the
        /// server back from the copy, the positions not; one write before the miner starts.</summary>
        public void RestoredWhileAnOlderResendWasStoredLast()
        {
            Publish(1);
            _remote.Script([SinkOutcome.FailAfterStore]);
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            Sends(1);
            var copy = _db.Snapshot();
            for (var i = 0; i < 3; i++) _db.CommitNewInsert();
            _remote.Script([SinkOutcome.FailAfterStore, SinkOutcome.FailHalfStored, .. Enumerable.Repeat(SinkOutcome.Throw, 200)]);
            Sends(2);
            var changes = _remote.Stored.Where(s => s.Kind == SinkMessageKind.Change && s.Position is not null).ToList();
            Assert.True(changes[^1].Position < changes.Max(c => c.Position), "the premise: the destination stored an older change last");
            _db.Restore(copy);
            _restores++;
            _db.CommitNewInsert();
            Restart();
        }

        /// <summary>Pumps until <paramref name="n"/> more batches were handed over and the destination did with them what it was told.</summary>
        private void Sends(int n)
        {
            var until = _remote.Sends + n;
            for (var i = 0; i < 5000 && (_remote.Sends < until || _remote.Pending > 0); i++) { PumpOnce(); Thread.Sleep(1); }
            Assert.True(_remote.Sends >= until && _remote.Pending == 0, $"the premise: {n} batch(es) handed over and done ({_remote.Sends}, {_remote.Pending} pending)");
        }

        public void RestoredWithAReleasedBookmarkAndTheRestartPositionBeyondTheCopy(int writes)
        {
            Publish(3);
            var copy = _db.Snapshot();
            var copied = _db.LogEnd;
            _db.UntrackedTransaction();
            _db.UntrackedTransaction();
            while (PumpOnce()) { }
            Flush();
            Assert.True(_capture.RequestFullRelease(), "the bookmark could not be released");
            Flush();
            var position = _store.Current!;
            Assert.True(!position.Held && position.RestartLsn > position.LastCommitLsn && position.RestartLsn >= copied && position.LastCommitLsn < copied, $"the premise: {position}");
            _db.Restore(copy);
            _restores++;
            for (var i = 0; i < writes; i++) _db.CommitNewInsert();
            Assert.True(_db.LogEnd > position.RestartLsn, "the premise: the log grew past the restart position");
            Restart();
        }

        /// <summary>A copy of the server's disks (once there is a position: without one there is nothing to compare, design.md).</summary>
        [Rule(Weight = 3)]
        public void Backup(TestCase tc)
        {
            if (_store.Current is { } position) _backup = (_db.Snapshot(), position);
        }

        /// <summary>The server comes back from the copy. Nothing in it says so; the destination keeps what it got after the copy was made.</summary>
        [Rule(Weight = 3)]
        public void WholeServerRestore(TestCase tc)
        {
            if (_backup is not { } b) return;
            // what was published after the copy is what the restore takes from the database and leaves at the destination
            for (var n = tc.Draw(Generators.Integers().Min(0).Max(4), "published after the copy"); n > 0; n--) { _db.CommitNewInsert(); PumpOnce(); }
            if (tc.Draw(Generators.Booleans(), "and saved")) Flush();
            _backup = null;
            _restores++;
            Cover("restore");
            _db.Restore(b.Disks);
            var stateBack = tc.Draw(Generators.Booleans(), "the positions go back too");
            if (stateBack) _store.Restore(b.Position);
            Cover(stateBack ? "restore(state goes back)" : "restore(state stays)");
            if (tc.Draw(Generators.Booleans(), "the capture outlives it"))
            {
                // The engine outlives it: a checkpoint may still be saved, but its next read (or release, or refresh) is on a new connection, which sees
                // that SQL Server started again, and the run ends before anything is read (CaptureEngine.SameServerAsync). Found with the model: a capture
                // that read on, its position inside the restored log, published under its identity what the destination already had from the lost history
                // (stored, not acknowledged). DatabaseCapture's own refusal of a position beyond the end of the log: A_whole_server_restore_is_noticed_once.
                Cover("restore(capture outlives it)");
                if (tc.Draw(Generators.Booleans(), "a checkpoint before the run ends")) SaveBeforeTheRunEnds();
                Restart();
                return;
            }
            var writes = tc.Draw(Generators.Integers().Min(0).Max(10), "writes before the miner starts");
            for (var i = 0; i < writes; i++)
                if (tc.Draw(Generators.Booleans(), "insert")) _db.CommitNewInsert(); else _db.MutateCommittedRow(tc.Draw(Generators.Booleans(), "delete"));
            if (writes > 0) Cover("restore(writes before the start)");
            Restart();
        }

        [Invariant]
        public void A_change_is_handed_over_only_under_the_durable_identity(TestCase tc) => Assert.True(_handedOver is null, _handedOver);

        /// <summary>The destination's de-duplication would drop the second; a consumer's position would pass over it.</summary>
        [Invariant]
        public void No_message_id_stands_for_two_changes(TestCase tc)
        {
            var seen = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var m in _remote.Stored)
            {
                var text = System.Text.Encoding.UTF8.GetString(m.Payload.Span);
                var content = text[..text.LastIndexOf(",\"ts_ms\":", StringComparison.Ordinal)]; // when it was encoded is not the change
                if (seen.TryGetValue(m.MessageId, out var first)) Assert.True(first == content, $"message id {m.MessageId} for two changes:\n  {first}\n  {content}");
                else seen[m.MessageId] = content;
            }
        }

        /// <summary>A change whose transaction lost records to a gap of log that is gone (not the gap of a restore: that excuses nothing of the history).</summary>
        private bool InGap(Lsn commit) => _gaps.Any(g => g.Continuity == LogContinuity.Unknown && commit > g.AfterCommit && _db.BeginOf(commit) < g.ResumedAt);

        /// <summary>Heal the remote, catch up; then every change of the database's history has been delivered (the first message of each id, as JetStream keeps it).</summary>
        public void Settle()
        {
            _remote.Heal();
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                var more = PumpOnce();
                Flush();
                if (!more && _capture.State != CaptureState.Faulted && _capture.AcknowledgedCommit >= _db.LastReplicatedCommitNot(InGap)) break;
                if (!more) Thread.Sleep(1);
            }
            var delivered = new HashSet<(Lsn, int, string, int, int?, int?)>();
            var ids = new HashSet<string>(StringComparer.Ordinal);
            foreach (var m in _remote.Stored)
            {
                if (!ids.Add(m.MessageId)) continue;
                using var doc = JsonDocument.Parse(m.Payload);
                var root = doc.RootElement;
                var src = root.GetProperty("source");
                int? V(string image) => root.GetProperty(image).ValueKind == JsonValueKind.Null ? null : root.GetProperty(image).GetProperty("v").GetInt32();
                var id = (root.GetProperty("after").ValueKind != JsonValueKind.Null ? root.GetProperty("after") : root.GetProperty("before")).GetProperty("id").GetInt32();
                delivered.Add((Lsn.Parse(src.GetProperty("commit_lsn").GetString()!), src.GetProperty("seq").GetInt32(), root.GetProperty("op").GetString()!, id, V("before"), V("after")));
            }
            var missing = _db.Expected.Where(e => !InGap(e.CommitLsn) && !delivered.Contains((e.CommitLsn, e.Seq, e.Op, e.Id, e.Before, e.After))).ToList();
            Assert.True(missing.Count == 0, $"{missing.Count} change(s) of the database's history never delivered, first: {missing.FirstOrDefault()}; {_restores} restore(s), gaps: {string.Join(" | ", _gaps)}");
            Assert.True(_handedOver is null, _handedOver);
            Assert.True(_db.ReleaseRefused is null, _db.ReleaseRefused);
        }

        public void Dispose() => _remote.Shutdown();
    }
}
