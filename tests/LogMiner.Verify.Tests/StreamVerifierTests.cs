using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Hegel;
using Hegel.Xunit;
using Xunit;

namespace LogMiner.Verify.Tests;

/// <summary>The verifier on streams written by hand: what it says, in which words, and the corners the generated histories only graze.</summary>
public class StreamVerifierTests
{
    private int _block = 0x10;
    private ulong _sequence;
    private StreamVerifier _v = new();

    private static string Source(string table, string db, string incarnation, string rest) =>
        $"\"source\":{{\"server\":\"srv\",\"db\":\"{db}\",\"incarnation\":\"{incarnation}\",\"schema\":\"dbo\",\"table\":\"{table}\",\"lsn\":\"0000002A:00000001:0001\"{rest}}}";

    private void Add(string json, string? id = null) => _v.Add("cdc.srv.db.dbo.t", Encoding.UTF8.GetBytes(json), id, ++_sequence);

    /// <summary>One change in a transaction of its own.</summary>
    private void Change(string op, string key, string? before, string? after, string table = "t", string db = "db", string incarnation = "i1", int? block = null, int seq = 0) =>
        Add($"{{\"op\":\"{op}\",\"key\":{key},\"before\":{before ?? "null"},\"after\":{after ?? "null"},{Source(table, db, incarnation, $",\"commit_lsn\":\"0000002A:{block ?? ++_block:X8}:0001\",\"seq\":{seq}")}}}");

    private void Row(string key, string row, string load = "L1", string table = "t", string? id = null, string rest = "") =>
        Add($"{{\"op\":\"r\",\"key\":{key},\"before\":null,\"after\":{row},{Source(table, "db", "i1", $",\"snapshot\":\"{load}\"{rest}")}}}", id);

    private void Marker(string phase, string load = "L1", long? rows = null, string table = "t") =>
        Add($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"{load}\",\"phase\":\"{phase}\"{(rows is null ? "" : $",\"rows\":{rows}")}}},{Source(table, "db", "i1", $",\"snapshot\":\"{load}\"")}}}");

    private TableReport T(string table = "t") => _v.Report().Tables.Single(t => t.Table == table && t.Database == "db");

    [Fact]
    public void A_lost_update_shows_with_the_next_change_of_the_row_and_once()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":10,\"w\":\"x\"}");
        // v 10 -> 20 was lost
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":20,\"w\":\"x\"}", "{\"id\":1,\"v\":30,\"w\":\"x\"}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":30,\"w\":\"x\"}", "{\"id\":1,\"v\":40,\"w\":\"x\"}");
        var t = T();
        Assert.Equal(Verdict.Different, t.Verdict);
        Assert.Equal(1, t.Differences);
        var d = Assert.Single(t.Examples);
        Assert.Equal((DifferenceKind.BeforeImage, "{\"id\":1}", 2UL, "commit 0000002A:00000012:0001 seq 0"), (d.Kind, d.Key, d.Sequence, d.Position));
        Assert.Equal(new ColumnDifference("v", "10", "20"), Assert.Single(d.Columns));
        Assert.Contains("DIFFERENT", _v.Report().ToText(), StringComparison.Ordinal);
        Assert.Contains("v: expected 10, got 20", _v.Report().ToText(), StringComparison.Ordinal);
    }

    [Fact]
    public void Keys_that_differ_in_case_type_or_half_a_surrogate_pair_are_different_rows()
    {
        string[] keys = ["\"a\"", "\"A\"", "1", "\"1\"", "1.0", "\"\\ud83d\"", "\"\\ude00\"", "\"\\ud83d\\ude00\"", "9007199254740992", "9007199254740993", "null", "\"\"", "\"null\"", "true", "\"å\"", "\"a\\u0000\""];
        foreach (var k in keys) Change("c", $"{{\"id\":{k}}}", null, $"{{\"id\":{k},\"v\":1}}");
        Assert.Equal((0L, (long)keys.Length), (T().Differences, T().RowsInState));
        // and each is found again under its own key only
        foreach (var k in keys) Change("d", $"{{\"id\":{k}}}", $"{{\"id\":{k},\"v\":1}}", null);
        Assert.Equal((0L, 0L), (T().Differences, T().RowsInState));
    }

    [Fact]
    public void A_key_is_what_its_text_means_not_how_it_is_spelled()
    {
        Change("c", "{\"id\":\"å😀\"}", null, "{\"id\":\"å😀\",\"v\":\"å\"}");
        Change("u", "{\"id\":\"\\u00e5\\uD83D\\uDE00\"}", "{\"id\":\"\\u00E5\\ud83d\\ude00\",\"v\":\"\\u00e5\"}", "{\"id\":\"å😀\",\"v\":\"b\\/\"}");
        Change("d", "{\"id\":\"å😀\"}", "{\"id\":\"å😀\",\"v\":\"b/\"}", null);
        Assert.Equal((0L, 0L), (T().Differences, T().RowsInState));
    }

    [Theory]
    [InlineData("9007199254740992", "9007199254740993")] // the same double
    [InlineData("\"12.50\"", "\"12.5\"")] // a decimal is its text
    [InlineData("\"\\ud83d\"", "\"\\ude00\"")]
    [InlineData("\"\\ud83d\"", "\"\\ufffd\"")] // what half a pair becomes when it is decoded carelessly
    [InlineData("\"3q2+7w==\"", "\"3q2+7W==\"")]
    [InlineData("\"the quick brown fox jumps over the lazy dog\"", "\"the quick brown fox jumps over the lazy dot\"")]
    [InlineData("null", "0")]
    [InlineData("null", "\"\"")]
    [InlineData("true", "false")]
    [InlineData("1", "1.0")]
    [InlineData("{\"undecodable\":\"AAE=\"}", "{\"undecodable\":\"AAI=\"}")]
    public void Values_that_look_alike_are_different(string was, string claimed)
    {
        Change("c", "{\"id\":1}", null, $"{{\"id\":1,\"v\":{was}}}");
        Change("u", "{\"id\":1}", $"{{\"id\":1,\"v\":{claimed}}}", $"{{\"id\":1,\"v\":{was}}}");
        Change("u", "{\"id\":1}", $"{{\"id\":1,\"v\":{was}}}", $"{{\"id\":1,\"v\":{was}}}");
        Assert.Equal(1, T().Differences);
    }

    [Fact]
    public void A_load_is_compared_row_by_row_and_what_it_does_not_read_is_not_in_the_table()
    {
        Assert.Empty(_v.Report().Tables);
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1}");
        Assert.Equal(Verdict.NotVerifiedYet, T().Verdict);
        Assert.Contains("does not reach back", T().Reason, StringComparison.Ordinal);
        Assert.Null(T().Baseline);
        Marker("begin");
        Assert.Contains("has begun", T().Reason, StringComparison.Ordinal);
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}");
        Row("{\"id\":2}", "{\"id\":2,\"v\":2}"); // was there before the stream began
        Row("{\"id\":3}", "{\"id\":3,\"v\":3}");
        Marker("end", rows: 3);
        Assert.Equal((Verdict.NotVerifiedYet, 0L, 3L, 1L, 0L), (T().Verdict, T().Differences, T().RowsInState, T().Loads, T().LoadsCompared));
        Assert.StartsWith("first complete load at stream sequence 6", T().Baseline, StringComparison.Ordinal);
        Assert.Contains("baseline", T().Reason, StringComparison.Ordinal);

        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":2}", "{\"id\":2,\"v\":20}");
        Marker("begin", "L2");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", "L2");
        Row("{\"id\":2}", "{\"id\":2,\"v\":20}", "L2");
        Change("d", "{\"id\":3}", "{\"id\":3,\"v\":3}", null); // before its part was read: the change is in the stream instead
        Marker("end", "L2", 2);
        Assert.Equal((Verdict.Verified, 0L, 2L, 2L, 1L), (T().Verdict, T().Differences, T().RowsInState, T().Loads, T().LoadsCompared));

        // the stream lost: an update of 1, the delete of 2, the insert of 4
        Marker("begin", "L3");
        Row("{\"id\":1}", "{\"id\":1,\"v\":100}", "L3");
        Row("{\"id\":4}", "{\"id\":4,\"v\":4}", "L3");
        Marker("end", "L3", 2);
        var t = T();
        Assert.Equal(Verdict.Different, t.Verdict);
        Assert.Equal((1L, 1L, 1L, 3L), (t.ByKind[DifferenceKind.LoadRowDiffers], t.ByKind[DifferenceKind.LoadRowNotInStream], t.ByKind[DifferenceKind.RowNotInLoad], t.Differences));
        Assert.Equal("{\"id\":2}", t.Examples.Single(e => e.Kind == DifferenceKind.RowNotInLoad).Key);
        Assert.Equal(new ColumnDifference("v", "1", "100"), t.Examples.Single(e => e.Kind == DifferenceKind.LoadRowDiffers).Columns.Single());

        // repaired: the next load finds nothing, and the changes chain on
        Change("u", "{\"id\":4}", "{\"id\":4,\"v\":4}", "{\"id\":4,\"v\":5}");
        Marker("begin", "L4");
        Row("{\"id\":1}", "{\"id\":1,\"v\":100}", "L4");
        Row("{\"id\":4}", "{\"id\":4,\"v\":5}", "L4");
        Marker("end", "L4", 2);
        Assert.Equal((3L, 2L, 3L), (T().Differences, T().RowsInState, T().LoadsCompared));
    }

    [Fact]
    public void A_complete_state_knows_which_rows_are_not_there()
    {
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":1}", "{\"id\":1,\"v\":2}"); // not known yet: learned, not judged
        Change("d", "{\"id\":7}", "{\"id\":7,\"v\":1}", null);
        Assert.Equal(0, T().Differences);
        Marker("begin");
        Row("{\"id\":1}", "{\"id\":1,\"v\":2}");
        Marker("end", rows: 1);
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":1}", "{\"id\":2,\"v\":2}");
        Change("d", "{\"id\":3}", "{\"id\":3,\"v\":1}", null);
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":9}");
        Change("c", "{\"id\":8}", null, "{\"id\":8,\"v\":9}"); // settles the transaction before
        Assert.Equal((2L, 1L), (T().ByKind[DifferenceKind.RowNotThere], T().ByKind[DifferenceKind.RowAlreadyThere]));
    }

    [Fact]
    public void Rows_of_a_load_that_do_not_arrive_are_missing_rows_not_missing_deletes()
    {
        Marker("begin");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}");
        Row("{\"id\":2}", "{\"id\":2,\"v\":2}");
        Marker("end", rows: 2);
        Marker("begin", "L2");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", "L2");
        Marker("end", "L2", 2);
        var t = T();
        Assert.Equal((1L, 1L, 2L, 0L), (t.Differences, t.ByKind[DifferenceKind.LoadRowCount], t.RowsInState, t.LoadsCompared));
        Assert.Contains("announced 2 row(s), 1 arrived", t.Examples.Single().What, StringComparison.Ordinal);
    }

    [Fact]
    public void A_load_that_starts_over_counts_from_its_last_begin()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1}");
        Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":1}");
        Marker("begin");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}");
        Change("d", "{\"id\":1}", "{\"id\":1,\"v\":1}", null);
        Marker("begin");
        Row("{\"id\":2}", "{\"id\":2,\"v\":1}");
        Marker("end", rows: 1);
        Marker("end", rows: 1); // of nothing that began
        Assert.Equal((0L, 1L, 1L, 1L), (T().Differences, T().RowsInState, T().Loads, T().LoadsStartedOver));
    }

    [Fact]
    public void A_value_that_is_not_available_matches_anything_and_is_not_known_afterwards()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1,\"big\":\"x\"}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":1,\"big\":{\"unavailable\":true}}", "{\"id\":1,\"v\":2,\"big\":{\"unavailable\":true}}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":2,\"big\":\"whatever it was\"}", "{\"id\":1,\"v\":3,\"big\":\"y\"}");
        Assert.Equal(0, T().Differences);
        // something else in braces is a value like any other
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":3,\"big\":\"y\"}", "{\"id\":1,\"v\":3,\"big\":{\"unavailable\":false}}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":3,\"big\":{\"unavailable\":true,\"x\":1}}", "{\"id\":1,\"v\":3,\"big\":\"y\"}");
        Assert.Equal(1, T().Differences);
    }

    [Fact]
    public void Columns_that_come_and_go_and_change_their_type_are_not_differences()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":5,\"gone\":\"x\"}");
        Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":6,\"gone\":\"x\"}");
        // dropped, added, int -> varchar: no events
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":\"5\",\"new\":0}", "{\"id\":1,\"v\":\"five\",\"new\":1}");
        Assert.Equal((0L, 1L), (T().Differences, T().Retyped));
        // the column that went comes back under its name, with other values: another column
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":\"6\",\"new\":0,\"gone\":null}", "{\"id\":2,\"v\":\"6\",\"new\":0,\"gone\":7}");
        Assert.Equal((0L, 2L), (T().Differences, T().Retyped));
        // but NULL is a value of every type
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":null,\"new\":0,\"gone\":7}", "{\"id\":2,\"v\":null,\"new\":0,\"gone\":7}");
        Assert.Equal(1, T().Differences);
    }

    [Fact]
    public void A_new_incarnation_resets_its_database_and_says_so()
    {
        Marker("begin");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}");
        Marker("end", rows: 1);
        Marker("begin", "L2");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", "L2");
        Marker("end", "L2", 1);
        Change("c", "{\"id\":5}", null, "{\"id\":5}", db: "other", block: 0x500);
        Assert.Equal(Verdict.Verified, T().Verdict);
        // restored: positions start over, the row is another
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":77}", "{\"id\":1,\"v\":78}", incarnation: "i2", block: 2);
        Change("c", "{\"id\":6}", null, "{\"id\":6}", db: "other", block: 0x501);
        var report = _v.Report();
        Assert.Equal((Verdict.NotVerifiedYet, 0L, 1L, 1L), (T().Verdict, T().Differences, T().Resets, T().RowsInState));
        Assert.Contains("incarnation changed", T().Reason, StringComparison.Ordinal);
        Assert.Contains("srv/db: incarnation changed from i1 to i2 at stream sequence 8", Assert.Single(report.Notes), StringComparison.Ordinal);
        Assert.Equal(2, report.Tables.Single(t => t.Database == "other").RowsInState);
    }

    [Fact]
    public void A_table_without_a_key_cannot_be_verified_and_is_counted()
    {
        Change("c", "null", null, "{\"v\":1}");
        Change("d", "null", "{\"v\":1}", null);
        Marker("begin");
        Row("null", "{\"v\":2}");
        Marker("end", rows: 1);
        Assert.Equal((Verdict.CannotBeVerified, 3L, 0L), (T().Verdict, T().WithoutKey, T().Differences));
        Assert.Contains("cannot be verified", _v.Report().ToText(), StringComparison.Ordinal);
    }

    [Fact]
    public void Other_key_columns_are_another_table()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"code\":\"a\"}");
        Change("c", "{\"code\":\"b\"}", null, "{\"id\":2,\"code\":\"b\"}");
        Change("u", "{\"code\":\"a\"}", "{\"id\":1,\"code\":\"a\"}", "{\"id\":1,\"code\":\"a\"}");
        Assert.Equal((0L, 2L, 1L), (T().Differences, T().RowsInState, T().Resets));
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("[1,2]")]
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1}")] // cut
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1}}")] // no source
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1},\"source\":{\"server\":\"s\",\"db\":\"d\",\"schema\":\"dbo\",\"table\":\"t\"}}")] // no position
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":null,\"source\":{\"server\":\"s\",\"db\":\"d\",\"schema\":\"dbo\",\"table\":\"t\",\"commit_lsn\":\"0000002A:00000001:0001\",\"seq\":0}}")]
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1},\"source\":{\"server\":\"s\",\"db\":\"d\",\"schema\":\"dbo\",\"table\":\"t\",\"commit_lsn\":\"2A:1:1\",\"seq\":0}}")]
    [InlineData("{\"op\":\"l\",\"key\":null,\"load\":{\"phase\":\"middle\",\"id\":\"x\"},\"source\":{\"server\":\"s\",\"db\":\"d\",\"schema\":\"dbo\",\"table\":\"t\"}}")]
    [InlineData("{\"op\":\"c\",\"key\":{\"id\":1},\"before\":null,\"after\":{\"id\":1},\"source\":{\"server\":\"s\",\"db\":\"d\",\"schema\":\"dbo\",\"table\":\"t\",\"commit_lsn\":\"0000002A:00000001:0001\",\"seq\":0}} trailing")]
    public void A_message_that_cannot_be_read_is_never_passed_over_silently(string payload)
    {
        Add(payload);
        var report = _v.Report();
        Assert.Equal((1L, false), (report.Unreadable, report.Clean));
        Assert.Contains("UNREADABLE", report.ToText(), StringComparison.Ordinal);
        Assert.Single(report.UnreadableExamples);
    }

    /// <summary>A heartbeat (docs/nats.md) has no table and is no change: passed over and counted, never unreadable (that would make the result unclean,
    /// exit code 1), and nothing else changes.</summary>
    [Fact]
    public void Heartbeats_are_passed_over()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1}");
        Add("{\"op\":\"h\",\"key\":null,\"before\":null,\"after\":null,\"source\":{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"i1\",\"lsn\":\"0000002A:00000099:0001\"}," +
            "\"heartbeat\":{\"read_at\":\"2026-12-06T10:15:00.125Z\",\"last_commit_lsn\":\"0000002A:00000011:0001\",\"interval_ms\":60000},\"ts_ms\":1796551200250}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":1}", "{\"id\":1,\"v\":2}");
        var report = _v.Report();
        Assert.True(report.Clean);
        Assert.Equal((0L, 0L, 1L, 3L), (report.Unreadable, report.UnknownOperations, report.Heartbeats, report.Messages));
        Assert.Equal((0L, 2L), (T().Differences, T().Changes));
        Assert.Contains("1 heartbeat(s) passed over", report.ToText(), StringComparison.Ordinal);
        Assert.Contains("\"heartbeats\": 1", report.ToJson(), StringComparison.Ordinal);
    }

    [Fact]
    public void An_operation_that_is_not_known_is_counted_and_harmless()
    {
        Add($"{{\"op\":\"x\",\"key\":null,\"before\":null,\"after\":null,{Source("t", "db", "i1", "")}}}");
        Assert.Equal((1L, true), (_v.Report().UnknownOperations, _v.Report().Clean));
    }

    [Fact]
    public void Rows_of_a_load_never_touch_the_high_water_mark()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1}", block: 0x100);
        Marker("begin");
        // as they used to be published: with a commit_lsn and seq of their own, here far above and far below every change
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", rest: ",\"commit_lsn\":\"FFFFFFFF:00000001:0001\",\"seq\":0");
        Row("{\"id\":2}", "{\"id\":2,\"v\":2}", rest: ",\"commit_lsn\":\"00000001:00000001:0001\",\"seq\":0");
        Marker("end", rows: 2);
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":2}", "{\"id\":2,\"v\":3}", block: 0x101);
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":3}", "{\"id\":2,\"v\":4}", block: 0x101); // the same again
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":3}", "{\"id\":2,\"v\":4}", block: 0x101, seq: 1);
        Assert.Equal((0L, 2L, 1L, 3L), (T().Differences, T().RowsInState, T().ReplaysSkipped, T().Changes));
    }

    [Fact]
    public void Positions_order_by_all_their_parts()
    {
        void At(string commit, int seq, int v) => Add($"{{\"op\":\"u\",\"key\":{{\"id\":1}},\"before\":{{\"id\":1,\"v\":{v - 1}}},\"after\":{{\"id\":1,\"v\":{v}}},{Source("t", "db", "i1", $",\"commit_lsn\":\"{commit}\",\"seq\":{seq}")}}}");
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":0}", block: 1);
        At("0000002A:000000FF:0001", 0, 1);
        At("0000002A:000000FF:0001", 2, 2);
        At("0000002A:000000FF:000A", 0, 3); // the slot counts
        At("0000002A:00000100:0001", 1, 4);
        At("0000002B:00000001:0001", 0, 5); // a new virtual log file: its blocks start low
        At("0000002B:00000001:0001", 0, 99); // repeats, each at or below the mark
        At("0000002A:FFFFFFFF:FFFF", 9, 99);
        At("0000002B:00000000:FFFF", 9, 99);
        At("0x0000002B:00000002:0001", 0, 6);
        Assert.Equal((0L, 3L, 7L), (T().Differences, T().ReplaysSkipped, T().Changes));
    }

    [Fact]
    public void A_repeated_row_of_a_load_is_told_by_its_message_id()
    {
        Marker("begin");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", id: "snap:1");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":1}", "{\"id\":1,\"v\":2}");
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}", id: "snap:1"); // delivered again, behind the change
        Marker("end", rows: 1);
        Assert.Equal((0L, 1L), (T().Differences, T().ReplaysSkipped));
        // without an id nothing tells: the row is taken for what the table has now
        Row("{\"id\":1}", "{\"id\":1,\"v\":1}");
        Assert.Equal(1, T().Differences);
    }

    [Fact]
    public void Two_rows_that_exchange_their_keys_in_one_transaction_are_not_a_missing_delete()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":\"one\"}");
        Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":\"two\"}");
        Change("u", "{\"id\":2}", "{\"id\":1,\"v\":\"one\"}", "{\"id\":2,\"v\":\"one\"}", block: 0x50, seq: 0);
        Change("u", "{\"id\":1}", "{\"id\":2,\"v\":\"two\"}", "{\"id\":1,\"v\":\"two\"}", block: 0x50, seq: 1);
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":\"two\"}", "{\"id\":1,\"v\":\"2\"}", block: 0x51);
        Change("u", "{\"id\":2}", "{\"id\":2,\"v\":\"one\"}", "{\"id\":2,\"v\":\"1\"}", block: 0x52);
        Assert.Equal((0L, 2L, 0L), (T().Differences, T().RowsInState, T().Undecided));
        // but a row that moves onto another and stays there: that one was deleted without a word
        Change("u", "{\"id\":2}", "{\"id\":1,\"v\":\"2\"}", "{\"id\":2,\"v\":\"2\"}", block: 0x53);
        Assert.Equal((0L, 1L), (T().Differences, T().Undecided)); // not before its transaction is over
        Change("c", "{\"id\":9}", null, "{\"id\":9,\"v\":\"\"}", block: 0x54);
        Assert.Equal((1L, 0L, 1L), (T().Differences, T().Undecided, T().ByKind[DifferenceKind.RowAlreadyThere]));
    }

    /// <summary>
    /// The table's first load runs while row 1 moves onto key 2 and a row with the same values leaves key 2 in the same transaction. That is two
    /// rows of a heap that exchange their keys in one statement, or one row that moves there and on (or back) in two: the same changes, and nobody
    /// can tell from them whether a row stays on key 2. The load tells: the miner reads a chunk again where a transaction committed while it was read
    /// brought a row onto a key and a row left that key (design.md, section 4), so the load reads the table's rows after the transaction. Found by
    /// <see cref="StreamVerifierProperties.A_correct_stream_never_differs"/> (ReproduceFailure
    /// "AXicvVFBCgAgCFMPHXxJvwp6SU9vkARdhML0sDGFDVknjDKgLTIlh4ohz5NvXdRRlEWWV5NjP75SHluJSde9FMCwI4BpAg6yBc0="): the row was taken for gone,
    /// the load's end made the state complete, and the next load's row 2 was reported as an insert that is missing. (The load here read none of the
    /// rows until a review of fix4: a load the miner does not make since d706328, where a doubt that outlasted it let a lost insert pass,
    /// <see cref="Whether_a_row_stays_where_a_row_came_and_left_as_itself_during_a_load_is_told_when_it_ends"/>.)
    /// </summary>
    [Theory]
    [InlineData("1", true)]  // UPDATE t SET id = 3 - id
    [InlineData("1", false)] // one row: 1 -> 2, then 2 -> 1
    [InlineData("3", true)]  // shifted along: 1 -> 2 while 2 -> 3
    [InlineData("3", false)] // one row: 1 -> 2, then 2 -> 3
    [InlineData(null, true)] // MERGE: 1 -> 2 while the row on 2 is deleted
    [InlineData(null, false)] // one row: 1 -> 2, then deleted
    public void Whether_a_row_stays_where_alike_rows_exchanged_keys_during_a_first_load_is_told_by_that_load(string? then, bool twoRows)
    {
        Marker("begin");
        Change("u", "{\"id\":2}", "{\"id\":1,\"v\":\"x\"}", "{\"id\":2,\"v\":\"x\"}", block: ++_block, seq: 0);
        if (then is null) Change("d", "{\"id\":2}", "{\"id\":2,\"v\":\"x\"}", null, block: _block, seq: 1);
        else Change("u", $"{{\"id\":{then}}}", "{\"id\":2,\"v\":\"x\"}", $"{{\"id\":{then},\"v\":\"x\"}}", block: _block, seq: 1);
        string[] table = [.. then is null ? [] : new[] { then }, .. twoRows ? new[] { "2" } : []];
        foreach (var key in table) Row($"{{\"id\":{key}}}", $"{{\"id\":{key},\"v\":\"x\"}}"); // its chunk, read after the transaction
        Marker("end", rows: table.Length);
        Assert.True(T().Differences == 0 && T().RowsInState == table.Length, _v.Report().ToText());
        foreach (var load in new[] { "L2", "L3" })
        {
            Marker("begin", load);
            foreach (var key in table) Row($"{{\"id\":{key}}}", $"{{\"id\":{key},\"v\":\"x\"}}", load);
            Marker("end", load, rows: table.Length);
            Assert.True(T().Differences == 0 && T().RowsInState == table.Length, $"{load}: {_v.Report().ToText()}");
        }
        Assert.Equal((Verdict.Verified, 2L), (T().Verdict, T().LoadsCompared));
    }

    /// <summary>A row that may have stayed (<see cref="Whether_a_row_stays_where_alike_rows_exchanged_keys_during_a_first_load_is_told_by_that_load"/>)
    /// and the load that ran meanwhile did not read was not there, and every other key of the table is known: a load and the changes after it tell
    /// what is lost on each as on any key a complete state lacks. (Before a review of fix4 the row was kept as one that may have stayed: a row of the
    /// next load on key 2 differed from it, an update's before image did.)</summary>
    [Theory]
    [InlineData("load")]
    [InlineData("update")]
    [InlineData("insert")]
    public void A_row_that_may_have_stayed_and_its_load_did_not_read_was_not_there_and_the_rest_of_the_table_is_complete(string next)
    {
        Marker("begin");
        Change("u", "{\"id\":2}", "{\"id\":1,\"v\":\"x\"}", "{\"id\":2,\"v\":\"x\"}", block: ++_block, seq: 0);
        Change("u", "{\"id\":1}", "{\"id\":2,\"v\":\"x\"}", "{\"id\":1,\"v\":\"x\"}", block: _block, seq: 1);
        Marker("end", rows: 0);
        switch (next)
        {
            case "load":
                // row 2 is not there: its insert is missing, as row 9's is
                Marker("begin", "L2");
                Row("{\"id\":1}", "{\"id\":1,\"v\":\"x\"}", "L2");
                Row("{\"id\":2}", "{\"id\":2,\"v\":\"y\"}", "L2");
                Row("{\"id\":9}", "{\"id\":9,\"v\":\"x\"}", "L2");
                Marker("end", "L2", rows: 3);
                Assert.Equal((2L, 0L, 2L), (T().Differences, T().ByKind[DifferenceKind.LoadRowDiffers], T().ByKind[DifferenceKind.LoadRowNotInStream]));
                break;
            case "update":
                // no row is on key 2, nor on 9: the insert of each is missing
                Change("u", "{\"id\":2}", "{\"id\":2,\"v\":\"y\"}", "{\"id\":2,\"v\":\"z\"}");
                Change("u", "{\"id\":9}", "{\"id\":9,\"v\":\"y\"}", "{\"id\":9,\"v\":\"z\"}");
                Assert.Equal((2L, 0L, 2L), (T().Differences, T().ByKind[DifferenceKind.BeforeImage], T().ByKind[DifferenceKind.RowNotThere]));
                break;
            default:
                // a row inserted on key 2 is no missing delete: there may have been none. On key 1 there is one
                Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":\"new\"}");
                Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":\"new\"}");
                Change("c", "{\"id\":7}", null, "{\"id\":7,\"v\":\"new\"}");
                Assert.Equal((1L, 1L, 3L), (T().Differences, T().ByKind[DifferenceKind.RowAlreadyThere], T().RowsInState));
                break;
        }
    }

    /// <summary>
    /// One statement inserts a row onto key 2 and deletes the row that had it, or moves that row on to key 3, the insert logged first: a MERGE on a
    /// heap with a nonclustered primary key (measured, tests/LogMiner.IntegrationTests/KeyChangeTests.cs, a hash join), here while the table's first
    /// load runs. The row that had key 2 was there unseen; its change is no before image that differs, and the next loads' rows are no missing
    /// insert. Before, the verifier took the inserted row for the only one on key 2 and reported both on the real stream (BeforeImage, then
    /// LoadRowNotInStream). The load reads the table after the MERGE, as the miner does (it reads a chunk again where a transaction committed while it
    /// was read brought a row onto a key and a row left that key: design.md, section 4); before a review of fix4 it read none of the rows here.
    /// </summary>
    [Theory]
    [InlineData("deleted")]
    [InlineData("moved on")]
    public void A_row_inserted_onto_a_key_whose_unseen_row_leaves_in_the_same_transaction_is_no_difference(string leaves)
    {
        Marker("begin");
        Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":\"m\"}", block: ++_block, seq: 0);
        if (leaves == "deleted") Change("d", "{\"id\":2}", "{\"id\":2,\"v\":\"b\"}", null, block: _block, seq: 1);
        else Change("u", "{\"id\":3}", "{\"id\":2,\"v\":\"b\"}", "{\"id\":3,\"v\":\"b\"}", block: _block, seq: 1);
        (string Key, string Row)[] table = leaves == "deleted" ? [("2", "m")] : [("2", "m"), ("3", "b")];
        foreach (var (key, v) in table) Row($"{{\"id\":{key}}}", $"{{\"id\":{key},\"v\":\"{v}\"}}");
        Marker("end", rows: table.Length);
        Assert.True(T().Differences == 0, _v.Report().ToText());
        foreach (var load in new[] { "L2", "L3" })
        {
            Marker("begin", load);
            foreach (var (key, v) in table) Row($"{{\"id\":{key}}}", $"{{\"id\":{key},\"v\":\"{v}\"}}", load);
            Marker("end", load, rows: table.Length);
            Assert.True(T().Differences == 0 && T().RowsInState == table.Length, $"{load}: {_v.Report().ToText()}");
        }
        Assert.Equal((Verdict.Verified, 2L), (T().Verdict, T().LoadsCompared));
    }

    /// <summary>The same once the table's state is complete: the row on key 2 is known, so a delete of another row there is a change that is missing.</summary>
    [Fact]
    public void A_row_inserted_onto_a_known_key_whose_delete_names_another_row_is_a_difference()
    {
        Marker("begin");
        Row("{\"id\":2}", "{\"id\":2,\"v\":\"a\"}");
        Marker("end", rows: 1);
        Change("c", "{\"id\":2}", null, "{\"id\":2,\"v\":\"m\"}", block: ++_block, seq: 0);
        Change("d", "{\"id\":2}", "{\"id\":2,\"v\":\"b\"}", null, block: _block, seq: 1);
        Assert.Equal((1L, 1L), (T().Differences, T().ByKind[DifferenceKind.BeforeImage]));
    }

    private static string Id(int id) => $"{{\"id\":{id}}}";
    private static string Values(int id, string v) => $"{{\"id\":{id},\"v\":\"{v}\"}}";

    /// <summary>The table's first load has left key 2 one where a row may have stayed (row 1 moved there and on, or two alike rows exchanged keys).</summary>
    private void MaybeOnTwo()
    {
        Marker("begin");
        Change("u", Id(2), Values(1, "x"), Values(2, "x"), block: ++_block, seq: 0);
        Change("u", Id(1), Values(2, "x"), Values(1, "x"), block: _block, seq: 1);
        Marker("end", rows: 0);
    }

    /// <summary>
    /// Once the stream has told more about a key where a row may have stayed, a loss on it shows as it did before such a row was kept. Found by a
    /// review of that change: every row that left the key in the same transaction set the mark again, though at most one may have been there besides
    /// the row that came, and a row that came onto a key where one may not be took it for a key nothing was known about, so a before image that was
    /// neither row passed without a word. In each story the key has no row in any history, or the before image is of no row that can be there.
    /// </summary>
    [Theory]
    [InlineData("two leave, a load")]                // one row came, two alike left: none is there; its insert is lost, and the next load reads it
    [InlineData("two leave, an update")]             // the same, and an update of the row shows the lost insert
    [InlineData("two leave, another comes and goes")] // and a row moves onto the empty key and away again: nothing may be there unseen any more
    [InlineData("inserted and deleted")]             // where a row may not be, one is inserted and deleted: none is there; its insert is lost, an update shows it
    [InlineData("inserted and deleted, the other leaves")] // and then the row that may not be there leaves: it was not there, or it had left when the other came
    [InlineData("inserted, an update of neither")]   // inserted, and an update in between is lost: the next before image is neither row
    [InlineData("inserted, a delete of neither")]
    [InlineData("moved there, on as neither")]       // a row moves there, an update in between is lost, and it moves on
    public void What_the_stream_tells_of_a_key_where_a_row_may_have_stayed_is_not_passed_over(string story)
    {
        switch (story)
        {
            case "two leave, a load" or "two leave, an update" or "two leave, another comes and goes":
                Marker("begin");
                Change("u", Id(2), Values(1, "x"), Values(2, "x"), block: ++_block, seq: 0);
                Change("d", Id(2), Values(2, "x"), null, block: _block, seq: 1);
                Change("d", Id(2), Values(2, "x"), null, block: _block, seq: 2);
                if (story == "two leave, another comes and goes")
                {
                    Change("u", Id(2), Values(3, "x"), Values(2, "x"), block: _block, seq: 3);
                    Change("d", Id(2), Values(2, "x"), null, block: _block, seq: 4);
                }
                Marker("end", rows: 0);
                Assert.True((T().Differences, T().RowsInState) == (0, 0), _v.Report().ToText()); // none is there
                // the insert of row 2 is lost
                if (story == "two leave, an update")
                {
                    Change("u", Id(2), Values(2, "x"), Values(2, "y"));
                    Assert.True((T().Differences, T().ByKind[DifferenceKind.RowNotThere]) == (1, 1), _v.Report().ToText());
                    break;
                }
                Marker("begin", "L2");
                Row(Id(2), Values(2, "x"), "L2");
                Marker("end", "L2", rows: 1);
                Assert.True((T().Differences, T().ByKind[DifferenceKind.LoadRowNotInStream]) == (1, 1), _v.Report().ToText());
                break;
            case "inserted and deleted":
                MaybeOnTwo();
                Change("c", Id(2), null, Values(2, "a"), block: ++_block, seq: 0);
                Change("d", Id(2), Values(2, "a"), null, block: _block, seq: 1);
                Change("c", Id(7), null, Values(7, "q"));
                Assert.True((T().Differences, T().RowsInState) == (0, 2), _v.Report().ToText()); // rows 1 and 7
                // the insert of row 2 "a" is lost
                Change("u", Id(2), Values(2, "a"), Values(2, "b"));
                Assert.True((T().Differences, T().ByKind[DifferenceKind.RowNotThere]) == (1, 1), _v.Report().ToText());
                break;
            case "inserted and deleted, the other leaves":
                MaybeOnTwo();
                Change("c", Id(2), null, Values(2, "a"), block: ++_block, seq: 0);
                Change("d", Id(2), Values(2, "a"), null, block: _block, seq: 1);
                Change("d", Id(2), Values(2, "x"), null, block: _block, seq: 2);
                Assert.True((T().Differences, T().ByKind[DifferenceKind.RowNotThere]) == (1, 1), _v.Report().ToText());
                break;
            case "inserted, an update of neither":
                MaybeOnTwo();
                Change("c", Id(2), null, Values(2, "a"), block: ++_block, seq: 0);
                // a -> b is lost
                Change("u", Id(2), Values(2, "b"), Values(2, "c"), block: _block, seq: 1);
                Change("c", Id(7), null, Values(7, "q"));
                Assert.True((T().Differences, T().ByKind[DifferenceKind.BeforeImage]) == (1, 1), _v.Report().ToText());
                break;
            case "inserted, a delete of neither":
                MaybeOnTwo();
                Change("c", Id(2), null, Values(2, "a"), block: ++_block, seq: 0);
                // a -> b is lost
                Change("d", Id(2), Values(2, "b"), null, block: _block, seq: 1);
                Change("c", Id(7), null, Values(7, "q"));
                Assert.True((T().Differences, T().ByKind[DifferenceKind.BeforeImage]) == (1, 1), _v.Report().ToText());
                // and the key is empty: an insert is no missing delete
                Change("c", Id(2), null, Values(2, "n"));
                Change("c", Id(8), null, Values(8, "q"));
                Assert.True(T().Differences == 1, _v.Report().ToText());
                break;
            default:
                MaybeOnTwo();
                Change("c", Id(5), null, Values(5, "y"));
                Change("u", Id(2), Values(5, "y"), Values(2, "y"), block: ++_block, seq: 0);
                // y -> z is lost
                Change("u", Id(5), Values(2, "z"), Values(5, "z"), block: _block, seq: 1);
                Change("c", Id(7), null, Values(7, "q"));
                Assert.True((T().Differences, T().ByKind[DifferenceKind.BeforeImage]) == (1, 1), _v.Report().ToText());
                // where the stream says it left, nothing stays: the next load does not read key 2
                Marker("begin", "L2");
                foreach (var (key, v) in new[] { (1, "x"), (5, "z"), (7, "q") }) Row(Id(key), Values(key, v), "L2");
                Marker("end", "L2", rows: 3);
                Assert.True(T().Differences == 1, _v.Report().ToText());
                break;
        }
    }

    /// <summary>Where a row may have stayed and the load that ran meanwhile did not read it, it was not there (<see cref="Whether_a_row_stays_where_a_row_came_and_left_as_itself_during_a_load_is_told_when_it_ends"/>):
    /// a row alike inserted there and one alike leaving in the same transaction leave the key empty, so a row of the next load there is an insert that
    /// is missing; and a row leaving it with the values of the one that may have stayed is a change of a row whose arrival is missing. Before a review
    /// of fix4 the doubt outlasted the load, and each passed as undecided (the load here reads none of the rows, which the miner does not do since
    /// d706328: it reads a chunk again after such a transaction).</summary>
    [Theory]
    [InlineData("inserted alike, one leaves", true)]
    [InlineData("inserted alike, one leaves", false)]
    [InlineData("moved there alike, one leaves", true)]
    [InlineData("moved there alike, one leaves", false)]
    [InlineData("moved there, the one that may not be leaves", true)]
    public void Alike_rows_that_come_and_go_where_a_row_may_have_stayed_and_its_load_did_not_read_it_are_judged_on_an_empty_key(string story, bool loadReadsIt)
    {
        MaybeOnTwo();
        var table = new List<(int, string)> { (1, "x") };
        switch (story)
        {
            case "inserted alike, one leaves":
                Change("c", Id(2), null, Values(2, "x"), block: ++_block, seq: 0);
                Change("d", Id(2), Values(2, "x"), null, block: _block, seq: 1);
                if (loadReadsIt) table.Add((2, "x"));
                break;
            case "moved there alike, one leaves":
                Change("c", Id(5), null, Values(5, "x"));
                Change("u", Id(2), Values(5, "x"), Values(2, "x"), block: ++_block, seq: 0);
                Change("u", Id(6), Values(2, "x"), Values(6, "x"), block: _block, seq: 1);
                table.Add((6, "x"));
                if (loadReadsIt) table.Add((2, "x"));
                break;
            default:
                // a heap's two rows exchange keys: row 5 comes to 2 while the row there moves on to 6
                Change("c", Id(5), null, Values(5, "y"));
                Change("u", Id(2), Values(5, "y"), Values(2, "y"), block: ++_block, seq: 0);
                Change("u", Id(6), Values(2, "x"), Values(6, "x"), block: _block, seq: 1);
                table.AddRange([(2, "y"), (6, "x")]);
                break;
        }
        Marker("begin", "L2");
        foreach (var (key, v) in table) Row(Id(key), Values(key, v), "L2");
        Marker("end", "L2", rows: table.Count);
        // the row that left key 2 is taken for the one the state had there (2y, which came), so the state lacks it and the next load's row of it is a
        // second difference, as at 826b5bd
        var moved = story.StartsWith("moved there, the one", StringComparison.Ordinal);
        Assert.True(T().Differences == (!loadReadsIt ? 0 : moved ? 2 : 1) && T().RowsInState == table.Count, _v.Report().ToText());
        if (loadReadsIt) Assert.Equal(1L, T().ByKind[moved ? DifferenceKind.BeforeImage : DifferenceKind.LoadRowNotInStream]);
    }

    /// <summary>The oracle of <see cref="StreamVerifierProperties.Nothing_is_missed"/> sees what the stream tells of a key where a row may have stayed
    /// (<see cref="What_the_stream_tells_of_a_key_where_a_row_may_have_stayed_is_not_passed_over"/>), so that property asks the verifier for it, and the
    /// verifier says the same of the same messages. The load that ran meanwhile and did not read the row says it was not there (since a review of fix4,
    /// for both: before, "exchanged", "inserted alike, one leaves" and "moved there, the one that may not be leaves" were nothing anybody could see).</summary>
    [Theory]
    [InlineData("two leave, a load", true)]
    [InlineData("two leave, another comes and goes", true)]
    [InlineData("inserted and deleted", true)]
    [InlineData("inserted and deleted, the other leaves", true)]
    [InlineData("inserted, a delete of neither", true)]
    [InlineData("moved there, on as neither", true)]
    [InlineData("exchanged", true)] // the next load reads both rows: row 2's insert is missing
    [InlineData("inserted alike, one leaves", true)]
    [InlineData("moved there, the one that may not be leaves", true)]
    [InlineData("moved there alike, updated", false)] // which of the two is updated nobody can tell (found by Nothing_is_missed: the oracle took the first)
    public void The_oracle_sees_the_same_on_a_key_where_a_row_may_have_stayed(string story, bool seen)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("v", ColType.Text)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (oracle, verifier, block, n) = (new Oracle(), new StreamVerifier(), 0x10, 0);
        void Add(Ev e)
        {
            e.Id = e.IsChange ? $"{e.CommitLsn}:{e.Seq}" : $"m{n}";
            oracle.Add(e);
            verifier.Add(e.Subject, e.Payload, e.Id, (ulong)++n);
        }
        static List<(string, string)> Key(int id) => [("id", id.ToString(CultureInfo.InvariantCulture))];
        static List<(string, string)>? Image(int id, string? v) => v is null ? null : [("id", id.ToString(CultureInfo.InvariantCulture)), ("v", $"\"{v}\"")];
        // the before image is of row `from`; seq > 0: in the transaction of the change before
        void Change(char op, int key, int from, string? before, string? after, int seq = 0)
        {
            if (seq == 0) block++;
            var lsn = $"0000002A:{block:X8}:0001";
            Add(new Ev { Table = t, Incarnation = "i1", Op = op, Key = Key(key), Before = Image(from, before), After = Image(key, after), Lsn = lsn, CommitLsn = lsn, Seq = seq });
        }
        void Load(string load, params (int Key, string V)[] rows)
        {
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = load, Phase = "begin" });
            foreach (var (key, v) in rows) Add(new Ev { Table = t, Incarnation = "i1", Op = 'r', Key = Key(key), After = Image(key, v), Snapshot = load });
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = load, Phase = "end", Rows = rows.Length });
        }
        if (story.StartsWith("two leave", StringComparison.Ordinal))
        {
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "begin" });
            Change('u', 2, 1, "x", "x");
            Change('d', 2, 2, "x", null, seq: 1);
            Change('d', 2, 2, "x", null, seq: 2);
            if (story == "two leave, another comes and goes")
            {
                Change('u', 2, 3, "x", "x", seq: 3);
                Change('d', 2, 2, "x", null, seq: 4);
            }
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "end", Rows = 0 });
            Load("L2", (2, "x")); // its insert was lost
        }
        else
        {
            // key 2 may have a row "x" (MaybeOnTwo)
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "begin" });
            Change('u', 2, 1, "x", "x");
            Change('u', 1, 2, "x", "x", seq: 1);
            Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "end", Rows = 0 });
            switch (story)
            {
                case "inserted and deleted":
                    Change('c', 2, 2, null, "a");
                    Change('d', 2, 2, "a", null, seq: 1);
                    Change('u', 2, 2, "a", "b"); // the insert of "a" in between was lost
                    break;
                case "inserted and deleted, the other leaves":
                    Change('c', 2, 2, null, "a");
                    Change('d', 2, 2, "a", null, seq: 1);
                    Change('d', 2, 2, "x", null, seq: 2);
                    break;
                case "inserted, a delete of neither":
                    Change('c', 2, 2, null, "a");
                    Change('d', 2, 2, "b", null, seq: 1);
                    break;
                case "moved there, on as neither":
                    Change('c', 5, 5, null, "y");
                    Change('u', 2, 5, "y", "y");
                    Change('u', 5, 2, "z", "z", seq: 1);
                    break;
                case "exchanged":
                    Load("L2", (1, "x"), (2, "x"));
                    break;
                case "inserted alike, one leaves":
                    Change('c', 2, 2, null, "x");
                    Change('d', 2, 2, "x", null, seq: 1);
                    Load("L2", (1, "x"), (2, "x"));
                    break;
                case "moved there alike, updated":
                    Change('c', 5, 5, null, "x");
                    Change('u', 2, 5, "x", "x");
                    Change('u', 2, 2, "x", "x", seq: 1);
                    Load("L2", (1, "x"), (2, "x"));
                    break;
                default:
                    Change('c', 5, 5, null, "y");
                    Change('u', 2, 5, "y", "y");
                    Change('u', 6, 2, "x", "x", seq: 1);
                    Load("L2", (1, "x"), (2, "y"), (6, "x"));
                    break;
            }
            Change('c', 7, 7, null, "q"); // the transaction before is over
        }
        Assert.True((oracle.Seen is not null) == seen, $"the oracle sees: {oracle.Seen ?? "nothing"}");
        Assert.True((verifier.Differences > 0) == seen, verifier.Report().ToText());
    }

    /// <summary>
    /// The counterexample of the .NET 11 step (Verify run 2, <see cref="StreamVerifierProperties.Nothing_is_missed"/>, "dropped-l"), as a story. While
    /// the table's first load runs, key 2 is left one where a row may not be (row 1 moved there and back, or two alike rows exchanged keys). Then one
    /// transaction inserts a row on key 2 and moves row 5 onto it, and a row whose before image fits both leaves key 2 for 6. Each of the two images
    /// shows a value the other does not (one is unavailable), so which of them left nobody can tell from the before image: the row that stays may be
    /// either. The oracle took the last row that came for the one that left, and so the other one's values for known; the delete of the row that
    /// stays (row 5, whose update had set b to 7, unavailable in its image) was then seen as a change the stream lost, in a correct stream. With the
    /// two rows' values exchanged ("swapped", the same images after) taking the first row that came fails the same way. A before image that fits
    /// neither is still seen. The verifier takes the row that was on the key when the other came for the one that leaves (as nats.md's recipe takes
    /// the first row set aside that is the before image: SQL Server changes a row once in a statement and has the key unique at its end, so the row
    /// that was there leaves before anything else happens on that key); swapped, it reports the delete as one of a row whose change is missing.
    /// </summary>
    [Theory]
    [InlineData("in order", 0, 7, false, 0)]
    [InlineData("swapped", 0, 7, false, 1)]
    [InlineData("in order", 5, 5, true, 1)]
    [InlineData("swapped", 5, 5, true, 1)]
    public void Which_of_two_rows_alike_in_a_before_image_left_is_not_taken_for_known(string order, int a, int b, bool seen, int reported)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("a", ColType.Int), new SimCol("b", ColType.Int)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (oracle, verifier, block, n) = (new Oracle(), new StreamVerifier(), 0x10, 0);
        void Add(Ev e)
        {
            e.Id = e.IsChange ? $"{e.CommitLsn}:{e.Seq}" : $"m{n}";
            oracle.Add(e);
            verifier.Add(e.Subject, e.Payload, e.Id, (ulong)++n);
        }
        static string Json(int? v) => v is { } x ? x.ToString(CultureInfo.InvariantCulture) : "{\"unavailable\":true}";
        static List<(string, string)>? Image(int id, int? a, int? b, bool none = false) => none ? null : [("id", Json(id)), ("a", Json(a)), ("b", Json(b))];
        // seq > 0: in the transaction of the change before
        void Change(char op, int key, List<(string, string)>? before, List<(string, string)>? after, int seq = 0)
        {
            if (seq == 0) block++;
            var lsn = $"0000002A:{block:X8}:0001";
            Add(new Ev { Table = t, Incarnation = "i1", Op = op, Key = [("id", Json(key))], Before = before, After = after, Lsn = lsn, CommitLsn = lsn, Seq = seq });
        }
        Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "begin" });
        Change('u', 2, Image(1, 1, 1), Image(2, 1, 1));
        Change('u', 1, Image(2, 1, 1), Image(1, 1, 1), seq: 1);
        Change('c', 5, null, Image(5, 0, 0));
        // the inserted row shows b, the moved one a (or the other way round); the row that leaves fits both
        var (inserted, moved) = order == "in order" ? (Image(2, null, 0), Image(2, 0, null)) : (Image(2, 0, null), Image(2, null, 0));
        Change('c', 2, null, inserted);
        Change('u', 2, Image(5, 0, 0), moved, seq: 1);
        Change('u', 6, Image(2, 0, 0), Image(6, 0, 0), seq: 2);
        Change('d', 2, Image(2, a, b), null);
        Change('c', 9, null, Image(9, 0, 0)); // the transaction before is over
        Assert.True((oracle.Seen is not null) == seen, $"the oracle sees: {oracle.Seen ?? "nothing"}");
        Assert.True(verifier.Differences == reported && verifier.Report().Tables.Single().ByKind[DifferenceKind.BeforeImage] == reported, verifier.Report().ToText());
    }

    /// <summary>
    /// Plays a story on a table whose first load runs meanwhile, to the oracle of <see cref="StreamVerifierProperties.Nothing_is_missed"/> and to the
    /// verifier alike. Transactions are parted by " / ", their changes by spaces: "c2x" inserts row 2 with v "x", "d2x" deletes it (its before image),
    /// "u5x>2x" changes row 5 "x" into row 2 "x"; "r2x" in place of a transaction is a row that load reads. Then that load ends, having read those rows,
    /// and what follows " | " comes after its end (the table is complete then). A second load reads <paramref name="table"/> ("2x 3y"). What each said
    /// before the second load and after it.
    /// </summary>
    private static (string? SeenFirst, TableReport First, string? Seen, TableReport Last, string Text) Play(string story, string table, VerifierOptions? options = null)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("v", ColType.Text)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (oracle, verifier, block, n) = (new Oracle(), new StreamVerifier(options), 0x10, 0);
        void Add(Ev e)
        {
            e.Id = e.IsChange ? $"{e.CommitLsn}:{e.Seq}" : $"m{n}";
            oracle.Add(e);
            verifier.Add(e.Subject, e.Payload, e.Id, (ulong)++n);
        }
        static List<(string, string)> Key(char id) => [("id", new string(id, 1))];
        static List<(string, string)> Image(char id, char v) => [("id", new string(id, 1)), ("v", $"\"{v}\"")];
        void Marker(string load, string phase, long rows = -1) => Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = load, Phase = phase, Rows = rows });
        Marker("L1", "begin");
        var parts = story.Split(" | ");
        var loaded = 0;
        for (var part = 0; part < parts.Length; part++)
        {
            if (part == 1) Marker("L1", "end", rows: loaded);
            foreach (var transaction in parts[part].Split(" / "))
            {
                if (transaction.StartsWith('r'))
                {
                    foreach (var r in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
                        Add(new Ev { Table = t, Incarnation = "i1", Op = 'r', Key = Key(r[1]), After = Image(r[1], r[2]), Snapshot = "L1" });
                    loaded += transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries).Length;
                    continue;
                }
                var lsn = $"0000002A:{++block:X8}:0001";
                var seq = 0;
                foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
                {
                    var e = new Ev { Table = t, Incarnation = "i1", Op = c[0], Lsn = lsn, CommitLsn = lsn, Seq = seq++ };
                    if (c[0] == 'c') (e.Key, e.After) = (Key(c[1]), Image(c[1], c[2]));
                    else if (c[0] == 'd') (e.Key, e.Before) = (Key(c[1]), Image(c[1], c[2]));
                    else (e.Key, e.Before, e.After) = (Key(c[4]), Image(c[1], c[2]), Image(c[4], c[5]));
                    Add(e);
                }
            }
        }
        if (parts.Length == 1) Marker("L1", "end", rows: loaded);
        var (seenFirst, first, firstText) = (oracle.Seen, verifier.Report().Tables.Single(), verifier.Report().ToText());
        var read = table.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        Marker("L2", "begin");
        foreach (var r in read) Add(new Ev { Table = t, Incarnation = "i1", Op = 'r', Key = Key(r[0]), After = Image(r[0], r[1]), Snapshot = "L2" });
        Marker("L2", "end", rows: read.Length);
        return (seenFirst, first, oracle.Seen, verifier.Report().Tables.Single(),
            $"the oracle sees: {seenFirst ?? "nothing"}, after the second load: {oracle.Seen ?? "nothing"}\nafter the first load:\n{firstText}\nafter the second:\n{verifier.Report().ToText()}");
    }

    /// <summary>
    /// A row came onto a key nothing was known about: inserted (a MERGE on a heap logs that insert before the delete of the row that had the key,
    /// 138aaa9) or moved there (9baae53). Once the stream has said who was on that key, nothing unseen is supposed there again in the transaction: the
    /// row unseen left, the row that came left as itself, or the row the stream had there left first. And a row inserted there that leaves with its
    /// own values is the one inserted, not one that may not be there. Found with the merge of 138aaa9 into the corrections of 7a72fab: for an insert
    /// the doubt came back on such a key, so a before image of no row that can be there passed (or showed only at the next load, as another kind),
    /// and a row was kept as one that may not be there on a key that can hold none, so a lost insert of it passed without a word. The stories with
    /// "u" were so on next too. The property's oracle did the same. Each story: its first difference, at once ("now") or at the next load ("load"), or
    /// none ("no"), from the verifier and from the oracle.
    /// </summary>
    [Theory]
    [InlineData("c2x d2x", "2x", "load")]                                   // inserted and deleted again: no row; its insert, lost later, shows
    [InlineData("c2x u2x>3x", "2x 3x", "load")]                             // inserted and moved on: the same
    [InlineData("c2x d2x d2x", "2x", "RowNotThere, then load")]             // and a row alike left after it: none is there, so no row could (below)
    [InlineData("c2x d2x d2x", "", "RowNotThere")]                          // its insert in between is lost, and the table ends without the row
    [InlineData("c2m d2q d2m c2x d2x", "2x", "load")]                       // the row unseen left, then the one inserted: nothing unseen is there now
    [InlineData("c2m d2q d2m c2n d2r", "", "now")]
    [InlineData("c2x d2x c2y d2y c2z d2w", "", "now")]
    [InlineData("c2x / d2x c2x d2x", "2x", "load")]                         // the row the stream had left first
    [InlineData("c2x / d2x c2a d2b", "", "now")]
    [InlineData("c2x / d2x / c2x d2x", "2x", "load")]                       // or in a transaction before
    [InlineData("c2b / c1a / u1a>2a u2a>3a d2b c2n d2q", "", "now")]        // the row the stream had left after the one that came
    [InlineData("c2m d2q u2m>2n d2r", "", "now")]                           // the row unseen left, the one inserted was updated
    [InlineData("c5m / c6x / u5m>2m d2q d2m u6x>2x d2x", "2x", "load")]     // the same where the rows moved there
    [InlineData("c5m / c6n / u5m>2m d2q d2m u6n>2n d2r", "", "now")]
    [InlineData("c2x / c5x / d2x u5x>2x d2x", "2x", "load")]
    [InlineData("c5x / c6y / c7z / u5x>2x d2x u6y>2y d2y u7z>2z d2w", "", "now")] // one moved there may not be; the next leaves as itself
    [InlineData("c2m d2b / r2m", "2m", "no")]                               // a MERGE inserts onto the key of a row unseen that it deletes (138aaa9)
    [InlineData("c2m u2b>3b / r2m r3b", "2m 3b", "no")]                     // or moves on (the load reads the rows after it, as the miner does)
    [InlineData("c3c u3c>6c", "6c", "no")]                                  // an insert whose key changes, on a heap (KeyChangeTests)
    [InlineData("c3c d3c c6c", "6c", "no")]                                 // the same on a clustered key
    [InlineData("c2x u2x>2y", "2y", "no")]                                  // inserted and updated
    [InlineData("u1x>2x u2x>1x / r1x r2x", "1x 2x", "no")]                  // alike rows exchanged keys
    [InlineData("u1x>2x u2x>1x", "1x", "no")]                               // or one changed and changed back: the same messages (9baae53)
    [InlineData("u1x>2x u2x>1x / c5x / c6y / u5x>2x u6y>2y u2x>7x", "1x 2y 7x", "no")] // two came where one may not be, one alike left: one that came
    // the row unseen left first, and no row had come yet (a review of heapkey): an insert there has no row unseen beside it either
    [InlineData("d2q c2a d2b", "", "now")]                                  // the update of 2a to 2b in between is lost
    [InlineData("u2q>3q c2a d2b", "3q", "now")]
    [InlineData("d2q c2a u2b>3b", "3b", "now")]
    [InlineData("d2y u3x>2x d2x | d2x", "", "RowNotThere")]                 // nor is a row that moved there, and left, one that may not be there
    [InlineData("d2y u3x>2x d2x | u2x>2y", "2y", "RowNotThere")]
    [InlineData("d2y u3x>2x d2x", "2x", "load")]
    [InlineData("u2y>1y u3x>2x u2x>3x | d2x", "1y 3x", "RowNotThere")]      // the same with moves only
    [InlineData("d2y u3x>2x d2x | c2x d2x", "", "no")]                      // the histories with the insert: nothing to say
    [InlineData("d2y u3x>2x d2x", "", "no")]
    // a key emptied in the transaction holds no row: a before image of one there is of a row whose arrival is lost (a review of heapkey)
    [InlineData("r2x / d2x u2x>5x d5x", "5x", "RowNotThere")]               // the insert of 2x again before it moved is lost
    [InlineData("r2x / d2x d2x", "", "RowNotThere")]
    [InlineData("r2x / d2x c2x u2x>5x d5x / r5x", "5x", "no")]              // the history with that insert
    [InlineData("r2x / d2x c2x d2x", "", "no")]
    [InlineData("c9z / d2q d2q", "9z", "RowNotThere")]
    public void Once_the_stream_has_said_who_was_on_a_key_nothing_unseen_is_supposed_there_again(string story, string table, string shows)
    {
        var (seenFirst, first, seen, last, text) = Play(story, table);
        switch (shows)
        {
            case "now":
                Assert.True(first.Differences == 1 && first.ByKind[DifferenceKind.BeforeImage] == 1 && seenFirst is not null, text);
                break;
            case "RowNotThere":
                Assert.True(first.Differences == 1 && first.ByKind[DifferenceKind.RowNotThere] == 1 && seenFirst is not null, text);
                break;
            case "RowNotThere, then load":
                // and the row the table has the next load reads is one the stream never inserted
                Assert.True(first.Differences == 1 && first.ByKind[DifferenceKind.RowNotThere] == 1 && seenFirst is not null && last.Differences == 2 && last.ByKind[DifferenceKind.LoadRowNotInStream] == 1, text);
                break;
            case "load":
                Assert.True(first.Differences == 0 && last.Differences == 1 && last.ByKind[DifferenceKind.LoadRowNotInStream] == 1 && seenFirst is null && seen is not null, text);
                break;
            default:
                Assert.True(last.Differences == 0 && last.Verdict == Verdict.Verified && seen is null, text);
                break;
        }
    }

    /// <summary>
    /// A stream whose first message of a database is a change may have lost the beginning of that change's transaction (its head is gone: limits, or a
    /// consumer that came later). There a key the stream saw emptied may hold a row that came in the part that is gone: a heap's rows 1 and 2 shifted
    /// (u 1a>2a gone, then u 2b>3b) and row a moved on (u 2a>5a). Nothing is said of a before image on such a key in that transaction; in any later one
    /// it is a row whose arrival is lost. Oracle and verifier alike.
    /// </summary>
    [Theory]
    [InlineData("u2b>3b u2a>5a", false)]
    [InlineData("u2b>3b d2a", false)]
    [InlineData("c9z / u2b>3b u2a>5a", true)]
    [InlineData("c9z / u2b>3b d2a", true)]
    [InlineData("u2b>3b / u2a>5a", false)]       // and in a transaction after it: that key is not remembered as emptied either
    [InlineData("c9z / u2b>3b / u2a>5a", true)]  // emptied in a transaction that is whole: the row's arrival is lost
    public void A_key_emptied_in_a_transaction_whose_beginning_the_stream_may_not_hold_is_not_taken_for_empty(string story, bool reported)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("v", ColType.Text)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (oracle, verifier, block, n) = (new Oracle(), new StreamVerifier(), 0x10, 0);
        static List<(string, string)> Key(char id) => [("id", new string(id, 1))];
        static List<(string, string)> Image(char id, char v) => [("id", new string(id, 1)), ("v", $"\"{v}\"")];
        foreach (var transaction in story.Split(" / "))
        {
            var lsn = $"0000002A:{++block:X8}:0001";
            var seq = 3; // not the first change of its transaction
            foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                var e = new Ev { Table = t, Incarnation = "i1", Op = c[0], Lsn = lsn, CommitLsn = lsn, Seq = seq++ };
                if (c[0] == 'c') (e.Key, e.After) = (Key(c[1]), Image(c[1], c[2]));
                else if (c[0] == 'd') (e.Key, e.Before) = (Key(c[1]), Image(c[1], c[2]));
                else (e.Key, e.Before, e.After) = (Key(c[4]), Image(c[1], c[2]), Image(c[4], c[5]));
                e.Id = $"{e.CommitLsn}:{e.Seq}";
                oracle.Add(e);
                verifier.Add(e.Subject, e.Payload, e.Id, (ulong)++n);
            }
        }
        var report = verifier.Report();
        Assert.True((verifier.Differences > 0) == reported && (oracle.Seen is not null) == reported, $"the oracle sees: {oracle.Seen ?? "nothing"}\n{report.ToText()}");
        if (reported) Assert.True(report.Tables.Single().ByKind[DifferenceKind.RowNotThere] == 1, report.ToText());
    }

    /// <summary>
    /// A row inserted onto a key nothing is known about may have a row unseen there whose own change follows in the transaction (a MERGE on a heap logs
    /// the insert first: 138aaa9), so "c2x d2y" is taken for that, and the row inserted stays. If a load of the table runs meanwhile, that load tells: the
    /// miner reads a chunk again where a transaction committed while it was read brought a row onto a key and a row left that key (design.md, section 4),
    /// so on a heap the load reads the row after the transaction, or read the row unseen before it (then it was not unseen). A row that stands only on
    /// that supposition and the load did not read is not there, and its end says so (RowNotInLoad): on a clustered key the stream lost the insert's
    /// update. Before, it showed only at a later load or insert on the key, and with one load never (a review of fix4, on the stop rule's "unless"
    /// side: 826b5bd reported a BeforeImage at the delete; this test was A_change_lost_between_an_insert_and_the_next_change_of_its_row_before_a_first_load_ends_shows_later).
    /// With no load running it shows at the end of the first load, as any row the stream has and a load does not read. The histories without the loss,
    /// with the load reading as the miner does, say nothing.
    /// </summary>
    [Theory]
    [InlineData("c2x d2y", "", "RowNotInLoad")]                     // the first load does not read row 2
    [InlineData("c2x d2y | c2x", "2x", "RowNotInLoad")]             // and a row inserted there later is no missing delete
    [InlineData("c2x u2y>3y", "3y", "RowNotInLoad")]                // the row unseen moved on
    [InlineData("c2x u2y>2x", "2x", "RowAlreadyThere")]             // the row updated: the row unseen would have been there twice
    [InlineData("c2x d2y / r2x", "2x", "no")]                       // a heap's MERGE, the load reading the chunk after it
    [InlineData("c2x u2y>3y / r2x r3y", "2x 3y", "no")]
    [InlineData("r2y / c2x d2y", "2x", "no")]                       // or before it: the row was not unseen
    [InlineData("c2x d2x / c2a d2b", "2a", "RowNotInLoad")]         // a key not remembered as emptied, the insert of 2b in between lost
    public void A_change_lost_between_an_insert_and_the_next_change_of_its_row_during_a_load_is_told_when_it_ends(string story, string table, string shows)
    {
        var (_, first, _, last, text) = Play(story, table);
        if (shows == "no") Assert.True(last.Differences == 0 && last.Verdict == Verdict.Verified, text);
        else
        {
            var kind = Enum.Parse<DifferenceKind>(shows);
            Assert.True(first.Differences == 1 && first.ByKind[kind] == 1 && first.Verdict == Verdict.Different, text);
            Assert.True(last.Differences == 1, text); // and the next load has nothing more to say
        }
    }

    /// <summary>
    /// Told at once where the verifier is told that the table's key is the clustered index (<see cref="VerifierOptions.ClusteredKeys"/>, --clustered-keys;
    /// the stream does not say it): no row can be unseen on a key a row is inserted onto there (a MERGE cannot log its insert before the delete of the
    /// row that has the key), so "c2x d2y" is an insert whose update is lost, a BeforeImage at the delete as at 826b5bd, also with no load running; and a
    /// key a row inserted and deleted again emptied is remembered as empty, so a lost insert there shows (a review of fix4: before, both showed at the
    /// next load at best). Listed as "*" or by name in any database. A table not listed is as before (above), and a heap listed gets the false
    /// difference for the MERGE that inserts first ("c2x d2y" in a correct stream).
    /// </summary>
    [Theory]
    [InlineData("c2x d2y", "dbo.t", "BeforeImage")]
    [InlineData("c2x u2y>2z", "*", "BeforeImage")]
    [InlineData("c9z / c1a d1a / u1b>1c", "DBO.T", "RowNotThere")]      // the insert of 1b between the transactions is lost
    [InlineData("c9z / c1a d1a / r1b", "dbo.t", "LoadRowNotInStream")]
    [InlineData("c2x d2y", "dbo.other", "no")]                          // not listed: the end of the load tells
    [InlineData("c9z / c1a d1a / u1b>1c", "", "no")]
    public void A_change_lost_after_an_insert_on_a_key_the_verifier_is_told_is_clustered_is_told_at_once(string story, string clustered, string shows)
    {
        var options = new VerifierOptions { ClusteredKeys = clustered.Length == 0 ? [] : [clustered] };
        var (_, first, _, _, text) = Play(story, story.Contains('r', StringComparison.Ordinal) ? "1b 9z" : "", options);
        if (shows == "no") Assert.True(first.ByKind[DifferenceKind.BeforeImage] == 0 && first.ByKind[DifferenceKind.RowNotThere] == 0 && first.ByKind[DifferenceKind.LoadRowNotInStream] == 0, text);
        else Assert.True(first.ByKind[Enum.Parse<DifferenceKind>(shows)] == 1, text);
    }

    /// <summary>
    /// A row that moved onto a key nothing was known about and left it again as itself while a load of the table runs is kept as one that may not be there
    /// (two alike rows that exchange their keys publish the same). That load tells which: a row there after the transaction is read after it (the miner
    /// reads a chunk again where a transaction committed while it was read brought a row onto a key and a row left that key, design.md, section 4), so
    /// one the load does not read was not there. Before, the doubt outlasted the load, and a lost insert of a row alike on that key, then its delete or
    /// the next load's row of it, passed and the table ended verified; 826b5bd reported both (RowNotThere, LoadRowNotInStream). A review of fix4, on the
    /// stop rule's "unless" side (this test was A_row_kept_as_one_that_may_not_be_there_where_no_row_can_be_is_not_told).
    /// </summary>
    [Theory]
    [InlineData("u2y>1y u3y>2y u1y>2y u2y>3y | d1y", "2y 3y", "RowNotThere")]       // the lost insert's row deleted
    [InlineData("u2y>1y u3y>2y u1y>2y u2y>3y", "1y 2y 3y", "LoadRowNotInStream")]   // the next load reads it
    [InlineData("c3y / u1x>4x u2x>3x u3y>2y d3x d4x | d4x", "2y", "RowNotThere")]   // three rows rotate, the two alike are deleted; a lost insert of 4x deleted
    [InlineData("u1x>2x u2x>1x | d2x", "1x", "RowNotThere")]                         // one row moved there and back
    [InlineData("u1x>2x u2x>1x", "1x 2x", "LoadRowNotInStream")]
    [InlineData("u2y>1y u3y>2y u1y>2y u2y>3y", "2y 3y", "no")]                      // the same without the loss
    [InlineData("u1x>2x u2x>1x", "1x", "no")]
    [InlineData("u1x>2x u2x>1x / r1x r2x", "1x 2x", "no")]                           // two alike rows exchanged keys: the load reads both after it
    public void Whether_a_row_stays_where_a_row_came_and_left_as_itself_during_a_load_is_told_when_it_ends(string story, string table, string shows)
    {
        var (_, first, _, last, text) = Play(story, table);
        if (shows == "no") Assert.True(last.Differences == 0 && last.Verdict == Verdict.Verified, text);
        else
        {
            var kind = Enum.Parse<DifferenceKind>(shows);
            Assert.True(last.Differences == 1 && last.ByKind[kind] == 1 && last.Verdict == Verdict.Different, text);
            if (story.Contains('|', StringComparison.Ordinal)) Assert.True(first.Differences == 1, text); // at the change, before the next load
        }
    }

    /// <summary>
    /// Reported although it may be a correct stream (a false difference kept, design.md): in a database's first transaction in the stream a row may have
    /// come onto a key in the part that is gone, and the stream saying the key was emptied, then another row coming there, then a row unlike it leaving
    /// ("d2q c2a d2b": the cut part inserted 2b, a heap's MERGE inserts 2a and deletes 2b) is a BeforeImage. Found by the property's generator once it cut
    /// a stream's head inside a transaction. Not withheld: on a clustered key the same messages are a lost update, which 826b5bd reported, and a
    /// verifier that supposed the row unseen there passed the property's oracle's loss of the insert (the stop rule). Pinned so that a change shows here.
    /// </summary>
    [Theory]
    [InlineData("d2q c2a d2b", true)]
    [InlineData("d0q u2x>0x u0y>2y", true)]
    [InlineData("c9z / d2q c2a d2b", true)]
    [InlineData("c9z / d0q u2x>0x u0y>2y", true)]
    public void A_row_coming_onto_a_key_emptied_in_a_database_s_first_transaction_and_another_leaving_is_reported_though_the_head_may_be_gone(string story, bool reported)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("v", ColType.Text)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (verifier, block, n) = (new StreamVerifier(), 0x10, 0);
        static List<(string, string)> Key(char id) => [("id", new string(id, 1))];
        static List<(string, string)> Image(char id, char v) => [("id", new string(id, 1)), ("v", $"\"{v}\"")];
        foreach (var transaction in story.Split(" / "))
        {
            var lsn = $"0000002A:{++block:X8}:0001";
            var seq = 3; // not the first change of its transaction
            foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                var e = new Ev { Table = t, Incarnation = "i1", Op = c[0], Lsn = lsn, CommitLsn = lsn, Seq = seq++ };
                if (c[0] == 'c') (e.Key, e.After) = (Key(c[1]), Image(c[1], c[2]));
                else if (c[0] == 'd') (e.Key, e.Before) = (Key(c[1]), Image(c[1], c[2]));
                else (e.Key, e.Before, e.After) = (Key(c[4]), Image(c[1], c[2]), Image(c[4], c[5]));
                verifier.Add(e.Subject, e.Payload, $"{e.CommitLsn}:{e.Seq}", (ulong)++n);
            }
        }
        var report = verifier.Report();
        Assert.True((verifier.Differences > 0) == reported, report.ToText());
    }

    /// <summary>
    /// The same, with a load's begin marker inside that first transaction: a capture that stopped while publishing it starts again, publishes the begin of
    /// a load that was running (a load starts over), and the transaction again, whose first part is passed over as a repeat. The marker says nothing of
    /// the transaction's beginning, so what follows of it is still in a transaction that may lack it (a review: it ended the exception, and a correct
    /// stream gave a RowNotThere). "B" is the marker, between the changes of one transaction; a row of a load ("r") is taken the same way. A marker
    /// before the first change of the database in the stream still makes that transaction count as whole, though it may sit inside it (a part before it
    /// that the destination's duplicate window dropped when it came again, the first copy gone with the stream's head): a limit written down in
    /// design.md, which the property's generator does not make (it cuts a head before a change).
    /// </summary>
    [Theory]
    [InlineData("u2b>3b B u2a>5a", false)]
    [InlineData("u2b>3b B d2a", false)]
    [InlineData("u2b>3b B u1a>2a u2b>3b u2a>5a", false)]          // the transaction again from its beginning: repeats, then what is new
    [InlineData("u2b>3b r7x u2a>5a", false)]
    [InlineData("u2b>3b B / u2a>5a", false)]                      // a transaction after it: that key is not remembered as emptied either
    [InlineData("c9z / u2b>3b B u2a>5a", true)]                   // a marker inside a later transaction: the key it emptied holds no row
    [InlineData("B / u2b>3b u2a>5a", true)]                       // the marker first: the transaction after it is taken for whole (design.md)
    public void A_load_marker_inside_the_first_transaction_does_not_end_what_its_beginning_may_lack(string story, bool reported)
    {
        var db = new SimDb { Server = "srv", Name = "db" };
        var t = new SimTable { Db = db, Schema = "dbo", Name = "t", Cols = [new SimCol("id", ColType.Int), new SimCol("v", ColType.Text)], KeyCols = ["id"], KeyKind = 0 };
        db.Tables.Add(t);
        var (oracle, verifier, block, n) = (new Oracle(), new StreamVerifier(), 0x10, 0);
        static List<(string, string)> Key(char id) => [("id", new string(id, 1))];
        static List<(string, string)> Image(char id, char v) => [("id", new string(id, 1)), ("v", $"\"{v}\"")];
        void Add(Ev e)
        {
            e.Id ??= $"m{n}";
            oracle.Add(e);
            verifier.Add(e.Subject, e.Payload, e.Id, (ulong)++n);
        }
        foreach (var transaction in story.Split(" / "))
        {
            var lsn = $"0000002A:{++block:X8}:0001";
            var seq = 3;
            foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (c == "B") { Add(new Ev { Table = t, Incarnation = "i1", Op = 'l', Snapshot = "L1", Phase = "begin" }); continue; }
                if (c[0] == 'r') { Add(new Ev { Table = t, Incarnation = "i1", Op = 'r', Key = Key(c[1]), After = Image(c[1], c[2]), Snapshot = "L1" }); continue; }
                // the shift's changes have their places in it, also when they come again (u1a>2a is the part the stream's head lost); others follow
                var at = c switch { "u1a>2a" => 0, "u2b>3b" => 1, "u2a>5a" or "d2a" => 2, _ => seq++ };
                var e = new Ev { Table = t, Incarnation = "i1", Op = c[0], Lsn = lsn, CommitLsn = lsn, Seq = at };
                if (c[0] == 'c') (e.Key, e.After) = (Key(c[1]), Image(c[1], c[2]));
                else if (c[0] == 'd') (e.Key, e.Before) = (Key(c[1]), Image(c[1], c[2]));
                else (e.Key, e.Before, e.After) = (Key(c[4]), Image(c[1], c[2]), Image(c[4], c[5]));
                e.Id = $"{e.CommitLsn}:{e.Seq}";
                Add(e);
            }
        }
        var report = verifier.Report();
        Assert.True((verifier.Differences > 0) == reported && (oracle.Seen is not null) == reported, $"the oracle sees: {oracle.Seen ?? "nothing"}\n{report.ToText()}");
        if (reported) Assert.True(report.Tables.Single().ByKind[DifferenceKind.RowNotThere] == 1, report.ToText());
    }

    /// <summary>
    /// The cost of taking a row inserted onto a key nothing was known about, that leaves with its own values, for the one inserted
    /// (<see cref="Once_the_stream_has_said_who_was_on_a_key_nothing_unseen_is_supposed_there_again"/>): a MERGE on a heap that inserts row 2 and deletes
    /// a row 2 alike that the stream never showed, the insert logged first, publishes c 2x, d 2x, the same as a row inserted and deleted again. The row
    /// it inserted is taken for gone, and the next load's row 2 is reported as a missing insert; or, when the transaction changes that row again, its
    /// before image is reported at once, as a BeforeImage (another row came onto the key since) or a RowNotThere (the key is taken for empty): false
    /// differences, chosen over keeping the row as one that may not be there, which let a lost insert on a key that can hold no row pass without a
    /// word. Not measured: KeyChangeTests has the MERGE with rows that differ, none that deletes a row alike the one it inserts. (The BeforeImage form
    /// was found by a review of heapkey; the RowNotThere form came with telling a key the transaction emptied.)
    /// </summary>
    [Theory]
    [InlineData("c2x d2x", "2x", "load")]
    [InlineData("c3x d3x u1y>3y u3x>1x", "1x 3y", "now")] // and the rows on 1 and 3 exchange their keys
    [InlineData("c2x d2x d2x", "", "RowNotThere")]        // and the row it inserted is deleted
    public void A_MERGE_that_inserts_a_row_alike_one_unseen_it_deletes_is_reported_as_a_difference(string story, string table, string shows)
    {
        var (_, first, _, last, text) = Play(story, table);
        if (shows == "load") Assert.True(first.Differences == 0 && last.Differences == 1 && last.ByKind[DifferenceKind.LoadRowNotInStream] == 1, text);
        else Assert.True(first.Differences == 1 && first.ByKind[shows == "now" ? DifferenceKind.BeforeImage : DifferenceKind.RowNotThere] == 1, text);
    }

    /// <summary>
    /// After that MERGE (<see cref="A_MERGE_that_inserts_a_row_alike_one_unseen_it_deletes_is_reported_as_a_difference"/>) the table keeps the row it
    /// inserted, though inside the transaction it is taken for gone. So the key is not remembered as one the stream emptied: the first load's row there
    /// and a later change of that row are no differences. Found on the real streams of KeyChangeTests (the first load reading while that MERGE
    /// committed on rows the stream never saw: the chunk is read again and its row 2 came after the MERGE), where remembering the key gave a false
    /// LoadRowNotInStream on the heap and on the other table. The cost: a change lost on such a key in a later transaction, before a load of the
    /// table ends, passes as it did before keys were remembered ("not told").
    /// </summary>
    [Theory]
    [InlineData("c2x d2x / r2x", "2x")]
    [InlineData("c2x d2x / u2x>2y", "2y")]
    [InlineData("c2x d2x / c2a d2b / r2a", "2a")] // not told: the insert of 2b in between is lost (without the load's row of 2a: told at its end)
    [InlineData("c2x d2x / d2x", "")]       // not told: the insert of 2x again is lost, or the MERGE's row is there and this is its delete
    public void A_key_where_a_row_inserted_left_with_its_values_is_not_remembered_as_emptied(string story, string table)
    {
        var (seenFirst, first, seen, last, text) = Play(story, table);
        Assert.True(seenFirst is null && seen is null && first.Differences == 0 && last.Differences == 0 && last.Verdict == Verdict.Verified, text);
    }

    /// <summary>
    /// A key the stream emptied in an earlier transaction, before a table's first load has ended, is known to be empty until a row comes there (the
    /// owner's decision of 2026-12-08: remembered, up to a limit that is said aloud, <see cref="A_table_that_empties_more_keys_than_are_remembered_is_not_fully_checked_and_never_verified"/>).
    /// So a change lost on it before a row is inserted (138aaa9) or moved (9baae53) there shows: a delete of another row than the one inserted is a
    /// before image of no row there; a row alike that came and left leaves the key empty, so the next load's row is an insert that is missing, and
    /// while the first load runs its row is too. Before, the key was taken for one nothing is known about, where a row unseen may be, and both
    /// passed without a word (this test was A_change_lost_on_a_key_emptied_in_an_earlier_transaction_is_not_told_before_a_first_load_ends). The
    /// same histories without the loss say nothing.
    /// </summary>
    [Theory]
    [InlineData("c2x / d2x / c2a d2b", "2a", "now")]                                         // the insert of 2b in between is lost
    [InlineData("c2x / c5x / d2x / u5x>2x d2x", "2x", "load")]                               // an insert of 2x after it is lost
    [InlineData("c2x / c5x / d2x / u5x>2x d2x / r2x", "2x", "a row of the first load")]      // and the first load reads it
    [InlineData("c2x / d2x / c2a d2a", "", "no")]
    [InlineData("c2x / d2x / c2a", "2a", "no")]
    [InlineData("c2x / c5x / d2x / u5x>2x d2x", "", "no")]
    [InlineData("c2x / c5x / d2x / u5x>2x / r2x", "2x", "no")]
    public void A_change_lost_on_a_key_emptied_in_an_earlier_transaction_is_told_before_a_first_load_ends(string story, string table, string shows)
    {
        var (seenFirst, first, seen, last, text) = Play(story, table);
        switch (shows)
        {
            case "now":
                Assert.True(first.Differences == 1 && first.ByKind[DifferenceKind.BeforeImage] == 1 && seenFirst is not null, text);
                break;
            case "load":
                Assert.True(first.Differences == 0 && last.Differences == 1 && last.ByKind[DifferenceKind.LoadRowNotInStream] == 1 && seenFirst is null && seen is not null, text);
                break;
            case "a row of the first load":
                Assert.True(first.Differences == 1 && first.ByKind[DifferenceKind.LoadRowNotInStream] == 1 && seenFirst is not null && last.Differences == 1, text);
                break;
            default:
                Assert.True(last.Differences == 0 && last.Verdict == Verdict.Verified && seen is null, text);
                break;
        }
    }

    /// <summary>
    /// More keys emptied before a table's first load ends than <see cref="VerifierOptions.EmptiedKeys"/>: the table is not fully checked from there until a
    /// load of it ends. That is said at once (a note, and <see cref="StreamVerifier.OnNote"/>), and the table's verdict says from where to where, also
    /// after the loads that followed (a change lost in between may never show), so it is never verified. A loss on a key emptied from there on, that a
    /// remembered key would have shown, passes; the keys remembered before stay (<see cref="Keys_remembered_before_the_limit_is_reached_stay_checked"/>);
    /// one on a key emptied after the load ended shows again. 0 remembers none.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(0)]
    public void A_table_that_empties_more_keys_than_are_remembered_is_not_fully_checked_and_never_verified(int limit)
    {
        var notes = new List<string>();
        _v = new StreamVerifier(new VerifierOptions { EmptiedKeys = limit }) { OnNote = notes.Add };
        Marker("begin");                                                     // 1: the first load runs
        Change("d", Id(1), Values(1, "a"), null);                            // 2: rows the stream never showed are deleted
        Change("d", Id(2), Values(2, "a"), null);                            // 3
        Change("d", Id(3), Values(3, "a"), null);                            // 4
        Change("c", Id(9), null, Values(9, "a"));                            // 5: and the transaction before is over
        var from = limit == 2 ? 5 : 3;
        Assert.True(notes.Count == 1 && notes[0].Contains($"dbo.t: NOT FULLY CHECKED from stream sequence {from}:", StringComparison.Ordinal) && _v.Report().Notes.SequenceEqual(notes), string.Join("\n", notes));
        Assert.True((T().Verdict, T().EmptiedKeys) == (Verdict.CannotBeVerified, limit) && T().Reason.StartsWith($"not fully checked from stream sequence {from} on (no load of it has ended since)", StringComparison.Ordinal), T().Reason);
        // the insert of 3b in between is lost: with key 3 remembered that was a before image of no row there. A MERGE that inserts 3a and deletes 3b,
        // and the load reads the chunk after it (the miner reads it again after such a transaction)
        Change("c", Id(3), null, Values(3, "a"), block: ++_block, seq: 0);   // 6
        Change("d", Id(3), Values(3, "b"), null, block: _block, seq: 1);     // 7
        Change("d", Id(4), Values(4, "a"), null);                            // 8
        foreach (var key in new[] { 3, 9 }) Row(Id(key), Values(key, "a")); // 9, 10
        Assert.True(T().Differences == 0 && T().EmptiedKeys == limit && notes.Count == 1, _v.Report().ToText());
        Marker("end", rows: 2);                                              // 11
        foreach (var load in new[] { "L2", "L3" })
        {
            Marker("begin", load);
            foreach (var key in new[] { 3, 9 }) Row(Id(key), Values(key, "a"), load);
            Marker("end", load, rows: 2);
        }
        Assert.True((T().Verdict, T().LoadsCompared, T().Differences, T().EmptiedKeys) == (Verdict.CannotBeVerified, 2, 0, 0), _v.Report().ToText());
        Assert.StartsWith($"not fully checked from stream sequence {from} to stream sequence 11, load L1: the stream emptied more than {limit} of its keys", T().Reason, StringComparison.Ordinal);
        Assert.Contains($"dbo.t: cannot be verified - not fully checked from stream sequence {from} to", _v.Report().ToText(), StringComparison.Ordinal);
        using (var json = JsonDocument.Parse(_v.Report().ToJson()))
        {
            var table = json.RootElement.GetProperty("tables")[0];
            Assert.Equal(("cannot_be_verified", 1), (table.GetProperty("verdict").GetString(), json.RootElement.GetProperty("cannot_be_verified").GetInt32()));
            Assert.StartsWith("not fully checked", table.GetProperty("not_fully_checked").GetString(), StringComparison.Ordinal);
        }
        // the state is complete: a change lost after that shows as it always did
        Change("c", Id(5), null, Values(5, "a"), block: ++_block, seq: 0);
        Change("d", Id(5), Values(5, "b"), null, block: _block, seq: 1);
        Assert.True((T().Verdict, T().ByKind[DifferenceKind.BeforeImage]) == (Verdict.Different, 1) && T().Reason.Contains("; and it was not fully checked from stream sequence", StringComparison.Ordinal), T().Reason);
    }

    /// <summary>
    /// Past the limit the keys remembered before it stay remembered: only keys emptied from there on are not, which is what "not fully checked from
    /// stream sequence X" says. Found by a review: the table forgot every key it had remembered when one more was emptied, so a change lost on one
    /// emptied before X passed (the insert of 1b between d1a and u1b>1c), though the note named only the part from X on. With a limit of 3 the same
    /// stream is told as well, and so it is with a limit of 2 now.
    /// </summary>
    [Theory]
    [InlineData(3)]
    [InlineData(2)]
    public void Keys_remembered_before_the_limit_is_reached_stay_checked(int limit)
    {
        var notes = new List<string>();
        _v = new StreamVerifier(new VerifierOptions { EmptiedKeys = limit }) { OnNote = notes.Add };
        Change("c", Id(9), null, Values(9, "z"));                            // 1: the first transaction of the stream may not be whole
        Change("c", Id(1), null, Values(1, "a"));                            // 2
        Change("d", Id(1), Values(1, "a"), null);                            // 3: key 1 is empty; the insert of 1b after it is lost
        Change("c", Id(2), null, Values(2, "a"));                            // 4
        Change("d", Id(2), Values(2, "a"), null);                            // 5
        Change("c", Id(3), null, Values(3, "a"));                            // 6
        Change("d", Id(3), Values(3, "a"), null);                            // 7: a third key emptied
        Change("c", Id(4), null, Values(4, "a"));                            // 8: and the transaction before is over
        Assert.True(notes.Count == (limit == 2 ? 1 : 0) && (limit == 3 || notes[0].Contains("dbo.t: NOT FULLY CHECKED from stream sequence 8:", StringComparison.Ordinal)), string.Join("\n", notes));
        Assert.Equal(limit == 2 ? 2 : 3, T().EmptiedKeys);                  // the ones it had stay
        Change("u", Id(1), Values(1, "b"), Values(1, "c"));                  // 9: an update of a row whose insert is lost
        Assert.True(T().Differences == 1 && T().ByKind[DifferenceKind.RowNotThere] == 1, _v.Report().ToText());
        foreach (var load in new[] { "L1", "L2" })
        {
            Marker("begin", load);
            foreach (var (key, v) in new[] { (9, "z"), (4, "a"), (1, "c") }) Row(Id(key), Values(key, v), load);
            Marker("end", load, rows: 3);
        }
        Assert.True((T().Differences, T().EmptiedKeys, T().Verdict) == (1, 0, Verdict.Different), _v.Report().ToText());
        if (limit == 2) Assert.Contains("; and it was not fully checked from stream sequence 8 to stream sequence 14, load L1", T().Reason, StringComparison.Ordinal);
    }

    /// <summary>
    /// The keys remembered are bounded for all tables together as well (<see cref="VerifierOptions.EmptiedKeysTotal"/>): a table whose last load is older
    /// than the stream never drops them, so per table alone the memory had no bound (a review: 1,200 such tables, about 44 GB in one run). Past it the
    /// table that would remember one more is not fully checked from there, says so, and keeps what it has; a table whose load ends gives its keys back.
    /// </summary>
    [Fact]
    public void Keys_emptied_are_remembered_up_to_a_limit_for_all_tables_together()
    {
        var notes = new List<string>();
        _v = new StreamVerifier(new VerifierOptions { EmptiedKeysTotal = 3 }) { OnNote = notes.Add };
        Change("c", Id(9), null, Values(9, "z"));                            // 1: the first transaction of the stream may not be whole
        Change("d", Id(1), Values(1, "a"), null, table: "a");                // 2
        Change("d", Id(2), Values(2, "a"), null, table: "a");                // 3
        Change("d", Id(1), Values(1, "a"), null, table: "b");                // 4
        Change("d", Id(2), Values(2, "a"), null, table: "b");                // 5: a fourth key
        Change("c", Id(8), null, Values(8, "z"));                            // 6: and the transaction before is over
        Assert.True(notes.Count == 1 && notes[0].Contains("dbo.b: NOT FULLY CHECKED from stream sequence 6: the keys remembered for all tables whose loads had not ended reached 3 (--emptied-keys-total)", StringComparison.Ordinal), string.Join("\n", notes));
        Assert.True((T("a").EmptiedKeys, T("b").EmptiedKeys, T("b").Verdict) == (2, 1, Verdict.CannotBeVerified), _v.Report().ToText());
        Assert.Contains("the keys remembered for all tables whose loads had not ended reached 3 (--emptied-keys-total)", T("b").Reason, StringComparison.Ordinal);
        Change("u", Id(1), Values(1, "b"), Values(1, "c"), table: "b");      // 7: what table b remembers is still checked: the insert of 1b is lost
        Assert.True(T("b").ByKind[DifferenceKind.RowNotThere] == 1, _v.Report().ToText());
        Marker("begin", "La", table: "a");                                   // a load of table a ends: its keys are given back
        Marker("end", "La", rows: 0, table: "a");
        Change("d", Id(3), Values(3, "a"), null, table: "c");
        Change("c", Id(7), null, Values(7, "z"));
        Assert.True((T("a").EmptiedKeys, T("c").EmptiedKeys, notes.Count) == (0, 1, 1), _v.Report().ToText());
    }

    /// <summary>
    /// Keys the stream emptied are remembered only while a table's state is not complete: a row that comes takes its key out, an end of a load that does
    /// not make the state complete (its begin is not in the stream) keeps them, the end of the first whole load drops them all (every key the state
    /// lacks is empty then), and a new incarnation starts over. Their memory is in the table's state bytes.
    /// </summary>
    [Fact]
    public void Keys_emptied_before_a_first_load_ends_are_dropped_when_it_ends()
    {
        Change("c", Id(8), null, Values(8, "a"));                            // the first transaction of the stream may not be whole: one before them
        Change("d", Id(1), Values(1, "a"), null);
        Change("d", Id(2), Values(2, "a"), null);
        Change("d", Id(3), Values(3, "a"), null, block: _block, seq: 1);
        Change("c", Id(9), null, Values(9, "a"));
        var bytes = T().StateBytes;
        Assert.True(T().EmptiedKeys == 3 && bytes > 0, _v.Report().ToText());
        Change("c", Id(2), null, Values(2, "b"));
        Assert.Equal(2, T().EmptiedKeys);
        Marker("end", "L0", rows: 0);                                        // its begin is not in the stream
        Assert.True(T().EmptiedKeys == 2 && T().Baseline is null && T().Differences == 0, _v.Report().ToText());
        Marker("begin");
        foreach (var key in new[] { 2, 8, 9 }) Row(Id(key), Values(key, key == 2 ? "b" : "a"));
        Marker("end", rows: 3);
        Assert.True(T().EmptiedKeys == 0 && T().Baseline is not null && T().Differences == 0, _v.Report().ToText());
        Change("d", Id(8), Values(8, "a"), null);
        Change("c", Id(7), null, Values(7, "a"));
        Assert.Equal(0, T().EmptiedKeys);                                    // complete: nothing to remember
        Change("d", Id(9), Values(9, "a"), null, incarnation: "i2");         // another incarnation: nothing known holds
        Change("c", Id(7), null, Values(7, "a"), incarnation: "i2");
        Assert.True(T().EmptiedKeys == 1 && T().Baseline is null && T().Differences == 0, _v.Report().ToText());
    }

    /// <summary>
    /// A load whose begin marker is not in the stream, while its rows and its end arrive: lost, or begun before the stream's first message, which the
    /// verifier cannot tell apart. Its rows are compared as rows of no load (with what the state has; a complete state's lack of a key is reported), its
    /// end compares nothing and does not make the state complete (nats.md's recipe ignores such an end as well): a delete it would have shown waits for
    /// the next whole load. A comparison is lost, not an event; the report counts such ends and, for a table not complete, says so. A begin lost when a
    /// load started over (the same id) leaves the first begin open: everything read or changed since then is more than since the lost one, so the end
    /// compares as it would have.
    /// </summary>
    [Theory]
    [InlineData("first load")]
    [InlineData("after a complete load")]
    [InlineData("started over")]
    public void A_load_whose_begin_is_lost_compares_nothing_at_its_end_and_the_next_load_does(string when)
    {
        if (when == "after a complete load")
        {
            Marker("begin", "L0");
            foreach (var key in new[] { 1, 2 }) Row(Id(key), Values(key, "a"), "L0");
            Marker("end", "L0", rows: 2);
        }
        else
        {
            Change("c", Id(1), null, Values(1, "a"));
            Change("c", Id(2), null, Values(2, "a"));
        }
        // row 2 is deleted and row 5 inserted, and neither change is in the stream
        if (when == "started over")
        {
            Marker("begin");
            Row(Id(1), Values(1, "a"));
            // the load starts over: its begin is lost
            Row(Id(1), Values(1, "a"));
            Row(Id(5), Values(5, "a"));
            Marker("end", rows: 2);
            Assert.True((T().ByKind[DifferenceKind.RowNotInLoad], T().Loads, T().LoadsWithoutBegin, T().Baseline is not null) == (1, 1, 0, true), _v.Report().ToText());
            return;
        }
        Row(Id(1), Values(1, "a"));
        Row(Id(5), Values(5, "a"));
        Marker("end", rows: 2);
        var (after, complete) = (T(), when != "first load");
        Assert.True(after.ByKind[DifferenceKind.RowNotInLoad] == 0 && after.Loads == (complete ? 1 : 0) && after.LoadsWithoutBegin == 1 && after.LoadsCompared == 0, _v.Report().ToText());
        // a row the complete state lacks is reported all the same: rows are compared without their load
        Assert.True(after.Differences == (complete ? 1 : 0) && after.ByKind[DifferenceKind.LoadRowNotInStream] == (complete ? 1 : 0), _v.Report().ToText());
        if (!complete) Assert.True(after.Baseline is null && after.Reason.StartsWith("1 load(s) of it ended whose begin is not in the stream", StringComparison.Ordinal), _v.Report().ToText());
        Assert.Contains("load ends without their begin 1", _v.Report().ToText(), StringComparison.Ordinal);
        Marker("begin", "L2");
        foreach (var key in new[] { 1, 5 }) Row(Id(key), Values(key, "a"), "L2");
        Marker("end", "L2", rows: 2);
        Assert.True(T().ByKind[DifferenceKind.RowNotInLoad] == 1 && T().Baseline is not null, _v.Report().ToText());
    }

    [Fact]
    public void A_key_too_long_to_keep_still_tells_its_rows_apart()
    {
        var (a, b) = (new string('k', 5000) + "a", new string('k', 5000) + "b");
        Change("c", $"{{\"id\":\"{a}\"}}", null, $"{{\"id\":\"{a}\",\"v\":1}}");
        Change("c", $"{{\"id\":\"{b}\"}}", null, $"{{\"id\":\"{b}\",\"v\":2}}");
        Change("u", $"{{\"id\":\"{a}\"}}", $"{{\"id\":\"{a}\",\"v\":2}}", $"{{\"id\":\"{a}\",\"v\":3}}");
        Assert.Equal((1L, 2L), (T().Differences, T().RowsInState));
        Assert.Contains("too long", T().Examples.Single().Key, StringComparison.Ordinal);
    }

    /// <summary>A missing delete that the last transaction of the stream shows is said when a load's row or end comes, not only with the next
    /// change (which may never come).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_row_of_a_load_and_the_end_of_one_end_the_transaction_before(bool row)
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":1}");
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":2}");
        Marker("begin", table: "other");
        Assert.Equal((0L, 1L), (T().Differences, T().Undecided)); // a begin may come in the middle of a transaction
        if (row) Row("{\"id\":5}", "{\"id\":5}", table: "other");
        else Marker("end", rows: 0, table: "other");
        Assert.Equal((1L, 0L), (T().ByKind[DifferenceKind.RowAlreadyThere], T().Undecided));
    }

    [Fact]
    public void The_report_as_JSON_says_the_same()
    {
        Change("c", "{\"id\":1}", null, "{\"id\":1,\"v\":10}");
        Change("u", "{\"id\":1}", "{\"id\":1,\"v\":20}", "{\"id\":1,\"v\":30}");
        Add("garbage");
        using var json = JsonDocument.Parse(_v.Report().ToJson());
        var root = json.RootElement;
        Assert.Equal((false, 3, 1, 1, 1), (root.GetProperty("clean").GetBoolean(), root.GetProperty("messages").GetInt32(), root.GetProperty("differences").GetInt32(), root.GetProperty("unreadable").GetInt32(), root.GetProperty("different").GetInt32()));
        var table = root.GetProperty("tables")[0];
        Assert.Equal(("different", "t", 1, 1), (table.GetProperty("verdict").GetString(), table.GetProperty("table").GetString(), table.GetProperty("rows").GetInt32(), table.GetProperty("by_kind").GetProperty("BeforeImage").GetInt32()));
        var example = table.GetProperty("examples")[0];
        Assert.Equal(("{\"id\":1}", "v", "10", "20", 2), (example.GetProperty("key").GetString(), example.GetProperty("columns")[0].GetProperty("column").GetString(),
            example.GetProperty("columns")[0].GetProperty("expected").GetString(), example.GetProperty("columns")[0].GetProperty("got").GetString(), example.GetProperty("sequence").GetInt32()));
    }

    [Fact]
    public void Differences_are_told_as_they_are_found_and_examples_are_limited()
    {
        var told = new List<Difference>();
        var v = new StreamVerifier(new VerifierOptions { Examples = 2 }) { OnDifference = told.Add };
        for (var i = 0; i < 6; i++)
            v.Add("s", Encoding.UTF8.GetBytes($"{{\"op\":\"u\",\"key\":{{\"id\":1}},\"before\":{{\"id\":1,\"v\":{i * 2}}},\"after\":{{\"id\":1,\"v\":{i * 2 + 1}}},{Source("t", "db", "i1", $",\"commit_lsn\":\"0000002A:{i + 1:X8}:0001\",\"seq\":0")}}}"));
        Assert.Equal((5, 5L, 2), (told.Count, v.Differences, v.Report().Tables[0].Examples.Count));
    }

    // ---- the parts ------------------------------------------------------------------------------------------------------------------

    /// <summary>Any UTF-16 text, well formed or not, spelled with any mixture of escapes, is the same canonical bytes; and those are the text.</summary>
    [HegelTest(TestCases = 2000)]
    public void A_string_is_what_its_escapes_mean(TestCase tc)
    {
        var units = tc.Draw(Generators.Lists(Generators.SampledFrom(new[] { 'a', '"', '\\', '/', '\n', '\u0001', 'å', '\u07ff', '\u0800', '日', '\ud83d', '\ude00', '\udbff', '\udfff', '\ufffd', '\uffff' })).MaxSize(12), "text");
        var text = new string([.. units]);
        string Spell()
        {
            var sb = new StringBuilder("\"");
            for (var i = 0; i < text.Length; i++)
            {
                var c = text[i];
                var pair = char.IsHighSurrogate(c) && i + 1 < text.Length && char.IsLowSurrogate(text[i + 1]);
                var escape = c is '"' or '\\' || c < ' ' || (char.IsSurrogate(c) && !pair) || tc.Draw(Generators.Booleans(), "escaped");
                if (pair && !escape) { sb.Append(c).Append(text[++i]); continue; }
                if (!escape) sb.Append(c);
                else if (c == '\n' && tc.Draw(Generators.Booleans(), "short")) sb.Append("\\n");
                else if (c is '"' or '\\' or '/' && tc.Draw(Generators.Booleans(), "short")) sb.Append('\\').Append(c);
                else sb.Append("\\u").Append(((int)c).ToString(tc.Draw(Generators.Booleans(), "upper") ? "X4" : "x4", CultureInfo.InvariantCulture));
            }
            return sb.Append('"').ToString();
        }
        byte[] Canonical(string json)
        {
            var bytes = Encoding.UTF8.GetBytes(json);
            var r = Canon.Reader(bytes);
            r.Read();
            var scratch = new byte[4];
            return Canon.Text(ref r, ref scratch).ToArray();
        }
        var (one, two) = (Canonical(Spell()), Canonical(Spell()));
        Assert.Equal(one, two);
        Assert.Equal(text, Canon.Decode(one));
        // and it is UTF-8 wherever the text is well formed
        if (!text.Any(char.IsSurrogate)) Assert.Equal(Encoding.UTF8.GetBytes(text), one);
    }

    /// <summary>The row store against a dictionary: rows of any size set, replaced by others of another size, removed, swept.</summary>
    [HegelTest(TestCases = 1500)]
    public void The_row_store_is_a_dictionary(TestCase tc)
    {
        var store = new RowStore();
        var model = new Dictionary<string, (int Shape, uint Stamp, byte[] Cells)>(StringComparer.Ordinal);
        var tape = StreamVerifierProperties.DrawTape(tc, 600, "tape");
        var wide = tape.Chance(3) ? 3000 : 3; // enough to fill arrays and have them reclaimed
        var written = 0;
        while (!tape.Empty)
        {
            var name = "k" + tape.Next(tape.Chance(3) ? 400 : 12) + new string('x', tape.Next(3) * 7);
            var key = Encoding.UTF8.GetBytes(name);
            var hash = RowStore.Hash(key);
            switch (tape.Next(8))
            {
                case 0 or 1:
                    Assert.Equal(model.Remove(name), store.Remove(key, hash));
                    break;
                case 2:
                    for (var slot = 0; slot < store.Slots; slot++)
                        if (store.AddressAt(slot) is >= 0 and var a && store.Stamp(a) % 3 == 0) { Assert.True(model.Remove(Encoding.UTF8.GetString(store.Key(a)))); store.RemoveAt(slot); }
                    store.Trim();
                    break;
                default:
                    var cells = new byte[tape.Next(wide) * Canon.Cell];
                    for (var i = 0; i < cells.Length; i += 97) cells[i] = (byte)(i + ++written); // every row is its own
                    var (shape, stamp) = (tape.Next(1000), (uint)tape.Next(1000));
                    store.Put(key, hash, shape, stamp, cells);
                    model[name] = (shape, stamp, cells);
                    break;
            }
            Assert.Equal(model.Count, store.Count);
        }
        foreach (var (name, row) in model)
        {
            var key = Encoding.UTF8.GetBytes(name);
            var a = store.Find(key, RowStore.Hash(key));
            Assert.True(a >= 0, name);
            Assert.Equal((row.Shape, row.Stamp), (store.Shape(a), store.Stamp(a)));
            Assert.True(store.Key(a).SequenceEqual(key) && store.Cells(a).SequenceEqual(row.Cells), name);
        }
        var seen = 0;
        for (var slot = 0; slot < store.Slots; slot++) if (store.AddressAt(slot) >= 0) seen++;
        Assert.Equal(model.Count, seen);
        Assert.Equal(-1, store.Find("nobody"u8, RowStore.Hash("nobody"u8)));
        // what is held is in proportion to what is alive
        var alive = model.Sum(r => 12L + Encoding.UTF8.GetByteCount(r.Key) + r.Value.Cells.Length);
        Assert.True(store.Bytes <= 4 * alive + (1 << 17) + 64L * model.Count + 4096, $"{store.Bytes} bytes held for {alive} alive in {model.Count} rows");
    }

    /// <summary>A million rows of a narrow table (an int key, four columns): the memory they take and how fast they come. Numbers go to
    /// perf.txt beside the tests.</summary>
    [Fact]
    public void A_million_narrow_rows_take_less_than_200_bytes_each()
    {
        const int Rows = 1_000_000;
        static byte[] Message(string op, int id, int version, int n) => Encoding.UTF8.GetBytes(
            $"{{\"op\":\"{op}\",\"key\":{{\"id\":{id}}},\"before\":{(op == "u" ? Image(id, version - 1) : "null")},\"after\":{Image(id, version)},\"source\":{{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"06E43102AAAA\",\"schema\":\"dbo\",\"table\":\"orders\",\"lsn\":\"0000002A:{n:X8}:0001\",{(op == "r" ? "\"snapshot\":\"L1\"" : $"\"commit_lsn\":\"0000002A:{n:X8}:0001\",\"xid\":\"0000:0000002a\",\"seq\":0,\"txn_size\":1")}}},\"ts_ms\":1795600000000}}");
        static string Image(int id, int version) => $"{{\"id\":{id},\"customer\":{id % 50021},\"status\":\"{(version % 2 == 0 ? "open" : "shipped")}\",\"amount\":\"{id % 1000}.{version % 100:D2}\",\"placed\":\"2026-11-25T10:{id % 60:D2}:{version % 60:D2}.0000000\"}}";

        var loads = Enumerable.Range(0, Rows).Select(i => Message("r", i, 0, 1)).ToList();
        var updates = Enumerable.Range(0, Rows).Select(i => Message("u", i * 7 % Rows, 1, i + 2)).ToList();
        var bytes = loads.Sum(m => (long)m.Length) + updates.Sum(m => (long)m.Length);
        GC.Collect();
        var before = GC.GetTotalMemory(forceFullCollection: true);
        var v = new StreamVerifier();
        var clock = Stopwatch.StartNew();
        foreach (var m in loads) v.Add("cdc.srv.db.dbo.orders", m);
        var loaded = clock.Elapsed;
        foreach (var m in updates) v.Add("cdc.srv.db.dbo.orders", m);
        var all = clock.Elapsed;
        var held = GC.GetTotalMemory(forceFullCollection: true) - before;
        var report = v.Report();
        GC.KeepAlive(v);
        GC.KeepAlive(loads);
        GC.KeepAlive(updates);
        Assert.Equal((0L, (long)Rows, 2L * Rows), (report.Differences, report.Rows, report.Messages));
        var line = string.Create(CultureInfo.InvariantCulture, $"{Rows} rows of 5 columns: {held / (double)Rows:F1} bytes per row on the heap ({report.StateBytes / (double)Rows:F1} in the row store); {Rows / loaded.TotalSeconds:F0} load rows/s, {Rows / (all - loaded).TotalSeconds:F0} updates/s, {bytes / all.TotalSeconds / 1e6:F0} MB/s of JSON ({bytes / (2 * Rows)} bytes per message)");
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "perf.txt"), line);
        Assert.True(held < 200L * Rows, line);
        Assert.True(report.StateBytes < 200L * Rows, line);
    }

    /// <summary>A million rows the stream never showed deleted while the table's first load runs, in transactions of a thousand: the keys it remembers
    /// as emptied (as many as <see cref="VerifierOptions.EmptiedKeys"/> allows by default), what they take and how fast they come. Numbers go to
    /// perf-emptied.txt beside the tests.</summary>
    [Fact]
    public void A_million_keys_emptied_before_a_first_load_ends_take_less_than_64_bytes_each()
    {
        const int Keys = 1_000_000;
        static string Image(int id) => $"{{\"id\":{id},\"customer\":{id % 50021},\"status\":\"open\",\"amount\":\"{id % 1000}.00\",\"placed\":\"2026-11-25T10:{id % 60:D2}:00.0000000\"}}";
        static string Source(string rest) => $"\"source\":{{\"server\":\"srv\",\"db\":\"db\",\"incarnation\":\"06E43102AAAA\",\"schema\":\"dbo\",\"table\":\"orders\",\"lsn\":\"0000002A:00000001:0001\"{rest}}}";
        var messages = new List<byte[]> { Encoding.UTF8.GetBytes($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L1\",\"phase\":\"begin\"}},{Source(",\"snapshot\":\"L1\"")}}}") };
        for (var i = 0; i <= Keys; i++)
            messages.Add(Encoding.UTF8.GetBytes(i < Keys
                ? $"{{\"op\":\"d\",\"key\":{{\"id\":{i}}},\"before\":{Image(i)},\"after\":null,{Source($",\"commit_lsn\":\"0000002A:{i / 1000 + 16:X8}:0001\",\"seq\":{i % 1000}")}}}"
                : $"{{\"op\":\"c\",\"key\":{{\"id\":{-1}}},\"before\":null,\"after\":{Image(-1)},{Source($",\"commit_lsn\":\"0000002A:{i / 1000 + 17:X8}:0001\",\"seq\":0")}}}")); // the last transaction is over
        var bytes = messages.Sum(m => (long)m.Length);
        GC.Collect();
        var before = GC.GetTotalMemory(forceFullCollection: true);
        var v = new StreamVerifier();
        var clock = Stopwatch.StartNew();
        foreach (var m in messages) v.Add("cdc.srv.db.dbo.orders", m);
        var elapsed = clock.Elapsed;
        var held = GC.GetTotalMemory(forceFullCollection: true) - before;
        var report = v.Report();
        GC.KeepAlive(v);
        GC.KeepAlive(messages);
        var t = report.Tables.Single();
        Assert.True((report.Differences, t.EmptiedKeys, t.NotFullyChecked, t.RowsInState) == (0L, Keys, null, 1L), report.ToText());
        var line = string.Create(CultureInfo.InvariantCulture, $"{Keys} keys emptied before a first load ended: {held / (double)Keys:F1} bytes per key on the heap ({report.StateBytes / (double)Keys:F1} in the state); {Keys / elapsed.TotalSeconds:F0} deletes/s, {bytes / elapsed.TotalSeconds / 1e6:F0} MB/s of JSON ({bytes / Keys} bytes per message)");
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "perf-emptied.txt"), line);
        Assert.True(held < 64L * Keys, line);
        Assert.True(report.StateBytes < 64L * Keys, line);
    }
}
