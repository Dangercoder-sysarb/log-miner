using System.Globalization;
using System.Text;
using System.Text.Json;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The consumer of docs/nats.md (<see cref="DocsConsumer"/>) on streams written by hand, no server: the cases a review of heapkey found where the recipe
/// gave a row another row's value that is not in the log, kept a row the table does not have, or lost one, and the cases a model of the recipe and of
/// the miner's loads found (scratch, not in the repo). The table is (id, v, doc), doc a value that is not in the log: {"unavailable": true} in every
/// change, its value in a load. A story: transactions parted by " / "; "c2x" inserts row 2 with v x, "d2x" deletes it, "u1x>2x" changes row 1 into
/// row 2; "[" begins a load, "r2x:D2" is a row of it with doc D2, "]" ends it (its rows: the r since "["). The copy: "1x:D1 2y:~" (~: not known).
/// </summary>
public sealed class DocsConsumerTests
{
    private static string Play(string story, DocsConsumer? consumer = null, Func<char, string>? value = null)
    {
        value ??= v => v.ToString();
        consumer ??= new DocsConsumer();
        var (block, seqNo, load, rows) = (0x10, 0UL, 0, 0);
        string V(char v) => JsonSerializer.Serialize(value(v));
        string Image(char id, char v, string? doc) => $"{{\"id\":{id},\"v\":{V(v)},\"doc\":{(doc is null ? "{\"unavailable\":true}" : JsonSerializer.Serialize(doc))}}}";
        string Source(string more) => $"\"source\":{{\"server\":\"s\",\"db\":\"d\",\"incarnation\":\"i1\",\"schema\":\"dbo\",\"table\":\"t\",{more}}}";
        void Add(string json) => consumer.Apply(new StreamMessage(++seqNo, "cdc.s.d.dbo.t", null, Encoding.UTF8.GetBytes(json)));
        foreach (var transaction in story.Split(" / "))
        {
            var lsn = $"0000002A:{++block:X8}:0001";
            var seq = 0;
            foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                switch (c[0])
                {
                    case '[':
                        rows = 0;
                        Add($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L{++load}\",\"phase\":\"begin\"}},{Source($"\"snapshot\":\"L{load}\"")}}}");
                        break;
                    case ']':
                        Add($"{{\"op\":\"l\",\"key\":null,\"before\":null,\"after\":null,\"load\":{{\"id\":\"L{load}\",\"phase\":\"end\",\"rows\":{rows}}},{Source($"\"snapshot\":\"L{load}\"")}}}");
                        break;
                    case 'r':
                        rows++;
                        Add($"{{\"op\":\"r\",\"key\":{{\"id\":{c[1]}}},\"before\":null,\"after\":{Image(c[1], c[2], c[4..])},{Source($"\"snapshot\":\"L{load}\"")}}}");
                        break;
                    default:
                    {
                        var (before, after, key) = c[0] switch
                        {
                            'c' => ("null", Image(c[1], c[2], null), c[1]),
                            'd' => (Image(c[1], c[2], null), "null", c[1]),
                            _ => (Image(c[1], c[2], null), Image(c[4], c[5], null), c[4]),
                        };
                        Add($"{{\"op\":\"{c[0]}\",\"key\":{{\"id\":{key}}},\"before\":{before},\"after\":{after},{Source($"\"commit_lsn\":\"{lsn}\",\"seq\":{seq++}")}}}");
                        break;
                    }
                }
            }
        }
        // the copy, as the story writes it
        var back = new Dictionary<string, char>();
        foreach (var v in "abcdmnqtxyz") { back[JsonSerializer.Serialize(value(v))] = v; }
        return string.Join(" ", consumer.Rows("d", "dbo.t").OrderBy(r => r.Key, StringComparer.Ordinal).Select(r =>
        {
            var doc = r.Value["doc"];
            var v = back.TryGetValue(r.Value["v"], out var c) ? c.ToString(CultureInfo.InvariantCulture) : r.Value["v"];
            return $"{JsonDocument.Parse(r.Key).RootElement.GetProperty("id").GetInt32()}{v}:{(doc.Contains("unavailable", StringComparison.Ordinal) ? "~" : JsonSerializer.Deserialize<string>(doc))}";
        }));
    }

    /// <summary>
    /// A value that is not in the log comes only from the row a change takes away. An insert, or a row moved where nothing was taken away, keeps it
    /// unavailable: before, it took the value of the row that was under its key, another row (the review's three forms).
    /// </summary>
    [Theory]
    [InlineData("[ r1a:D1 r2b:D2 ] / c2m d2b", "1a:D1 2m:~")]              // a heap's MERGE that inserts onto the key of a row it deletes, the insert first
    [InlineData("[ r7x:OLD r9z:D9 ] / [ c7y r9z:D9 ]", "7y:~ 9z:D9")]      // a row a gap left in the copy; its load runs; an insert onto its key
    [InlineData("[ r4d:D4 ] / u1a>4a u4d>2d", "2d:D4 4a:~")]               // the copy has row 4, not row 1: row 1 moves onto 4, row 4 onto 2
    [InlineData("[ r1a:D1 r2b:D2 ] / u1a>2a u2b>1b", "1b:D2 2a:D1")]       // an exchange: each row keeps its own
    [InlineData("[ r1x:D1 r2x:D2 ] / u1x>2x u2x>1x", "1x:D2 2x:D1")]       // alike rows too, on a copy that has them
    public void A_value_not_in_the_log_comes_only_from_the_row_taken_away(string story, string copy) => Assert.Equal(copy, Play(story));

    /// <summary>
    /// A row a gap left in the copy (its delete was lost) and its load runs: a transaction inserts a row alike on its key and deletes it again (or a
    /// clustered key changed and changed back). The delete takes the stale row set aside, and the row inserted stayed as one the load saw changed:
    /// the load's end kept it. Now the key is left to the load when the one row that came onto it and the row set aside are both before: the load
    /// keeps it if it reads it. The review's finding and the conditions a model of the recipe showed are needed.
    /// </summary>
    [Theory]
    [InlineData("[ r7x:OLD r9z:D9 ] / [ c7x d7x r9z:D9 ]", "9z:D9")]
    [InlineData("[ r1x:D1 r2x:OLD r9z:D9 ] / [ d1x c2x d2x c1x r9z:D9 ]", "1x:~ 9z:D9")]      // the measured clustered there-and-back
    [InlineData("[ r1a:D1 r2x:D2 ] / [ c2x d2x r1a:D1 r2x:N2 ]", "1a:D1 2x:N2")]             // a heap's MERGE alike, and the load reads the key
    [InlineData("[ r1a:D1 r2x:D2 ] / [ u2x>2y / c2y d2y r1a:D1 ]", "1a:D1 2y:~")]            // the key was touched before, in the same load: it stays
    [InlineData("[ r4y:D4 r1y:OLD ] / [ c2x u4y>1y c1y d2x d1y c4y r4y:N4 ]", "1y:~ 4y:N4")] // two rows came onto key 1: the one that left is not told
    public void A_row_inserted_and_deleted_on_the_key_of_a_stale_row_while_its_load_runs_is_left_to_the_load(string story, string copy) => Assert.Equal(copy, Play(story));

    /// <summary>
    /// On a copy that lacks the rows (the stream began after they were there, no load yet), a change does not take away a row this transaction wrote
    /// under its before's key that is not its before: the row it is of was there unseen (`written`). Without that, an exchange, or a MERGE that moves a
    /// row onto, or inserts one on, the key of a row it deletes, lost the row that came. (With a load the chunk is read again there, which hides this.)
    /// </summary>
    [Theory]
    [InlineData("u1a>2a u2b>1b", "1b:~ 2a:~")]
    [InlineData("u1a>2a d2b", "2a:~")]
    [InlineData("c2m d2b", "2m:~")]
    public void On_a_copy_that_lacks_the_rows_a_change_does_not_take_away_a_row_this_transaction_wrote_that_is_not_its_before(string story, string copy) =>
        Assert.Equal(copy, Play(story));

    /// <summary>
    /// Every row a row arrives on is set aside, not only the first: a stale row set aside did not make room for a row of the transaction that a second
    /// arrival found there, and the delete of that one took the row just written (found by the model, on a gap's load).
    /// </summary>
    [Fact]
    public void Every_row_a_row_arrives_on_is_set_aside() =>
        Assert.Equal("1y:~ 2y:~ 3x:D3", Play("[ r1x:D1 r2x:OLD r3x:D3 r4y:D2 ] / [ r1x:D1 / c2y d1x u4y>1y c2y d2y u1y>1y r3x:D3 ]"));

    /// <summary>
    /// While a load runs the copy may lack rows (the first load, a gap's): a row this transaction wrote and then took away again may stand for a row
    /// alike that the copy lacks, so its values that are not in the log are not carried (found by the model: a heap's rows alike moved through key 4
    /// while the first load ran gave row 1 the value of row 2). On a copy that has the rows, with no load, they are carried.
    /// </summary>
    [Theory]
    [InlineData("[ r2y:D2 / u2y>4y u4y>1y u4y>2y ]", "1y:~ 2y:~")]
    [InlineData("[ r1x:D1 ] / u1x>2x u2x>1x", "1x:D1")]                  // changed and changed back, with no load: the row keeps its value
    public void While_a_load_runs_a_row_this_transaction_wrote_gives_no_value_not_in_the_log(string story, string copy) => Assert.Equal(copy, Play(story));

    /// <summary>
    /// A consumer whose store does not keep a value as it came (a datetime2 with seven digits kept with six, as a Postgres timestamp does) compares like
    /// with like: the after images as they came with a before image as it came, a row of its copy with a before image as it would keep it. Comparing a
    /// row read back from the store with a before image as it came kept a row the table does not have (the review: an insert whose key changes on a
    /// clustered key), and on a heap lost one of two alike rows that exchanged keys.
    /// </summary>
    [Theory]
    [InlineData("c3t d3t c6t", "6t:~")]
    [InlineData("c3t d3t", "")]
    [InlineData("[ r1t:D1 r2t:D2 ] / u1t>2t u2t>1t", "1t:D2 2t:D1")]
    [InlineData("[ r1a:D1 r2b:D2 ] / c2t d2b u2t>3t", "1a:D1 3t:~")]          // a heap's MERGE inserts, then the row inserted moves on
    public void A_store_that_keeps_values_otherwise_compares_like_with_like(string story, string copy)
    {
        static string Value(char v) => v == 't' ? "2026-11-26T10:15:00.1234567" : v.ToString();
        // the store keeps a timestamp to the microsecond
        var consumer = new DocsConsumer(json => json.Length == 29 && json[11] == 'T' ? json[..^2] + "\"" : json);
        Assert.Equal(copy, Play(story, consumer, v => Value(v)).Replace("\"2026-11-26T10:15:00.123456\"", "t", StringComparison.Ordinal));
    }
}
