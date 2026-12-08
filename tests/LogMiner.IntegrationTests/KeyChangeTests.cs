using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using LogMiner.Capture;
using LogMiner.Schema;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using LogMiner.Verify;
using Microsoft.Data.SqlClient;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>
/// A change of the primary key, through the real engine (TDE, CDC): what is published when the primary key is the clustered index (dbo.c), and when
/// it is not: a heap (dbo.h) and a table clustered on another column (dbo.g), both with a nonclustered primary key. Cases: one row, two rows that
/// exchange their keys in one statement, two such rows alike in every other column, a key changed and changed back in one transaction, an inserted
/// row whose key changes in its transaction, rows that shift onto each other's keys (also alike), a MERGE that moves a row onto, or inserts one on, the
/// key of a row it deletes (also alike); an update of a unique column that is not the key (dbo.hu); a heap with an off-row value (dbo.hl), also with the
/// MERGE. Then which way of applying the messages gives the table's rows, from a copy that is whole, from one a load after the changes completes, and
/// from one whose first load runs while they commit (that load reads the chunk again where a row came onto a key and a row left it in one
/// transaction); logminer-verify over each stream; and the consumer of docs/nats.md.
/// </summary>
public sealed partial class KeyChangeTests(ITestOutputHelper output)
{
    private const string Ddl = """
        CREATE TABLE dbo.h (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_h PRIMARY KEY NONCLUSTERED (id));
        CREATE TABLE dbo.c (id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_c PRIMARY KEY CLUSTERED (id));
        CREATE TABLE dbo.g (g int NOT NULL, id int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_g PRIMARY KEY NONCLUSTERED (id));
        CREATE CLUSTERED INDEX cx_g ON dbo.g (g);
        CREATE TABLE dbo.hu (id int NOT NULL, k int NOT NULL, v varchar(10) NOT NULL, CONSTRAINT pk_hu PRIMARY KEY NONCLUSTERED (id), CONSTRAINT uq_hu UNIQUE NONCLUSTERED (k));
        CREATE TABLE dbo.hl (id int NOT NULL, v varchar(10) NOT NULL, doc varchar(max) NULL, CONSTRAINT pk_hl PRIMARY KEY NONCLUSTERED (id));

        """;

    private static readonly string[] Tables = ["h", "c", "g", "hu", "hl"];

    /// <summary>One case: its rows (keys relative to <paramref name="Base"/>) and its statement. Each case has keys of its own.</summary>
    private sealed record Case(string Table, string Name, int Base, (int Id, string V)[] Rows, string Template)
    {
        public string Title => $"{Table} {Name}";
        public bool Holds(int id) => id > Base && id < Base + 100;
        public string Sql => Placeholder().Replace(Template, m => m.Value switch
        {
            "{t}" => "dbo." + Table,
            "{join}" => Table == "hl" ? "LOOP JOIN" : "HASH JOIN", // with a varchar(max) column a hash join deletes first, a loop join inserts first (measured)
            "{cols}" => Table switch { "g" => "(g, id, v)", "hl" => "(id, v, doc)", _ => "(id, v)" },
            "{vals}" => Table switch { "g" => "(0, s.id, s.v)", "hl" => "(s.id, s.v, REPLICATE(CONVERT(varchar(max), s.v), 9000))", _ => "(s.id, s.v)" },
            _ when m.Value.StartsWith("{row:", StringComparison.Ordinal) => RowSql(Table, Base, int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture), m.Groups[2].Value),
            _ when m.Value.StartsWith("[[", StringComparison.Ordinal) => (Base * 10 + int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture)).ToString(CultureInfo.InvariantCulture),
            _ => (Base + int.Parse(m.Groups[4].Value, CultureInfo.InvariantCulture)).ToString(CultureInfo.InvariantCulture),
        });
        public string Insert => $"INSERT dbo.{Table} VALUES {string.Join(", ", Rows.Select(r => RowSql(Table, Base, r.Id, r.V)))};";
    }

    [GeneratedRegex(@"\{t\}|\{join\}|\{cols\}|\{vals\}|\{row:(\d+):(\w+)\}|\[\[(\d+)\]\]|\[(\d+)\]")]
    private static partial Regex Placeholder();

    private static string RowSql(string table, int b, int id, string v) => table switch
    {
        "g" => $"(0, {b + id}, '{v}')",
        "hu" => $"({b + id}, {b * 10 + id}, '{v}')",
        "hl" => $"({b + id}, '{v}', REPLICATE(CONVERT(varchar(max), '{v}'), 9000))", // off-row: in no change, only in a load
        _ => $"({b + id}, '{v}')",
    };

    private static List<Case> Cases()
    {
        const string exchange = "UPDATE {t} SET id = CASE id WHEN [1] THEN [2] ELSE [1] END WHERE id IN ([1], [2]);";
        // one statement that moves a row onto a key, or inserts one there, and deletes the row that had it (the order is the plan's)
        const string mergeMoved = "MERGE {t} AS t USING (VALUES ([1], [2]), ([2], NULL)) AS s (id, newid) ON t.id = s.id WHEN MATCHED AND s.newid IS NOT NULL THEN UPDATE SET id = s.newid WHEN MATCHED THEN DELETE;";
        const string mergeInserted = "MERGE {t} AS t USING (VALUES ([2], 'm')) AS s (id, v) ON t.v = s.v WHEN NOT MATCHED BY TARGET THEN INSERT {cols} VALUES {vals} WHEN NOT MATCHED BY SOURCE AND t.id = [2] THEN DELETE OPTION ({join});";
        // the same inserting a row alike the one it deletes (matched on a column no row has)
        const string mergeInsertedAlike = "MERGE {t} AS t USING (VALUES ([2], 'x', '-')) AS s (id, v, w) ON t.v = s.w WHEN NOT MATCHED BY TARGET THEN INSERT {cols} VALUES {vals} WHEN NOT MATCHED BY SOURCE AND t.id = [2] THEN DELETE OPTION (HASH JOIN);";
        var list = new List<Case>();
        var b = 0;
        foreach (var t in new[] { "h", "c", "g" })
        {
            list.Add(new(t, "one row", b += 100, [(1, "a"), (2, "b")], "UPDATE {t} SET id = [5] WHERE id = [1];"));
            list.Add(new(t, "exchange", b += 100, [(1, "a"), (2, "b")], exchange));
            list.Add(new(t, "exchange alike", b += 100, [(1, "x"), (2, "x")], exchange));
            list.Add(new(t, "there and back", b += 100, [(1, "x")], "BEGIN TRAN; UPDATE {t} SET id = [2] WHERE id = [1]; UPDATE {t} SET id = [1] WHERE id = [2]; COMMIT;"));
            list.Add(new(t, "insert, then its key", b += 100, [(1, "a")], "BEGIN TRAN; INSERT {t} VALUES {row:3:c}; UPDATE {t} SET id = [6] WHERE id = [3]; COMMIT;"));
            list.Add(new(t, "shift", b += 100, [(1, "a"), (2, "b"), (3, "c")], "UPDATE {t} SET id = id + 1 WHERE id BETWEEN [1] AND [3];"));
            list.Add(new(t, "merge: moved onto a deleted row's key", b += 100, [(1, "a"), (2, "b")], mergeMoved));
            list.Add(new(t, "merge: inserted onto a deleted row's key", b += 100, [(1, "a"), (2, "b")], mergeInserted));
            // alike rows: what a copy that lacks them cannot tell from one row moved on, or a row inserted and deleted again (a review of heapkey)
            list.Add(new(t, "shift alike", b += 100, [(1, "x"), (2, "x"), (3, "x")], "UPDATE {t} SET id = id + 1 WHERE id BETWEEN [1] AND [3];"));
            list.Add(new(t, "merge alike: moved onto a deleted row's key", b += 100, [(1, "x"), (2, "x")], mergeMoved));
            list.Add(new(t, "merge alike: inserted onto a deleted row's key", b += 100, [(1, "a"), (2, "x")], mergeInsertedAlike));
        }
        list.Add(new("hu", "unique column", b += 100, [(1, "a"), (2, "b")], "UPDATE {t} SET k = [[3]] WHERE id = [1];"));
        list.Add(new("hu", "unique column exchange", b += 100, [(1, "a"), (2, "b")], "UPDATE {t} SET k = CASE k WHEN [[1]] THEN [[2]] ELSE [[1]] END WHERE id IN ([1], [2]);"));
        list.Add(new("hl", "one row, off-row value", b += 100, [(1, "a"), (2, "b")], "UPDATE {t} SET id = [5] WHERE id = [1];"));
        list.Add(new("hl", "exchange, off-row values", b += 100, [(1, "a"), (2, "b")], exchange));
        list.Add(new("hl", "merge: moved onto a deleted row's key", b += 100, [(1, "a"), (2, "b")], mergeMoved));
        list.Add(new("hl", "merge: inserted onto a deleted row's key", b += 100, [(1, "a"), (2, "b")], mergeInserted)); // the row inserted has its own off-row value
        return list;
    }

    /// <summary>What each case publishes, in order: op, before and after (key relative to the case, then v; hu: /k; hl: ~ for a value that is unavailable).</summary>
    private static string[] Published(Case c) => (c.Table, c.Name) switch
    {
        ("c", "one row") => ["d 1a>", "c >5a"],
        ("c", "exchange") => ["u 1a>1b", "u 2b>2a"],
        ("c", "exchange alike") => ["u 1x>1x", "u 2x>2x"], // the keys stay, and so do the values: SQL Server still logs both rows
        ("c", "there and back") => ["d 1x>", "c >2x", "d 2x>", "c >1x"],
        ("c", "insert, then its key") => ["c >3c", "d 3c>", "c >6c"],
        ("c", "shift") => ["d 1a>", "u 2b>2a", "u 3c>3b", "c >4c"],
        ("c", "merge: moved onto a deleted row's key") => ["d 1a>", "d 2b>", "c >2a"],
        ("c", "merge: inserted onto a deleted row's key") => ["d 2b>", "c >2m"],
        ("c", "shift alike") => ["d 1x>", "u 2x>2x", "u 3x>3x", "c >4x"],
        ("c", "merge alike: moved onto a deleted row's key") => ["d 1x>", "d 2x>", "c >2x"],
        ("c", "merge alike: inserted onto a deleted row's key") => ["d 2x>", "c >2x"],
        ("hu", "unique column") => ["u 1/1a>1/3a"],
        ("hu", "unique column exchange") => ["u 1/1a>1/2a", "u 2/2b>2/1b"],
        ("hl", "one row, off-row value") => ["u 1a~>5a~"],
        ("hl", "exchange, off-row values") => ["u 1a~>2a~", "u 2b~>1b~"],
        ("hl", "merge: moved onto a deleted row's key") => ["u 1a~>2a~", "d 2b~>"],
        ("hl", "merge: inserted onto a deleted row's key") => ["c >2m~", "d 2b~>"],
        (_, "one row") => ["u 1a>5a"],
        (_, "exchange") => ["u 1a>2a", "u 2b>1b"],
        (_, "exchange alike") => ["u 1x>2x", "u 2x>1x"],
        (_, "there and back") => ["u 1x>2x", "u 2x>1x"],
        (_, "insert, then its key") => ["c >3c", "u 3c>6c"],
        (_, "shift") => ["u 1a>2a", "u 2b>3b", "u 3c>4c"],
        (_, "merge: moved onto a deleted row's key") => ["u 1a>2a", "d 2b>"],
        (_, "merge: inserted onto a deleted row's key") => ["c >2m", "d 2b>"],
        (_, "shift alike") => ["u 1x>2x", "u 2x>3x", "u 3x>4x"],
        (_, "merge alike: moved onto a deleted row's key") => ["u 1x>2x", "d 2x>"],
        (_, "merge alike: inserted onto a deleted row's key") => ["c >2x", "d 2x>"],
        _ => throw new InvalidOperationException(c.Title),
    };

    /// <summary>Ways to apply c, u and d to a copy. Loads (r, l) are applied as docs/nats.md says, whatever the rule.</summary>
    private enum Rule
    {
        /// <summary>docs/nats.md before: c, u: upsert after (columns that are unavailable kept from the row under after's key); d: delete.</summary>
        UpsertAfter,
        /// <summary>u, d: delete before's key; c, u: upsert after.</summary>
        DeleteBeforeKey,
        /// <summary>u, d: delete before's key only if the row there is before; c, u: upsert after.</summary>
        DeleteBeforeKeyIfItIsBefore,
        /// <summary>A row that another one arrives on is set aside for the transaction: u, d take away before from there first, else delete before's key.</summary>
        SetAside,
        /// <summary>docs/nats.md now: as <see cref="SetAside"/> (every row a row arrives on, in order), a row this transaction wrote under before's key that
        /// is not before stays, columns that are unavailable come only from the row taken away (not from a row this transaction wrote while a load
        /// runs), and a key whose one arrival and the row set aside are both before is left to the load (not touched).</summary>
        Documented,
    }

    private static readonly Rule[] Rules = Enum.GetValues<Rule>();

    // ---- the three setups ------------------------------------------------------------------------------------------------------------

    /// <summary>
    /// Rows inserted through the stream and a load before the cases: the copy of each case starts as the table. Every case runs in its own
    /// transaction(s), and a second load follows.
    /// </summary>
    [Fact]
    public async Task Key_changes_are_published_as_logged_and_only_the_documented_rule_keeps_a_whole_copy_right()
    {
        var cases = Cases();
        await using var h = await CaptureHarness.CreateAsync(Ddl, Tables);
        var log = new StringBuilder();
        var failures = new List<string>();
        try
        {
            foreach (var t in Tables) await h.SqlAsync(string.Join("\n", cases.Where(c => c.Table == t).Select(c => c.Insert)));
            await h.PumpAllAsync();
            await EncryptedAsync(h, log);
            foreach (var t in Tables) await LoadAsync(h, t, "first." + t);
            var before = new Dictionary<string, Dictionary<int, Dictionary<string, string>>>();
            foreach (var t in Tables) before[t] = await RowsAsync(h, t);
            var byCase = new Dictionary<Case, List<JsonElement>>();
            foreach (var c in cases)
            {
                var n = h.Sink.Count;
                await h.SqlAsync(c.Sql);
                await h.PumpAllAsync();
                byCase[c] = [.. h.Sink.Snapshot().Skip(n).Select(Json)];
            }
            foreach (var t in Tables) await LoadAsync(h, t, "second." + t);
            var after = new Dictionary<string, Dictionary<int, Dictionary<string, string>>>();
            foreach (var t in Tables) after[t] = await RowsAsync(h, t);

            CheckPublished(cases, byCase, log, failures, raw: true);

            // each rule from the table as it was before the case, over the case's messages
            log.AppendLine("== each rule on a whole copy (the table before the case, then the case's messages)");
            var wrong = Rules.ToDictionary(r => r, _ => new List<string>());
            var wholeDiffs = new Dictionary<(Rule, string), string>();
            foreach (var c in cases)
                foreach (var rule in Rules)
                {
                    var copy = new Copy(rule);
                    foreach (var (id, row) in before[c.Table].Where(r => c.Holds(r.Key))) copy.Rows[id] = new Dictionary<string, string>(row);
                    foreach (var e in byCase[c]) copy.Apply(e);
                    var diff = Diff(c, copy.Rows, after[c.Table]);
                    log.AppendLine(CultureInfo.InvariantCulture, $"{c.Title,-36} {rule,-28} {(diff.Length == 0 ? "right" : "WRONG: " + diff)}");
                    if (diff.Length > 0) wrong[rule].Add(c.Title);
                    wholeDiffs[(rule, c.Title)] = diff;
                }
            // the alike cases are wrong where the distinct ones are, and the MERGEs of dbo.hl as those of dbo.h, except: a rule that deletes before's key only
            // if the row there is before deletes the row an alike MERGE brought (the distinct one it leaves), and every rule but the documented one gives
            // the row dbo.hl's MERGE inserts the off-row value of the row under its key, the row it deletes. The documented one leaves it unavailable:
            // not known until a load (pinned below, and right after the second load)
            string[] alike = ["h shift alike", "h merge alike: moved onto a deleted row's key", "h merge alike: inserted onto a deleted row's key", "g shift alike", "g merge alike: moved onto a deleted row's key", "g merge alike: inserted onto a deleted row's key"];
            Expect("whole copy", wrong, new()
            {
                [Rule.UpsertAfter] = ["h one row", "h there and back", "h insert, then its key", "h shift", "h merge: moved onto a deleted row's key", "h merge: inserted onto a deleted row's key", "g one row", "g there and back", "g insert, then its key", "g shift", "g merge: moved onto a deleted row's key", "g merge: inserted onto a deleted row's key", "hl one row, off-row value", "hl exchange, off-row values", .. alike, "hl merge: moved onto a deleted row's key", "hl merge: inserted onto a deleted row's key"],
                [Rule.DeleteBeforeKey] = ["h exchange", "h exchange alike", "h shift", "h merge: moved onto a deleted row's key", "h merge: inserted onto a deleted row's key", "g exchange", "g exchange alike", "g shift", "g merge: moved onto a deleted row's key", "g merge: inserted onto a deleted row's key", "hl exchange, off-row values", .. alike, "hl merge: moved onto a deleted row's key", "hl merge: inserted onto a deleted row's key"],
                [Rule.DeleteBeforeKeyIfItIsBefore] = ["h exchange alike", "g exchange alike", "hl exchange, off-row values", .. alike, "hl merge: inserted onto a deleted row's key"],
                [Rule.SetAside] = ["hl merge: inserted onto a deleted row's key"],
                [Rule.Documented] = ["hl merge: inserted onto a deleted row's key"],
            }, failures);
            Pinned("whole copy", wholeDiffs, new()
            {
                [(Rule.Documented, "hl merge: inserted onto a deleted row's key")] = "2m~ for 2m=m",         // not known
                [(Rule.SetAside, "hl merge: inserted onto a deleted row's key")] = "2m=b for 2m=m",          // the deleted row's
                [(Rule.DeleteBeforeKeyIfItIsBefore, "hl merge: inserted onto a deleted row's key")] = "2m=b for 2m=m",
            }, failures);

            // each rule over the whole stream, from its first insert, after the second load
            var all = h.Sink.Snapshot();
            WholeStream("whole stream, after the second load", cases, all, after, null, log, failures);
            Verifier(all, log, failures, dropEach: cases.SelectMany(c => byCase[c]).ToList());
            ConsumerOfTheDocs(h, cases, all, after, new() { ["hl merge: inserted onto a deleted row's key"] = "2m~ for 2m=m" }, log, failures);
        }
        finally
        {
            output.WriteLine(log.ToString());
        }
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    /// <summary>
    /// Rows the stream never saw (inserted before CDC was enabled, the capture started at the end of the log): the cases change them before any load,
    /// and the copy starts empty. A first load, which begins after the changes, and a second one follow.
    /// </summary>
    [Fact]
    public async Task Rows_the_stream_never_saw_are_right_in_every_copy_once_a_load_that_began_after_their_changes_ends()
    {
        var cases = Cases();
        await using var h = await UnseenAsync(cases);
        var log = new StringBuilder();
        var failures = new List<string>();
        try
        {
            await EncryptedAsync(h, log);
            foreach (var c in cases)
            {
                await h.SqlAsync(c.Sql);
                await h.PumpAllAsync();
            }
            foreach (var t in Tables) await LoadAsync(h, t, "first." + t);
            foreach (var t in Tables) await LoadAsync(h, t, "second." + t);
            var after = new Dictionary<string, Dictionary<int, Dictionary<string, string>>>();
            foreach (var t in Tables) after[t] = await RowsAsync(h, t);
            var all = h.Sink.Snapshot();
            CheckPublished(cases, ByCase(cases, all), log, failures, raw: false);
            WholeStream("after the first load", cases, all, after, "first.", log, failures);
            WholeStream("after the second load", cases, all, after, null, log, failures);
            Verifier(all, log, failures, dropEach: null);
            ConsumerOfTheDocs(h, cases, all, after, [], log, failures);
        }
        finally
        {
            output.WriteLine(log.ToString());
        }
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    /// <summary>
    /// Rows the stream never saw, changed while the first load of their table reads them: the load drops the rows the changes touched (their keys,
    /// before and after), so the changes are all a copy has of them, and where a row came onto a key and a row left it in one transaction it reads the
    /// chunk again, so its rows come after the changes (before, the documented rule lacked a row of alike rows exchanging keys, a review found the
    /// whole family). dbo.h and dbo.g are read again; dbo.c (a clustered key: no transaction there brought a row onto a key of the chunk's rows and
    /// took one away) and dbo.hu are not, so their changes still meet a copy that lacks the rows. A second load follows. dbo.hl is loaded, not changed:
    /// its off-row values are in no change.
    /// </summary>
    [Fact]
    public async Task Rows_changed_while_the_first_load_reads_them_are_read_again_where_a_row_came_onto_a_key_and_left_it_and_the_documented_rule_is_right()
    {
        var cases = Cases().Where(c => c.Table != "hl").ToList();
        await using var h = await UnseenAsync(cases);
        var log = new StringBuilder();
        var failures = new List<string>();
        try
        {
            await EncryptedAsync(h, log);
            var reads = new Dictionary<string, int>();
            foreach (var t in Tables)
            {
                var ran = false;
                var during = new DuringRead(new SqlSnapshotSource(TestServer.ConnectionString()), async _ =>
                {
                    if (ran) return;
                    ran = true;
                    foreach (var c in cases.Where(c => c.Table == t)) await h.SqlAsync(c.Sql);
                }, () => LogEndAsync(h.Db));
                await LoadAsync(h, t, "first." + t, during);
                reads[t] = during.Reads;
            }
            log.AppendLine("== chunk reads of the first loads: " + string.Join(", ", reads.Select(r => $"{r.Key} {r.Value}")));
            foreach (var (t, n) in reads)
                if (n != (t is "h" or "g" ? 2 : 1)) failures.Add($"the first load of {t} read its chunk {n} time(s), expected {(t is "h" or "g" ? 2 : 1)}");
            foreach (var t in Tables) await LoadAsync(h, t, "second." + t);
            var after = new Dictionary<string, Dictionary<int, Dictionary<string, string>>>();
            foreach (var t in Tables) after[t] = await RowsAsync(h, t);
            var all = h.Sink.Snapshot();
            CheckPublished(cases, ByCase(cases, all), log, failures, raw: false);
            var wrong = WholeStream("after the first load (it ran while the rows changed)", cases, all, after, "first.", log, failures, expectRight: false);
            // dbo.h and dbo.g: the chunk's rows come after the changes, so a row a rule lacks is read; a row it keeps that the table does not have stays
            // when the load saw its key changed: upsert after keeps the row under the old key (changed and changed back, the insert whose key changed;
            // in the shift and the exchanges a row came onto that key, in the MERGEs the delete took the key). dbo.c and dbo.hu: every rule right on a
            // copy that lacks the rows (a clustered key's changes say which row is where)
            Expect("first load inside", wrong, new()
            {
                [Rule.UpsertAfter] = ["h there and back", "h insert, then its key", "g there and back", "g insert, then its key"],
                [Rule.DeleteBeforeKey] = [],
                [Rule.DeleteBeforeKeyIfItIsBefore] = [],
                [Rule.SetAside] = [],
                [Rule.Documented] = [],
            }, failures);
            WholeStream("after the second load", cases, all, after, null, log, failures);
            Verifier(all, log, failures, dropEach: null);
            ConsumerOfTheDocs(h, cases, all, after, [], log, failures);
        }
        finally
        {
            output.WriteLine(log.ToString());
        }
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    // ---- checks ------------------------------------------------------------------------------------------------------------------------

    private static void CheckPublished(List<Case> cases, Dictionary<Case, List<JsonElement>> byCase, StringBuilder log, List<string> failures, bool raw)
    {
        log.AppendLine("== published");
        foreach (var c in cases)
        {
            var changes = byCase[c].Where(e => e.GetProperty("op").GetString() is "c" or "u" or "d").ToList();
            var got = changes.Select(e => Render(c, e)).ToArray();
            var want = Published(c);
            var same = got.SequenceEqual(want);
            log.AppendLine(CultureInfo.InvariantCulture, $"{c.Title,-36} {string.Join(", ", got)}{(same ? "" : "   EXPECTED " + string.Join(", ", want))}");
            if (!same) failures.Add($"{c.Title}: published {string.Join(", ", got)}, expected {string.Join(", ", want)}");
            // one transaction per case (two statements in one for some), in seq order, and the key of a message is after's (before's for a d)
            if (changes.Select(e => e.GetProperty("source").GetProperty("commit_lsn").GetString()).Distinct().Count() > 1) failures.Add($"{c.Title}: more than one transaction");
            var seqs = changes.Select(e => e.GetProperty("source").GetProperty("seq").GetInt32()).ToList();
            if (!seqs.SequenceEqual(seqs.Order())) failures.Add($"{c.Title}: not in seq order");
            foreach (var e in changes)
            {
                var image = e.GetProperty(e.GetProperty("op").GetString() == "d" ? "before" : "after");
                if (e.GetProperty("key").GetProperty("id").GetRawText() != image.GetProperty("id").GetRawText()) failures.Add($"{c.Title}: the key is not that of {(image.ValueKind == JsonValueKind.Object ? "the image" : "-")}");
            }
            if (raw) foreach (var e in changes) log.AppendLine("    " + e.GetRawText());
        }
    }

    /// <summary>Each rule over every message of each table from the start, compared case by case with the table at the end of the loads named
    /// <paramref name="atLoad"/> (prefix and table), or at the end of the stream. Returns the cases each rule gets wrong.</summary>
    private static Dictionary<Rule, List<string>> WholeStream(string what, List<Case> cases, IReadOnlyList<SinkMessage> all, Dictionary<string, Dictionary<int, Dictionary<string, string>>> table,
        string? atLoad, StringBuilder log, List<string> failures, bool expectRight = true)
    {
        log.AppendLine($"== each rule over the stream, {what}");
        var wrong = Rules.ToDictionary(r => r, _ => new List<string>());
        foreach (var t in Tables)
        {
            var messages = all.Select(Json).Where(e => e.GetProperty("source").GetProperty("table").GetString() == t).ToList();
            foreach (var rule in Rules)
            {
                var copy = new Copy(rule);
                foreach (var e in messages) copy.Apply(e);
                var rows = atLoad is null ? copy.Rows : copy.AtLoadEnd[atLoad + t];
                foreach (var c in cases.Where(c => c.Table == t))
                {
                    var diff = Diff(c, rows, table[t]);
                    log.AppendLine(CultureInfo.InvariantCulture, $"{c.Title,-36} {rule,-28} {(diff.Length == 0 ? "right" : "WRONG: " + diff)}");
                    if (diff.Length > 0) wrong[rule].Add(c.Title);
                }
                // rows of no case (none are expected): the table has none
                var outside = rows.Keys.Concat(table[t].Keys).Where(id => !cases.Any(c => c.Table == t && c.Holds(id))).Distinct().ToList();
                if (t != "hl" && outside.Count > 0) failures.Add($"{what}: {t} {rule}: rows of no case {string.Join(", ", outside)}");
            }
        }
        if (expectRight)
            foreach (var (rule, cs) in wrong)
                if (cs.Count > 0) failures.Add($"{what}: {rule} gets wrong: {string.Join("; ", cs)}");
        return wrong;
    }

    private static void Expect(string what, Dictionary<Rule, List<string>> wrong, Dictionary<Rule, string[]> expected, List<string> failures)
    {
        foreach (var rule in Rules)
            if (!wrong[rule].Order(StringComparer.Ordinal).SequenceEqual(expected[rule].Order(StringComparer.Ordinal)))
                failures.Add($"{what}: {rule} gets wrong [{string.Join("; ", wrong[rule])}], expected [{string.Join("; ", expected[rule])}]");
    }

    /// <summary>The difference a rule leaves in a case, exactly.</summary>
    private static void Pinned(string what, Dictionary<(Rule, string), string> diffs, Dictionary<(Rule Rule, string Case), string> expected, List<string> failures)
    {
        foreach (var ((rule, title), diff) in expected)
            if (diffs.GetValueOrDefault((rule, title)) != diff) failures.Add($"{what}: {rule} on {title}: {diffs.GetValueOrDefault((rule, title)) ?? "<not run>"}, expected {diff}");
    }

    /// <summary>logminer-verify over the stream as it was published (markers included): no difference, every table compared with a load. With
    /// <paramref name="dropEach"/>, also the stream without each of those changes, one at a time: every one is noticed.</summary>
    private static void Verifier(IReadOnlyList<SinkMessage> all, StringBuilder log, List<string> failures, List<JsonElement>? dropEach)
    {
        static VerificationReport Run(IReadOnlyList<SinkMessage> all, int without, Action<VerificationReport>? watch = null)
        {
            var v = new StreamVerifier();
            for (var i = 0; i < all.Count; i++)
            {
                if (i == without) continue;
                v.Add(all[i].Destination, all[i].Payload.Span, all[i].MessageId, (ulong)(i + 1));
                watch?.Invoke(v.Report());
            }
            return v.Report();
        }
        // keys the stream emptied before a table's first load ended, which the verifier remembers until it ends: how many the cases make at once
        var emptied = 0L;
        var report = Run(all, -1, r => emptied = Math.Max(emptied, r.Tables.Sum(t => t.EmptiedKeys)));
        log.AppendLine("== logminer-verify").Append(report.ToText()).AppendLine(CultureInfo.InvariantCulture, $"keys remembered as emptied before a first load ended, at most at once: {emptied}");
        if (!report.Clean) failures.Add("logminer-verify: differences in the stream as published:\n" + report.ToText());
        if (report.Tables.FirstOrDefault(t => t.NotFullyChecked is not null) is { } partly) failures.Add($"logminer-verify: {partly.Name} not fully checked: {partly.NotFullyChecked}");
        if (report.Count(Verdict.Verified) != Tables.Length) failures.Add($"logminer-verify: {report.Count(Verdict.Verified)} of {Tables.Length} tables verified");
        if (dropEach is null) return;
        var ids = dropEach.Where(e => e.GetProperty("op").GetString() is "c" or "d" || e.GetProperty("before").GetRawText() != e.GetProperty("after").GetRawText())
            .Select(e => e.GetProperty("source").GetProperty("lsn").GetString()).ToHashSet();
        var indexes = Enumerable.Range(0, all.Count).Where(i => Json(all[i]) is var e && e.GetProperty("op").GetString() is "c" or "u" or "d" && ids.Contains(e.GetProperty("source").GetProperty("lsn").GetString())).ToList();
        var unnoticed = indexes.Where(i => Run(all, i).Clean).ToList();
        log.AppendLine(CultureInfo.InvariantCulture, $"each change of the cases taken away, one at a time: {indexes.Count}, unnoticed {unnoticed.Count}");
        foreach (var i in unnoticed) failures.Add("logminer-verify does not notice a lost change: " + Encoding.UTF8.GetString(all[i].Payload.Span));
        if (indexes.Count == 0) failures.Add("no change to take away");
    }

    /// <summary>
    /// The consumer of docs/nats.md (<see cref="DocsConsumer"/>), the documented rule written once more, over the stream up to the second loads (the
    /// cases are behind it, the second loads have not corrected anything yet): it gets wrong exactly the cases of <paramref name="wrongBefore"/>, each
    /// with that difference; and over the whole stream it ends with the tables.
    /// </summary>
    private static void ConsumerOfTheDocs(CaptureHarness h, List<Case> cases, IReadOnlyList<SinkMessage> all, Dictionary<string, Dictionary<int, Dictionary<string, string>>> table,
        Dictionary<string, string> wrongBefore, StringBuilder log, List<string> failures)
    {
        var second = Enumerable.Range(0, all.Count).First(i => Json(all[i]) is var e && e.GetProperty("op").GetString() == "l" && e.GetProperty("load").GetProperty("id").GetString()!.StartsWith("second.", StringComparison.Ordinal));
        // the clustered key's changes come in SQL Server's order (the check the backup tests' outcome makes, on the real stream of every case here)
        var disorder = StreamChecks.ClusteredOrder(all.Select((m, i) => new StreamMessage((ulong)(i + 1), m.Destination, m.MessageId, m.Payload.ToArray())), "c");
        log.AppendLine($"== dbo.c out of SQL Server's order: {disorder.Count}");
        if (disorder.Count > 0) failures.Add($"dbo.c: {string.Join("; ", disorder.Take(3))}");
        foreach (var (what, count) in new[] { ("before the second loads", second), ("the whole stream", all.Count) })
        {
            var consumer = new DocsConsumer();
            for (var i = 0; i < count; i++) consumer.Apply(new StreamMessage((ulong)(i + 1), all[i].Destination, all[i].MessageId, all[i].Payload.ToArray()));
            log.AppendLine($"== the consumer of docs/nats.md, {what}");
            var wrong = new List<string>();
            foreach (var t in Tables)
            {
                var rows = consumer.Rows(h.Db, "dbo." + t).ToDictionary(r => KeyId(r.Key), r => r.Value);
                foreach (var c in cases.Where(c => c.Table == t))
                {
                    var diff = Diff(c, rows, table[t]);
                    log.AppendLine(CultureInfo.InvariantCulture, $"{c.Title,-36} {(diff.Length == 0 ? "right" : "WRONG: " + diff)}");
                    if (diff.Length > 0) wrong.Add($"{c.Title}: {diff}");
                }
                var outside = rows.Keys.Concat(table[t].Keys).Where(id => !cases.Any(c => c.Table == t && c.Holds(id))).ToList();
                if (outside.Count > 0) failures.Add($"the consumer of docs/nats.md, {what}: {t}: rows of no case {string.Join(", ", outside)}");
            }
            var expected = count == all.Count ? [] : wrongBefore.Select(w => $"{w.Key}: {w.Value}").ToList();
            if (!wrong.Order(StringComparer.Ordinal).SequenceEqual(expected.Order(StringComparer.Ordinal)))
                failures.Add($"the consumer of docs/nats.md, {what}: wrong [{string.Join("; ", wrong)}], expected [{string.Join("; ", expected)}]");
        }
    }

    // ---- the copy --------------------------------------------------------------------------------------------------------------------

    /// <summary>A consumer's copy of one table, keyed by id, applying c, u and d by its rule and loads as docs/nats.md says.</summary>
    private sealed class Copy(Rule rule)
    {
        private readonly Dictionary<int, List<Dictionary<string, string>>> _aside = [];
        private readonly Dictionary<int, Dictionary<string, string>> _written = [];
        private readonly Dictionary<int, int> _came = [], _left = [];
        private readonly HashSet<int> _mine = [];
        private string? _transaction;
        private (string Id, HashSet<int> Loaded, HashSet<int> Touched)? _load;

        public Dictionary<int, Dictionary<string, string>> Rows { get; } = [];
        /// <summary>The rows at the end of each load, by its id.</summary>
        public Dictionary<string, Dictionary<int, Dictionary<string, string>>> AtLoadEnd { get; } = [];

        public void Apply(JsonElement e)
        {
            switch (e.GetProperty("op").GetString())
            {
                case "c": Change(e, null, Row(e.GetProperty("after"))); break;
                case "u": Change(e, Row(e.GetProperty("before")), Row(e.GetProperty("after"))); break;
                case "d": Change(e, Row(e.GetProperty("before")), null); break;
                case "r":
                {
                    var row = Row(e.GetProperty("after"));
                    Rows[Id(row)] = row;
                    if (_load is { } open && open.Id == e.GetProperty("source").GetProperty("snapshot").GetString()) open.Loaded.Add(Id(row));
                    break;
                }
                case "l":
                {
                    var marker = e.GetProperty("load");
                    var id = marker.GetProperty("id").GetString()!;
                    if (marker.GetProperty("phase").GetString() == "begin") { _load = (id, [], []); break; }
                    if (_load is { } open && open.Id == id)
                    {
                        if (open.Loaded.Count >= marker.GetProperty("rows").GetInt64())
                            foreach (var key in Rows.Keys.Where(k => !open.Loaded.Contains(k) && !open.Touched.Contains(k)).ToList()) Rows.Remove(key);
                        _load = null;
                    }
                    AtLoadEnd[id] = Rows.ToDictionary(r => r.Key, r => new Dictionary<string, string>(r.Value));
                    break;
                }
            }
        }

        private void Change(JsonElement e, Dictionary<string, string>? before, Dictionary<string, string>? after)
        {
            var commit = e.GetProperty("source").GetProperty("commit_lsn").GetString();
            if (commit != _transaction)
            {
                // what is set aside, and which keys were written, holds for one transaction
                _transaction = commit;
                _aside.Clear();
                _written.Clear();
                _came.Clear();
                _left.Clear();
                _mine.Clear();
            }
            Dictionary<string, string>? taken = null;
            if (before is not null)
            {
                var key = Id(before);
                switch (rule)
                {
                    case Rule.UpsertAfter:
                        if (after is null) Rows.Remove(key);
                        break;
                    case Rule.DeleteBeforeKey:
                        Rows.Remove(key, out taken);
                        break;
                    case Rule.DeleteBeforeKeyIfItIsBefore:
                        if (Rows.TryGetValue(key, out var there) && Same(there, before)) Rows.Remove(key, out taken);
                        break;
                    default:
                        // the documented rule: a u that keeps its key is of the row under it, not of one set aside
                        var keeps = rule == Rule.Documented && after is not null && Id(after) == key;
                        if (!keeps && _aside.TryGetValue(key, out var aside) && aside.FindIndex(r => Same(r, before)) is var i and >= 0)
                        {
                            taken = aside[i];
                            aside.RemoveAt(i);
                            _left[key] = _left.GetValueOrDefault(key) + 1;
                            // the row this transaction wrote is before as well: which left the load tells, once as many rows left the key as came onto it
                            if (rule == Rule.Documented && _load is { } open && _came.GetValueOrDefault(key) == _left[key] && _mine.Contains(key) && Rows.ContainsKey(key) && Same(_written[key], before))
                            {
                                open.Touched.Remove(key);
                                _mine.Remove(key);
                            }
                        }
                        else if (rule == Rule.Documented && _written.TryGetValue(key, out var written) && !Same(written, before)) { } // the copy never had before
                        else
                        {
                            Rows.Remove(key, out taken);
                            if (rule == Rule.Documented && _written.ContainsKey(key) && !keeps) _left[key] = _left.GetValueOrDefault(key) + 1;
                            if (rule == Rule.Documented && _written.ContainsKey(key))
                            {
                                _aside.Remove(key); // the row this transaction wrote left: what is still set aside there is stale
                                if (_load is not null && _came.GetValueOrDefault(key) > 0) taken = null; // a row alike the copy lacks may have left
                            }
                        }
                        break;
                }
            }
            if (after is null) return;
            var at = Id(after);
            Rows.TryGetValue(at, out var under);
            var came = before is null || Id(before) != at;
            if (rule == Rule.SetAside && under is not null && !(_aside.TryGetValue(at, out var held) && held.Count > 0)) _aside[at] = [under]; // it leaves later in this statement
            if (rule == Rule.Documented && came)
            {
                if (under is not null) (_aside.TryGetValue(at, out var list) ? list : _aside[at] = []).Add(under);
                _came[at] = _came.GetValueOrDefault(at) + 1;
            }
            var keep = rule == Rule.UpsertAfter ? under : rule == Rule.Documented ? taken : taken ?? under;
            _written[at] = new Dictionary<string, string>(after);
            foreach (var (column, value) in after.ToList())
                if (Unavailable(value) && keep is not null && keep.TryGetValue(column, out var kept)) after[column] = kept;
            Rows[at] = after;
            if (_load is { } load && load.Touched.Add(at) && rule == Rule.Documented) _mine.Add(at);
        }

        private static bool Same(Dictionary<string, string> a, Dictionary<string, string> b) =>
            a.Keys.Intersect(b.Keys).All(c => a[c] == b[c] || Unavailable(a[c]) || Unavailable(b[c]));
    }

    // ---- helpers ---------------------------------------------------------------------------------------------------------------------

    private static bool Unavailable(string json) => json.Contains("\"unavailable\"", StringComparison.Ordinal);

    private static Dictionary<string, string> Row(JsonElement image) => image.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetRawText());

    private static int Id(Dictionary<string, string> row) => int.Parse(row["id"], CultureInfo.InvariantCulture);

    private static int KeyId(string keyJson)
    {
        using var doc = JsonDocument.Parse(keyJson);
        return doc.RootElement.GetProperty("id").GetInt32();
    }

    private static JsonElement Json(SinkMessage m)
    {
        using var doc = JsonDocument.Parse(m.Payload);
        return doc.RootElement.Clone();
    }

    private static Dictionary<Case, List<JsonElement>> ByCase(List<Case> cases, IReadOnlyList<SinkMessage> all)
    {
        var byCase = cases.ToDictionary(c => c, _ => new List<JsonElement>());
        foreach (var e in all.Select(Json))
        {
            if (e.GetProperty("op").GetString() is not ("c" or "u" or "d")) continue;
            var image = e.GetProperty(e.GetProperty("op").GetString() == "d" ? "before" : "after");
            var table = e.GetProperty("source").GetProperty("table").GetString();
            var id = image.GetProperty("id").GetInt32();
            byCase[cases.Single(c => c.Table == table && c.Holds(id))].Add(e);
        }
        return byCase;
    }

    private static string Render(Case c, JsonElement e) => $"{e.GetProperty("op").GetString()} {RenderImage(c, e.GetProperty("before"))}>{RenderImage(c, e.GetProperty("after"))}";

    private static string RenderImage(Case c, JsonElement image) => image.ValueKind != JsonValueKind.Object ? "" : Render(c.Table, c.Base, Row(image));

    private static string Render(string table, int b, Dictionary<string, string> row)
    {
        var id = Id(row) - b;
        var v = JsonSerializer.Deserialize<string>(row["v"]);
        return table switch
        {
            "hu" => $"{id}/{int.Parse(row["k"], CultureInfo.InvariantCulture) - b * 10}{v}",
            "hl" => $"{id}{v}{(Unavailable(row["doc"]) ? "~" : row["doc"].Length > 3 ? "=" + row["doc"][1] : row["doc"])}",
            _ => $"{id}{v}",
        };
    }

    /// <summary>"" when the copy has exactly the table's rows (of the case, or all of them); else what differs.</summary>
    private static string Diff(Case? c, Dictionary<int, Dictionary<string, string>> copy, Dictionary<int, Dictionary<string, string>> table)
    {
        var b = c?.Base ?? 0;
        var name = c?.Table ?? "";
        string Show(Dictionary<string, string> row) => c is null ? string.Join(",", row.Where(p => p.Key != "doc").Select(p => p.Value)) : Render(name, b, row);
        var diffs = new List<string>();
        foreach (var id in copy.Keys.Union(table.Keys).Where(id => c is null || c.Holds(id)).Order())
        {
            if (!table.TryGetValue(id, out var want)) diffs.Add("not in the table " + Show(copy[id]));
            else if (!copy.TryGetValue(id, out var got)) diffs.Add("missing " + Show(want));
            else if (want.Count != got.Count || want.Any(p => !got.TryGetValue(p.Key, out var g) || g != p.Value)) diffs.Add($"{Show(got)} for {Show(want)}");
        }
        return string.Join("; ", diffs);
    }

    private static async Task<Dictionary<int, Dictionary<string, string>>> RowsAsync(CaptureHarness h, string table) =>
        (await h.TableAsync(table)).ToDictionary(r => int.Parse(r.Key, CultureInfo.InvariantCulture), r => r.Value);

    /// <summary>A database whose rows were there before CDC was enabled, captured from the end of its log: the stream has none of them.</summary>
    private static async Task<CaptureHarness> UnseenAsync(List<Case> cases)
    {
        var h = await CaptureHarness.CreateAsync(Ddl + string.Join("\n", cases.Select(c => c.Insert)) + "\n", Tables);
        try
        {
            await h.SqlAsync("EXEC sys.sp_repldone @xactid = NULL, @xact_seqno = NULL, @numtrans = 0, @time = 0, @reset = 1; EXEC sys.sp_replflush;");
            await h.StartAsTheEngineDoesAsync(); // Auto: the end of the log
            await h.CheckpointAsync(); // a start without a position publishes once its start point is durable
            await h.PumpAllAsync();
            Assert.Equal(0, h.Sink.Count);
            return h;
        }
        catch
        {
            await h.DisposeAsync();
            throw;
        }
    }

    /// <summary>TDE is on: the database is encrypted before the cases run (CreateDatabaseAsync enables it; the scan is waited for).</summary>
    private static async Task EncryptedAsync(CaptureHarness h, StringBuilder log)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        for (var i = 0; ; i++)
        {
            await using var cmd = new SqlCommand("SELECT encryption_state FROM sys.dm_database_encryption_keys WHERE database_id = DB_ID(@d)", conn);
            cmd.Parameters.AddWithValue("@d", h.Db);
            var state = await cmd.ExecuteScalarAsync() as int?;
            if (state == 3) { log.AppendLine("TDE: encrypted (encryption_state 3)"); return; }
            Assert.True(i < 300, $"TDE: encryption_state {state}");
            await Task.Delay(100);
        }
    }

    private static async Task LoadAsync(CaptureHarness h, string table, string id, ISnapshotSource? source = null)
    {
        var layout = await LayoutAsync(h, table);
        var load = new TableSnapshot(layout, id, 1_000) { RetryDelay = TimeSpan.FromMilliseconds(10) };
        h.Capture.RequestSnapshot(load);
        source ??= new SqlSnapshotSource(TestServer.ConnectionString());
        for (var i = 0; i < 200 && !load.Done; i++) await h.PumpOnceAsync(snapshots: source);
        Assert.True(load.Done && !load.Failed, $"load {id}: done={load.Done} error={load.Error}");
        await h.PumpAllAsync();
    }

    private static async Task<TableLayout> LayoutAsync(CaptureHarness h, string table)
    {
        if (h.Capture.Schema?.Tables.FirstOrDefault(l => l.Table == table) is { } known) return known;
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        var schema = await SchemaLoader.LoadAsync(conn, h.Capture.Database, CaptureScope.CdcTrackedTables, h.Capture.LastLsn.IsZero ? null : h.Capture.LastLsn, new HashSet<long>(), CancellationToken.None);
        return schema.Tables.First(l => l.Table == table);
    }

    private static async Task<Lsn> LogEndAsync(string db)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString());
        await conn.OpenAsync();
        await using var cmd = new SqlCommand("SELECT log_end_lsn FROM sys.dm_db_log_stats(DB_ID(@d))", conn);
        cmd.Parameters.AddWithValue("@d", db);
        return Lsn.Parse((string)(await cmd.ExecuteScalarAsync())!);
    }

    /// <summary>Lets something commit while the chunk is being read: after its rows, before its end (as in HistoricalLoadKeyTests).</summary>
    private sealed class DuringRead(ISnapshotSource inner, Func<SnapshotChunk, Task> during, Func<Task<Lsn>> end) : ISnapshotSource
    {
        /// <summary>Chunks read (one read again counts again).</summary>
        public int Reads { get; private set; }

        public async Task<SnapshotChunk> ReadChunkAsync(TableLayout table, object?[]? afterKey, int chunkSize, bool lockTable, CancellationToken ct)
        {
            Reads++;
            var chunk = await inner.ReadChunkAsync(table, afterKey, chunkSize, lockTable, ct);
            await during(chunk);
            return new SnapshotChunk { Table = chunk.Table, Low = chunk.Low, High = await end(), Rows = chunk.Rows, LastKey = chunk.LastKey };
        }
    }
}
