using System.Globalization;
using System.Text;

namespace LogMiner.Verify.Tests;

/// <summary>
/// What anybody who follows the stream can know: a plain replica, built the way the design tells consumers to (changes above the database's
/// high-water mark applied in order, rows of a load upserted, a repeated message id passed over), with whole values in dictionaries - no
/// hashes, no compact rows, no epochs. It decides which damage to a stream can be seen at all:
/// <list type="bullet">
/// <item>a later message contradicts what the replica holds for its row (a before image, a row of a load, an insert onto a row that is there,
/// a change or a load's row for a key a complete replica lacks, or one the stream emptied and no row came to since), or</item>
/// <item>the replica is not the table when the next complete load begins.</item>
/// </list>
/// Everything else nobody can see, and the verifier is not asked to (see <see cref="StreamVerifierProperties.Nothing_is_missed"/>).
/// </summary>
internal sealed class Oracle
{
    private const string Unknown = "\u0000unknown";

    private sealed class Table
    {
        /// <summary>By key. More than one row on a key only inside a transaction (two rows of a heap exchanging keys).</summary>
        public readonly Dictionary<string, List<Row>> Rows = new(StringComparer.Ordinal);
        public readonly HashSet<string> Loads = new(StringComparer.Ordinal);
        /// <summary>Keys whose row may not be there: in the transaction that moved it onto a key nothing was known about, a row with its values
        /// left the key (two rows that exchange their keys, or one that moves there and on). Nobody can tell which; the next message of the key
        /// can.</summary>
        public readonly HashSet<string> Maybe = new(StringComparer.Ordinal);
        /// <summary>Of a key in <see cref="Maybe"/>, the loads that ran when its doubt arose; and keys whose row stays only if the row unlike it that
        /// left the key in the transaction that brought it there was another one there unseen, with the loads that ran then. A load of these that ends
        /// without having read the key says the row is not there: the miner reads a chunk again where a transaction committed while it was read
        /// brought a row onto a key and a row left that key (design.md, section 4), so such a row is read after the transaction.</summary>
        public readonly Dictionary<string, string[]> MaybeDuring = new(StringComparer.Ordinal), Supposed = new(StringComparer.Ordinal);
        /// <summary>Keys the stream emptied while the replica is not complete: a transaction said who was on them, and when it ended none was. Until
        /// a row comes there nobody is on them, as on a key a complete replica lacks. (No limit: the verifier remembers so many and says when it
        /// stops.)</summary>
        public readonly HashSet<string> Empty = new(StringComparer.Ordinal);
        public bool Complete;
        /// <summary>Whether the replica knows if a row is on the key it lacks.</summary>
        public bool Knows(string key) => Complete || Empty.Contains(key);
    }

    /// <summary>A row of the replica as what it may be: its values, or the values of each row it may be. When more than one of the rows that came onto
    /// a key where one may not be fits the before image of one that leaves, which of them left nobody can tell: the one that stays may be any of
    /// them, and only an image that none of them fits says something.</summary>
    private sealed class Row(Dictionary<string, string> values)
    {
        public readonly List<Dictionary<string, string>> Ways = [values];
        /// <summary>May this be the row the image is of?</summary>
        public bool Fits(Dictionary<string, string> image) => Ways.Any(w => !Contradict(w, image));
    }

    private sealed class Db
    {
        public string? Incarnation;
        public (string Commit, int Seq)? Position;
        public string? Transaction;
        public readonly HashSet<string> Ids = new(StringComparer.Ordinal);
        public readonly HashSet<(Table, string)> Touched = [];
        /// <summary>Keys a row moved onto in this transaction that nothing was known about: a row may have been there, and leave next.</summary>
        public readonly HashSet<(Table, string)> OntoUnknown = [];
        /// <summary>The keys a row came onto from another key while nothing was known about them (also in <see cref="OntoUnknown"/>), or onto a row
        /// that may not be there (the first of its rows): if a row alike leaves the key next, which of the two left nobody can tell (see
        /// <see cref="Table.Maybe"/>).</summary>
        public readonly HashSet<(Table, string)> MovedOnto = [];
        /// <summary>Keys where the stream has said who was on them in this transaction: a row that may have been there left (or was kept as one that
        /// may not be there), or a row left the key and none is there (also a row the replica never had). Nothing more may be there unseen, and
        /// without a row in the replica the key is empty.</summary>
        public readonly HashSet<(Table, string)> Spent = [];
        /// <summary>Keys of <see cref="Spent"/> whose row left where a row was inserted while nothing was known about the key: the row that left may have
        /// been one there unseen alike the row inserted (a MERGE on a heap that inserts first), so the key is not known to be empty after the transaction
        /// (within it the row that left is taken for the one inserted).</summary>
        public readonly HashSet<(Table, string)> Unsure = [];
        /// <summary>0 before the database's first message, 1 in its first transaction when that came first (its beginning may not be in the stream,
        /// so what it emptied is not known to be empty), 2 after.</summary>
        public int Head;
        /// <summary>This transaction began with <see cref="Head"/> 1: what it emptied is not known to be empty after it either.</summary>
        public bool AtHead;
    }

    private readonly Dictionary<SimDb, Db> _dbs = [];
    private readonly Dictionary<SimTable, Table> _tables = [];
    /// <summary>The first thing that showed, or null.</summary>
    public string? Seen { get; private set; }
    public bool ByChain { get; private set; }

    private void See(string what, bool chain)
    {
        if (Seen is not null) return;
        (Seen, ByChain) = (what, chain);
    }

    /// <summary>A JSON value as what it means: 1 and "1" differ, "å" and "å" do not, half a surrogate pair is itself.</summary>
    public static string Canonical(string json)
    {
        if (json.StartsWith('{')) return Unknown;
        if (!json.StartsWith('"')) return json;
        var sb = new StringBuilder("\"");
        for (var i = 1; i < json.Length - 1; i++)
        {
            if (json[i] != '\\') { sb.Append(json[i]); continue; }
            var c = json[++i];
            if (c == 'u') { sb.Append((char)int.Parse(json.AsSpan(i + 1, 4), NumberStyles.HexNumber, CultureInfo.InvariantCulture)); i += 4; }
            else sb.Append(c switch { 'n' => '\n', 't' => '\t', 'r' => '\r', 'b' => '\b', 'f' => '\f', _ => c });
        }
        return sb.ToString();
    }

    private static char Class(string canonical) => canonical[0] switch { '"' => 's', 'n' => 'n', 't' or 'f' => 'b', _ => '1' };

    /// <summary>Do two values of a column that both sides know say different things? A value of another JSON kind is a column that was retyped.</summary>
    public static bool Contradict(string a, string b) =>
        a != Unknown && b != Unknown && a != b && (Class(a) == Class(b) || Class(a) == 'n' || Class(b) == 'n');

    private static bool Contradict(Dictionary<string, string> row, Dictionary<string, string> image) =>
        row.Any(c => image.TryGetValue(c.Key, out var v) && Contradict(c.Value, v));

    private static Dictionary<string, string> Values(List<(string Name, string Json)> image) => image.ToDictionary(c => c.Name, c => Canonical(c.Json), StringComparer.Ordinal);
    private static string Key(IEnumerable<string> values) => string.Join("\u0001", values.Select(Canonical));

    public void Add(Ev e)
    {
        if (!_dbs.TryGetValue(e.Table.Db, out var db)) _dbs.Add(e.Table.Db, db = new Db());
        if (!_tables.TryGetValue(e.Table, out var t)) _tables.Add(e.Table, t = new Table());
        if (!e.IsChange && !db.Ids.Add(e.Id)) return; // delivered again
        if (db.Incarnation != e.Incarnation)
        {
            if (db.Incarnation is not null) db.Head = 2; // the stream went on: the new incarnation's first transaction is whole
            // another database under the name: nothing known holds
            foreach (var other in _tables.Where(x => x.Key.Db == e.Table.Db)) { other.Value.Rows.Clear(); other.Value.Loads.Clear(); other.Value.Maybe.Clear(); other.Value.MaybeDuring.Clear(); other.Value.Supposed.Clear(); other.Value.Empty.Clear(); other.Value.Complete = false; }
            (db.Incarnation, db.Position, db.Transaction, db.AtHead) = (e.Incarnation, null, null, false);
            db.Touched.Clear();
            db.OntoUnknown.Clear();
            db.MovedOnto.Clear();
            db.Spent.Clear();
            db.Unsure.Clear();
        }
        // a load's message before any transaction of the database: the first transaction after it is whole. Inside the first transaction it says nothing of
        // that transaction's beginning (a capture that starts again publishes a load's begin, then the transaction again: a review)
        if (e.Op is 'l' or 'r' && db.Head == 0) db.Head = 2;
        if (e.Op == 'l')
        {
            if (e.Phase == "begin") t.Loads.Add(e.Snapshot!);
            else
            {
                EndTransaction(db);
                if (t.Loads.Contains(e.Snapshot!))
                {
                    // a row this load saw come where it may not be, or one that stays only if a row unseen left its key, and this load did not read: the
                    // first was not there; the second is not, or the row that left came unseen (a change is lost either way); taken for one that may not be
                    foreach (var (key, loads) in t.MaybeDuring.ToList())
                        if (loads.Contains(e.Snapshot!) && t.Maybe.Remove(key)) { t.Rows.Remove(key); t.MaybeDuring.Remove(key); }
                    foreach (var (key, loads) in t.Supposed.ToList())
                        if (loads.Contains(e.Snapshot!) && t.Rows.ContainsKey(key))
                        {
                            See($"load {e.Snapshot} did not read row {key} that came while it ran and stays only if the row that left was another one unseen: {e}", chain: false);
                            t.Supposed.Remove(key);
                            t.Maybe.Add(key);
                        }
                }
                // the replica is complete: every key it lacks is empty, not only those the stream emptied
                if (t.Loads.Remove(e.Snapshot!)) { t.Complete = true; t.Empty.Clear(); }
            }
            return;
        }
        if (e.Op == 'r')
        {
            EndTransaction(db);
            if (e.Key is null) return;
            var (key, row) = (Key(e.Key.Select(k => k.Json)), Values(e.After!));
            if (t.Rows.TryGetValue(key, out var has))
            {
                if (!has[0].Fits(row)) See($"a row of a load differs: {e}", chain: false);
            }
            else if (t.Complete) See($"a row of a load that a complete replica lacks: {e}", chain: false);
            else if (t.Empty.Contains(key)) See($"a row of a load on a key the stream emptied: {e}", chain: false);
            t.Empty.Remove(key);
            t.Rows[key] = [new Row(row)];
            t.Maybe.Remove(key);
            t.MaybeDuring.Remove(key);
            t.Supposed.Remove(key);
            return;
        }
        var position = (e.CommitLsn!, e.Seq);
        if (db.Position is { } last && (string.CompareOrdinal(position.Item1, last.Commit) < 0 || (position.Item1 == last.Commit && position.Seq <= last.Seq))) return;
        if (db.Transaction != e.CommitLsn)
        {
            EndTransaction(db);
            db.Head = db.Head == 0 ? 1 : 2;
            db.AtHead = db.Head == 1;
        }
        (db.Transaction, db.Position) = (e.CommitLsn, position);
        if (e.Key is null) return;
        var names = e.Key.Select(k => k.Name).ToList();
        var ka = Key(e.Key.Select(k => k.Json));
        var kb = e.Before is null ? ka : Key(names.Select(n => e.Before.First(c => c.Name == n).Json));
        var leaves = e.Op == 'd' || kb != ka; // the key of the before image has one row less
        // a change of the row there says more of it than the load's end could
        t.Supposed.Remove(kb);
        t.Supposed.Remove(ka);
        if (e.Before is not null)
        {
            var before = Values(e.Before);
            if (t.Rows.TryGetValue(kb, out var rows) && rows.Count > 0)
            {
                var mayBe = t.Maybe.Contains(kb) && db.MovedOnto.Contains((t, kb)); // a row came onto one that may not be there, the first of the rows
                if (leaves && db.MovedOnto.Contains((t, kb)) && rows[^1].Fits(before) && (!mayBe || rows[0].Fits(before)))
                {
                    // the row that came onto this key in this transaction leaves again, or one alike that was there unseen (or may not be there)
                    // does: whether a row stays here nobody can tell (two rows that exchange their keys in one statement, or one that moves there
                    // and on in two). Once: what leaves after it is the row that stayed
                    rows.RemoveRange(0, rows.Count - 1);
                    t.Maybe.Add(kb);
                    t.MaybeDuring[kb] = [.. t.Loads];
                    db.MovedOnto.Remove((t, kb));
                    db.OntoUnknown.Remove((t, kb));
                    db.Spent.Add((t, kb));
                }
                else
                {
                    // the row this is the before image of; if none is, the stream said something else about this row before. The first that is: a
                    // row that was on the key when another came leaves before anything else happens to the key (nats.md: the row set aside that is
                    // the before image is taken first). Where rows came onto one that may not be there, one that came if it can be: that one is
                    // there (had the one that may not be there left while two came, two would stay)
                    var came = mayBe ? rows.FindLastIndex(r => r.Fits(before)) : -1;
                    var which = came > 0 ? came : rows.FindIndex(r => r.Fits(before));
                    if (which < 0 && db.OntoUnknown.Remove((t, kb))) { which = -2; db.MovedOnto.Remove((t, kb)); db.Spent.Add((t, kb)); t.Supposed[kb] = [.. t.Loads]; } // the row that was there unseen
                    else if (which < 0) { See($"a before image differs: {e}", chain: true); which = rows.Count - 1; }
                    if (which >= 0)
                    {
                        var left = rows[which];
                        rows.RemoveAt(which);
                        // Of the rows that came, which left is not told here when more than one fits the image: each that stays may be the one that
                        // left, and only an image none of them fits says something. (The last that came was taken for the one that left, and so the
                        // values of the other for known: a correct stream was seen to differ at that row's next change. Found by Nothing_is_missed;
                        // the first that came fails the same way when the two rows' values are exchanged.)
                        if (came > 0) foreach (var r in rows.Where(r => r.Fits(before)).ToList()) r.Ways.AddRange(left.Ways);
                    }
                    if (mayBe && which == 0)
                    {
                        // the row that may not have been there was, and it is what left: the one that came stays
                        t.Maybe.Remove(kb);
                        db.MovedOnto.Remove((t, kb));
                        db.Spent.Add((t, kb));
                        if (rows.Count > 0) t.Supposed[kb] = [.. t.Loads];
                    }
                    else if (mayBe && leaves && which > 0)
                    {
                        // the one that came leaves as itself: the one that may not be there was not, or it would have left when this one came
                        rows.RemoveAt(0);
                        db.MovedOnto.Remove((t, kb));
                        t.Maybe.Remove(kb); // what is left came here: it is there (it stood as one that may not be, which a load's end now takes away)
                    }
                    if (rows.Count == 0)
                    {
                        t.Rows.Remove(kb);
                        t.Maybe.Remove(kb);
                        // a row left the key and none is there: nothing unseen may be there until the transaction ends (the row it had, the one
                        // inserted, or the one that came and left as itself)
                        if (leaves)
                        {
                            if (db.OntoUnknown.Remove((t, kb))) db.Unsure.Add((t, kb));
                            db.Spent.Add((t, kb));
                        }
                    }
                }
            }
            else if (t.Complete) See($"a change of a row that a complete replica lacks: {e}", chain: true);
            else if (t.Empty.Contains(kb)) See($"a change of a row on a key the stream emptied in a transaction before: {e}", chain: true);
            else if (db.Spent.Contains((t, kb)) && db.Head != 1) See($"a change of a row on a key this transaction emptied: {e}", chain: true);
            else
            {
                db.OntoUnknown.Remove((t, kb));
                db.MovedOnto.Remove((t, kb));
                // a row the replica never had left the key: none is there now, and nothing unseen may be until the transaction ends
                if (leaves) db.Spent.Add((t, kb));
            }
        }
        if (e.After is not null)
        {
            if (!t.Rows.TryGetValue(ka, out var rows))
            {
                t.Rows.Add(ka, rows = []);
                // a row inserted on such a key is as one that came from another: a row may have been there (a MERGE that inserts first). But a
                // row alike that leaves next is the one inserted, so it is not as one that moved there. Not on a key the stream emptied
                if (!t.Knows(ka) && !db.Spent.Contains((t, ka))) db.OntoUnknown.Add((t, ka));
                if (!t.Knows(ka) && e.Op == 'u' && leaves && !db.Spent.Contains((t, ka))) db.MovedOnto.Add((t, ka));
                t.Empty.Remove(ka);
            }
            else if (t.Maybe.Contains(ka) && (e.Op == 'c' || leaves))
            {
                // the row there may not be: if it is, it leaves next, with its values (it is the first row of the key)
                db.MovedOnto.Add((t, ka));
            }
            rows.Add(new Row(Values(e.After)));
            t.Supposed.Remove(ka); // the row there is the one this change wrote
            db.Touched.Add((t, ka));
        }
    }

    /// <summary>When a transaction is over, a key has one row: two means that the one that was there was deleted without the stream saying so. A key
    /// the stream said who was on, with no row on it now, is empty until a row comes there.</summary>
    private void EndTransaction(Db db)
    {
        foreach (var (t, key) in db.Touched)
        {
            if (!t.Rows.TryGetValue(key, out var rows) || rows.Count < 2) continue;
            // a row that may not have been there and did not leave was not there
            if (!t.Maybe.Remove(key)) See($"a row arrived on key {key} that had one", chain: true);
            rows.RemoveRange(0, rows.Count - 1);
        }
        if (!db.AtHead)
            foreach (var (t, key) in db.Spent)
                if (!t.Complete && !t.Rows.ContainsKey(key) && !db.Unsure.Contains((t, key))) t.Empty.Add(key);
        db.Unsure.Clear();
        db.Touched.Clear();
        db.OntoUnknown.Clear();
        db.MovedOnto.Clear();
        db.Spent.Clear();
        db.Transaction = null;
    }

    /// <summary>Is the replica the table? Asked where a load of every table begins: if not, that load must show it.</summary>
    public void CompareWithTables(IEnumerable<SimTable> tables)
    {
        // (a transaction that was the last of its incarnation never ended in the stream: what it left open is not known to be wrong)
        foreach (var (db, known) in _dbs)
            if (known.Incarnation == db.Incarnation) EndTransaction(known);
        foreach (var table in tables.Where(t => t.Keyed))
        {
            _tables.TryGetValue(table, out var t);
            if (t is null || _dbs[table.Db].Incarnation != table.Db.Incarnation) continue; // nothing known of it as it is now
            var truth = table.Rows.Values.ToDictionary(r => Key(table.KeyCols.Select(k => r[k])), r => r.ToDictionary(c => c.Key, c => Canonical(c.Value), StringComparer.Ordinal), StringComparer.Ordinal);
            foreach (var (key, rows) in t.Rows)
            {
                if (!truth.TryGetValue(key, out var row)) { if (!t.Maybe.Contains(key)) See($"the replica has a row {key} that {table.Name} does not have", chain: false); }
                else if (!rows[0].Fits(row)) See($"the replica's row {key} is not that of {table.Name}", chain: false);
            }
            if (t.Complete && truth.Keys.FirstOrDefault(k => !t.Rows.ContainsKey(k)) is { } missing) See($"a complete replica lacks row {missing} of {table.Name}", chain: false);
            if (truth.Keys.FirstOrDefault(t.Empty.Contains) is { } emptied) See($"{table.Name} has row {emptied} on a key the stream emptied", chain: false);
        }
    }
}
