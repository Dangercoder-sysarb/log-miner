using System.Diagnostics;
using System.Text.Json;
using LogMiner.Capture;
using LogMiner.Pipeline;
using LogMiner.Schema;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>
/// A chunk of a load that is read again, on the real engine: writers keep committing transactions that bring a row onto a key and take it away again
/// (an insert whose key is changed and that is deleted: "c k, u k>k+1, d k+1"), so a chunk whose reading such a transaction commits through is read again
/// (a review of 40ff5e8: without end and without a word, before). Then readings under the table's lock (<c>TABLOCK, HOLDLOCK</c> from before L to after
/// H): none of them may be read again while the writers commit, the writers get on meanwhile, and what was delivered makes the table. Also which keys are
/// the clustered index (SchemaLoader), which decides whether a chunk is read again for keys it did not read.
/// </summary>
public sealed class LoadReadAgainTests(ITestOutputHelper output)
{
    private const string Ddl = """
        CREATE TABLE dbo.h (id int NOT NULL, v int NOT NULL, pad nvarchar(40) NULL, CONSTRAINT pk_h PRIMARY KEY NONCLUSTERED (id));
        CREATE TABLE dbo.c (id int NOT NULL, v int NOT NULL, CONSTRAINT pk_c PRIMARY KEY CLUSTERED (id));
        CREATE TABLE dbo.g (g int NOT NULL, id int NOT NULL, CONSTRAINT pk_g PRIMARY KEY NONCLUSTERED (id));
        CREATE CLUSTERED INDEX cx_g ON dbo.g (g);
        CREATE TABLE dbo.u (id int NOT NULL, v int NOT NULL);
        CREATE UNIQUE CLUSTERED INDEX ux_u ON dbo.u (id);
        """;

    [Theory]
    [InlineData("")]
    [InlineData("ALTER DATABASE CURRENT SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE; ")]
    public async Task Chunks_read_again_at_every_reading_are_read_under_the_table_s_lock_and_the_load_ends_with_the_table(string options)
    {
        var db = await TestServer.CreateDatabaseAsync(options + Ddl, "h", "c", "g", "u");
        var log = new System.Text.StringBuilder();
        try
        {
            await TestServer.ExecAsync("INSERT dbo.h (id, v, pad) SELECT TOP (3000) ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 0, N'history' FROM sys.all_objects a CROSS JOIN sys.all_objects b;", db);
            var (dbId, incarnation) = await TestServer.IdentityAsync(db);
            var capture = new DatabaseCapture(dbId, db, incarnation, null, StartPosition.Latest);
            var store = new MemoryCheckpointStore();
            var sink = new MemorySink();
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "it" });
            var settings = new CaptureSettings { MaxRowsPerRead = 2000 };
            await using var reader = new SqlConnection(TestServer.ConnectionString());
            await reader.OpenAsync();
            var source = new EngineLogSource(reader, TestServer.ConnectionString(), CaptureScope.CdcTrackedTables);
            var snapshots = new SqlSnapshotSource(TestServer.ConnectionString());

            async Task PumpAsync()
            {
                await capture.PumpAsync(source, encoder, sink, settings, CancellationToken.None, snapshots);
                await CheckpointCoordinator.FlushAsync([capture], store, null, TimeSpan.Zero, null, CancellationToken.None);
            }

            var sw = Stopwatch.StartNew();
            while ((!capture.Live || capture.HoldingForBaseline || capture.Schema is null) && sw.Elapsed < TimeSpan.FromSeconds(30)) await PumpAsync();
            Assert.True(capture.Live && !capture.HoldingForBaseline, "capture did not go live");

            // the key is the clustered index of dbo.c (a clustered primary key) and dbo.u (a unique clustered index, no primary key), not of the heap dbo.h
            // nor of dbo.g (clustered on another column)
            var layouts = capture.Schema!.Tables.GroupBy(l => l.Table).ToDictionary(g => g.Key, g => g.First().KeyIsClustered);
            Assert.Equal(new Dictionary<string, bool> { ["h"] = false, ["c"] = true, ["g"] = false, ["u"] = true }, layouts);

            using var stop = new CancellationTokenSource();
            var commits = new int[3];
            var writers = Enumerable.Range(0, 3).Select(w => Task.Run(() => WriteAsync(db, w, commits, stop.Token))).ToArray();
            await Task.Delay(300);
            var layout = capture.Schema!.Tables.First(l => l.Table == "h");

            // readings that do not lock the table: such transactions commit through them, so they are read again, and after three in a row locked. Most
            // readings are hit, not all: loads of the one chunk until one was read again (the premise), at most 20
            var unlocked = new List<TableSnapshot>();
            for (var n = 0; n < 20 && !unlocked.Any(l => l.ReadsAgain > 0); n++)
            {
                var load = new TableSnapshot(layout, $"first{n}", 5000) { RetryDelay = TimeSpan.FromMilliseconds(10) };
                unlocked.Add(load);
                capture.RequestSnapshot(load);
                while (!load.Done && sw.Elapsed < TimeSpan.FromSeconds(120)) await PumpAsync();
                log.AppendLine($"unlocked load {n}: done {load.Done}, failed {load.Failed} ({load.Error}), chunks {load.Chunks}, read again {load.ReadsAgain} ({load.LastReadAgain}), locked {load.LockedReads}, writers' commits {commits.Sum()}");
                Assert.True(load.Done && !load.Failed, $"the load did not end: {load.Error}");
                Assert.True(load.ReadsAgain < load.MaxReadsAgain || load.LockedReads >= 1, $"{load.ReadsAgain} readings discarded and none under the lock");
            }
            Assert.True(unlocked.Any(l => l.ReadsAgain > 0), "the premise: the writers committed such a transaction while a chunk was read (in 20 loads none was read again)");

            // every reading under the table's lock: none is read again, while the writers go on committing (they wait for each reading)
            var during = commits.Sum();
            var locked = new TableSnapshot(layout, "locked", 300) { RetryDelay = TimeSpan.FromMilliseconds(10), MaxReadsAgain = 0 };
            capture.RequestSnapshot(locked);
            while (!locked.Done && sw.Elapsed < TimeSpan.FromSeconds(180)) await PumpAsync();
            var after = commits.Sum();
            log.AppendLine($"locked load: done {locked.Done}, failed {locked.Failed} ({locked.Error}), chunks {locked.Chunks}, read again {locked.ReadsAgain}, locked {locked.LockedReads}, writers' commits meanwhile {after - during}");
            Assert.True(locked.Done && !locked.Failed, $"the locked load did not end: {locked.Error}");
            Assert.Equal(0, locked.ReadsAgain);
            Assert.Equal(locked.Chunks, locked.LockedReads);
            Assert.True(locked.Chunks >= 10, $"{locked.Chunks} chunks"); // unlocked, the writers commit through most readings (above): ten without one would be chance
            Assert.True(after - during > 0, "the writers committed nothing while the locked load ran: the premise");
            Assert.Equal(unlocked.Sum(l => l.ReadsAgain), capture.ChunksReadAgain);

            await stop.CancelAsync();
            await Task.WhenAll(writers);
            for (var i = 0; i < 50; i++) await PumpAsync();

            var replica = Replica(sink.Snapshot().Select(m => (m.MessageId, m.Payload)));
            var table = new SortedDictionary<int, int>();
            await using (var conn = new SqlConnection(TestServer.ConnectionString(db)))
            {
                await conn.OpenAsync();
                await using var cmd = new SqlCommand("SELECT id, v FROM dbo.h", conn);
                await using var r = await cmd.ExecuteReaderAsync();
                while (await r.ReadAsync()) table[r.GetInt32(0)] = r.GetInt32(1);
            }
            Assert.Equal(3000, table.Count);
            Assert.Equal(string.Join(",", table.Select(kv => $"{kv.Key}={kv.Value}")), string.Join(",", replica.Select(kv => $"{kv.Key}={kv.Value}")));
        }
        finally
        {
            output.WriteLine(log.ToString());
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A scan that meets neither row of a key (a review of 40ff5e8; *measured* here, SQL Server 2022 CU28 on Linux). On a heap, a MERGE inserts a row 2
    /// alike the row 2 it deletes, logged insert first ("c 2x, d 2x"). The chunk's reading is a table scan and a sort, in physical order: the new row lands
    /// in a free slot the scan has passed, and the old one, on the next page, is gone when the scan, held by a lock on the row between them, comes to it.
    /// So the chunk has no key 2, although the table had a row 2 at every moment. Before, such a transaction made a chunk be read again only where the
    /// chunk held the key: it did not, the chunk's rows went out, and the docs' consumer, whose copy began empty, ended without row 2.
    /// </summary>
    [Fact]
    public async Task A_chunk_whose_scan_met_neither_row_of_a_key_a_MERGE_replaced_is_read_again_and_the_copy_has_the_row()
    {
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.s (id int NOT NULL, v varchar(10) NOT NULL, pad char(2000) NOT NULL, CONSTRAINT pk_s PRIMARY KEY NONCLUSTERED (id));", "s");
        var log = new System.Text.StringBuilder();
        try
        {
            // four rows of 2 kB to a page; the last but one page: 500 (slot 0), a free slot (501, deleted), 502 (slot 2, which the blocker holds); row 2 next
            await TestServer.ExecAsync("""
                INSERT dbo.s (id, v, pad) SELECT TOP (300) 2 + ROW_NUMBER() OVER (ORDER BY (SELECT 1)), 'a', 'p' FROM sys.all_objects;
                INSERT dbo.s (id, v, pad) VALUES (500, 'a', 'p');
                INSERT dbo.s (id, v, pad) VALUES (501, 'a', 'p');
                INSERT dbo.s (id, v, pad) VALUES (502, 'a', 'p');
                INSERT dbo.s (id, v, pad) VALUES (2, 'x', 'p');
                DELETE dbo.s WHERE id = 501;
                """, db);
            var where = await PlacesAsync(db);
            log.AppendLine("before: " + string.Join(", ", where.Select(w => $"{w.Key} at {w.Value}")));
            Assert.True(where[500].Page == where[502].Page && where[2].Page > where[502].Page, "the premise: rows 500 and 502 on a page, row 2 after it");

            var (dbId, incarnation) = await TestServer.IdentityAsync(db);
            var capture = new DatabaseCapture(dbId, db, incarnation, null, StartPosition.Latest);
            var sink = new MemorySink();
            var encoder = new EventEncoder(new EncoderOptions { ServerName = "it" });
            var settings = new CaptureSettings { MaxRowsPerRead = 2000 };
            await using var reader = new SqlConnection(TestServer.ConnectionString());
            await reader.OpenAsync();
            var source = new EngineLogSource(reader, TestServer.ConnectionString(), CaptureScope.CdcTrackedTables);
            var store = new MemoryCheckpointStore();
            async Task PumpAsync(ISnapshotSource? snapshots = null)
            {
                await capture.PumpAsync(source, encoder, sink, settings, CancellationToken.None, snapshots);
                await CheckpointCoordinator.FlushAsync([capture], store, null, TimeSpan.Zero, null, CancellationToken.None);
            }
            var sw = Stopwatch.StartNew();
            while ((!capture.Live || capture.HoldingForBaseline || capture.Schema is null) && sw.Elapsed < TimeSpan.FromSeconds(30)) await PumpAsync();
            Assert.True(capture.Live && !capture.HoldingForBaseline, "capture did not go live");

            await using var blocker = new SqlConnection(TestServer.ConnectionString(db));
            await blocker.OpenAsync();
            await using var hold = blocker.BeginTransaction();
            await using (var cmd = new SqlCommand("UPDATE dbo.s SET v = 'b' WHERE id = 502;", blocker, hold)) await cmd.ExecuteNonQueryAsync();
            var merged = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var snapshots = new HeldRead(new SqlSnapshotSource(TestServer.ConnectionString()), async () =>
            {
                // the scan waits for the blocker's row by now: the MERGE commits, then the blocker lets go
                await Task.Delay(1500);
                try
                {
                    await TestServer.ExecAsync("""
                        WITH t AS (SELECT * FROM dbo.s WHERE id = 2)
                        MERGE t USING (VALUES (2, 'x', '-')) AS s (id, v, w) ON t.v = s.w
                        WHEN NOT MATCHED BY TARGET THEN INSERT (id, v, pad) VALUES (s.id, s.v, 'p')
                        WHEN NOT MATCHED BY SOURCE THEN DELETE OPTION (HASH JOIN);
                        """, db);
                    await hold.RollbackAsync();
                    merged.SetResult(string.Join(", ", (await PlacesAsync(db)).Select(w => $"{w.Key} at {w.Value}")));
                }
                catch (Exception ex)
                {
                    merged.TrySetException(ex);
                    throw;
                }
            });
            var layout = capture.Schema!.Tables.First(l => l.Table == "s");
            Assert.False(layout.KeyIsClustered);
            var load = new TableSnapshot(layout, "first", 5000) { RetryDelay = TimeSpan.FromMilliseconds(10) };
            capture.RequestSnapshot(load);
            while (!load.Done && sw.Elapsed < TimeSpan.FromSeconds(120)) await PumpAsync(snapshots);
            log.AppendLine("after the MERGE: " + await merged.Task);
            log.AppendLine($"readings: {snapshots.Reads}; the first had {snapshots.FirstRows} rows, key 2 {(snapshots.FirstHadKey2 ? "among them" : "NOT among them")}; read again {load.ReadsAgain} ({load.LastReadAgain})");
            Assert.True(load.Done && !load.Failed, $"the load did not end: {load.Error}");
            Assert.False(snapshots.FirstHadKey2, "the premise: the first reading met neither row of key 2");
            for (var i = 0; i < 20; i++) await PumpAsync();

            var consumer = new DocsConsumer();
            var all = sink.Snapshot();
            for (var i = 0; i < all.Count; i++) consumer.Apply(new StreamMessage((ulong)(i + 1), all[i].Destination, all[i].MessageId, all[i].Payload.ToArray()));
            var copy = consumer.Rows(db, "dbo.s").Keys.Select(k => JsonElement.Parse(k).GetProperty("id").GetInt32()).Order().ToList();
            var table = (await PlacesAsync(db, all: true)).Keys.Order().ToList();
            log.AppendLine($"the copy: {copy.Count} rows, row 2 {(copy.Contains(2) ? "there" : "MISSING")}; the table: {table.Count} rows");
            Assert.Equal(table, copy);
            Assert.True(load.ReadsAgain >= 1, "the chunk was not read again");
        }
        finally
        {
            output.WriteLine(log.ToString());
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A reading under the table's lock that cannot have it: a writer's open transaction holds a row of the table. The request waits 1 s and the reading
    /// fails with a lock timeout (1222), as any failing reading does, and leaves no lock behind (XACT_ABORT rolls its transaction back; a pooled connection
    /// is reset only when it is taken again): the writer goes on, and no other session holds a lock on the table. A reading cancelled while it waits the
    /// same. Once the writer commits, the locked reading has the chunk and lets go of the table.
    /// </summary>
    [Fact]
    public async Task A_reading_under_the_table_s_lock_that_cannot_have_it_fails_and_leaves_no_lock_behind()
    {
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.w (id int NOT NULL, v int NOT NULL, CONSTRAINT pk_w PRIMARY KEY NONCLUSTERED (id));", "w");
        var log = new System.Text.StringBuilder();
        try
        {
            await TestServer.ExecAsync("INSERT dbo.w (id, v) VALUES (1, 0), (2, 0), (3, 0);", db);
            var (dbId, incarnation) = await TestServer.IdentityAsync(db);
            TableLayout layout;
            await using (var conn = new SqlConnection(TestServer.ConnectionString()))
            {
                await conn.OpenAsync();
                var schema = await SchemaLoader.LoadAsync(conn, new DatabaseRef(dbId, db, incarnation), CaptureScope.CdcTrackedTables, null, new HashSet<long>(), CancellationToken.None);
                layout = schema.Tables.First(l => l.Table == "w");
            }
            var source = new SqlSnapshotSource(TestServer.ConnectionString());
            await using var writer = new SqlConnection(TestServer.ConnectionString(db));
            await writer.OpenAsync();
            await using var hold = writer.BeginTransaction();
            async Task WriteAsync(string sql) { await using var cmd = new SqlCommand(sql, writer, hold) { CommandTimeout = 5 }; await cmd.ExecuteNonQueryAsync(); }
            await WriteAsync("UPDATE dbo.w SET v = 1 WHERE id = 2;");
            var writerSession = Convert.ToInt32(await new SqlCommand("SELECT @@SPID;", writer, hold).ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);

            var sw = Stopwatch.StartNew();
            var timedOut = await Assert.ThrowsAsync<SqlException>(() => source.ReadChunkAsync(layout, null, 100, lockTable: true, CancellationToken.None));
            log.AppendLine($"the locked reading failed after {sw.ElapsedMilliseconds} ms: {timedOut.Number} {timedOut.Message}");
            Assert.Equal(1222, timedOut.Number);
            Assert.InRange(sw.Elapsed, TimeSpan.FromMilliseconds(900), TimeSpan.FromSeconds(10));
            await WriteAsync("UPDATE dbo.w SET v = 1 WHERE id = 3;"); // the writer goes on
            Assert.Equal(0, await LocksAsync(db, "dbo.w", except: writerSession));

            using (var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(300)))
            {
                var cancelled = await Assert.ThrowsAnyAsync<Exception>(() => source.ReadChunkAsync(layout, null, 100, lockTable: true, cancel.Token));
                log.AppendLine($"the locked reading cancelled while it waited: {cancelled.GetType().Name}");
            }
            await WriteAsync("UPDATE dbo.w SET v = 2 WHERE id = 1;");
            Assert.Equal(0, await LocksAsync(db, "dbo.w", except: writerSession));

            await hold.CommitAsync();
            var chunk = await source.ReadChunkAsync(layout, null, 100, lockTable: true, CancellationToken.None);
            Assert.True(chunk.Locked);
            Assert.Equal(3, chunk.Rows.Count);
            Assert.Equal(0, await LocksAsync(db, "dbo.w", except: -1));
        }
        finally
        {
            output.WriteLine(log.ToString());
            await TestServer.DropDatabaseAsync(db);
        }
    }

    /// <summary>Locks on the table held or asked for by sessions other than <paramref name="except"/>.</summary>
    private static async Task<int> LocksAsync(string db, string table, int except)
    {
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM sys.dm_tran_locks WHERE resource_database_id = DB_ID() AND resource_type = 'OBJECT' AND resource_associated_entity_id = OBJECT_ID(@t) AND request_session_id <> @except AND request_session_id <> @@SPID;", conn);
        cmd.Parameters.AddWithValue("@t", table);
        cmd.Parameters.AddWithValue("@except", except);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }

    /// <summary>Where rows are: (page, slot) by id, of the rows the test places (all: every row).</summary>
    private static async Task<Dictionary<int, (int Page, int Slot)>> PlacesAsync(string db, bool all = false)
    {
        var places = new Dictionary<int, (int Page, int Slot)>();
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync();
        await using var cmd = new SqlCommand($"SELECT id, sys.fn_PhysLocFormatter(%%physloc%%) FROM dbo.s {(all ? "" : "WHERE id IN (2, 500, 502)")};", conn);
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            var parts = r.GetString(1).Trim('(', ')').Split(':'); // (file:page:slot)
            places[r.GetInt32(0)] = (int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture), int.Parse(parts[2], System.Globalization.CultureInfo.InvariantCulture));
        }
        return places;
    }

    /// <summary>The first reading starts something that runs while it is held (it waits for a lock); what each reading returned.</summary>
    private sealed class HeldRead(ISnapshotSource inner, Func<Task> meanwhile) : ISnapshotSource
    {
        public int Reads { get; private set; }
        public int FirstRows { get; private set; }
        public bool FirstHadKey2 { get; private set; }

        public async Task<SnapshotChunk> ReadChunkAsync(TableLayout table, object?[]? afterKey, int chunkSize, bool lockTable, CancellationToken ct)
        {
            var first = Reads++ == 0;
            var running = first ? Task.Run(meanwhile, ct) : Task.CompletedTask;
            var chunk = await inner.ReadChunkAsync(table, afterKey, chunkSize, lockTable, ct);
            await running;
            if (first) (FirstRows, FirstHadKey2) = (chunk.Rows.Count, chunk.Rows.Any(r => r.Values[0] is 2));
            return chunk;
        }
    }

    /// <summary>Until stopped: one transaction after another that inserts a row, moves it to the next key and deletes it, on keys of the writer's own.</summary>
    private static async Task WriteAsync(string db, int writer, int[] commits, CancellationToken stop)
    {
        var k = 10_000_000 * (writer + 1);
        await using var conn = new SqlConnection(TestServer.ConnectionString(db));
        await conn.OpenAsync(CancellationToken.None);
        while (!stop.IsCancellationRequested)
        {
            await using var cmd = new SqlCommand("""
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                INSERT dbo.h (id, v, pad) VALUES (@k, 1, N'passing');
                UPDATE dbo.h SET id = @k + 1 WHERE id = @k;
                DELETE dbo.h WHERE id = @k + 1;
                COMMIT;
                """, conn) { CommandTimeout = 60 };
            cmd.Parameters.AddWithValue("@k", k);
            k += 2;
            try { await cmd.ExecuteNonQueryAsync(CancellationToken.None); Interlocked.Increment(ref commits[writer]); }
            catch (SqlException ex) when (ex.Number is 1205 or 1222) { } // a deadlock victim, a lock timeout: the next one
        }
    }

    /// <summary>A consumer of the docs' copy of dbo.h: changes and a load's rows applied (first delivery of each message), and at the end of a load that
    /// arrived whole what it neither read nor saw changed deleted.</summary>
    private static SortedDictionary<int, int> Replica(IEnumerable<(string MessageId, ReadOnlyMemory<byte> Payload)> messages)
    {
        var replica = new SortedDictionary<int, int>();
        var seen = new HashSet<string>();
        var loads = new Dictionary<string, (HashSet<int> Mentioned, HashSet<int> Loaded)>();
        foreach (var (id, payload) in messages)
        {
            if (!seen.Add(id)) continue;
            using var doc = JsonDocument.Parse(payload);
            var root = doc.RootElement;
            var op = root.GetProperty("op").GetString();
            if (op == "h" || root.GetProperty("source").GetProperty("table").GetString() != "h") continue;
            var load = root.GetProperty("source").TryGetProperty("snapshot", out var x) ? x.GetString() : null;
            if (op == "l")
            {
                var marker = root.GetProperty("load");
                if (marker.GetProperty("phase").GetString() == "begin") { loads[load!] = ([], []); continue; }
                if (!loads.Remove(load!, out var whole) || marker.GetProperty("rows").GetInt64() > whole.Loaded.Count) continue;
                foreach (var key in replica.Keys.Where(k => !whole.Mentioned.Contains(k)).ToList()) replica.Remove(key);
                continue;
            }
            var image = root.GetProperty(op == "d" ? "before" : "after");
            var row = image.GetProperty("id").GetInt32();
            foreach (var (_, l) in loads) l.Mentioned.Add(row);
            if (op == "u" && root.GetProperty("before").GetProperty("id").GetInt32() is var from && from != row) { replica.Remove(from); foreach (var (_, l) in loads) l.Mentioned.Add(from); }
            if (op == "d") { replica.Remove(row); continue; }
            replica[row] = image.GetProperty("v").GetInt32();
            if (op == "r" && loads.TryGetValue(load!, out var its)) its.Loaded.Add(row);
        }
        return replica;
    }
}
