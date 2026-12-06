using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using LogMiner.Sinks;
using Npgsql;
using NpgsqlTypes;

namespace LogMiner.Postgres;

/// <summary>
/// An <see cref="ISink"/> that stores every message as a row of a Postgres table (docs/postgres.md).
/// <para><b>One transaction per call.</b> The call's rows are inserted in its order, so their identity (<c>seq</c>) follows it: Postgres numbers them as it
/// inserts them, and every call checks that it did (from what the insert returns). The acknowledgement completes when <c>COMMIT</c> has returned; a failure
/// of any kind (a lost connection, a statement that fails, a <c>COMMIT</c> whose outcome is unknown) faults it, and nothing of the call is visible unless
/// it was committed as a whole. Calls of different streams run in parallel on pooled connections; the calls of one stream run one at a time, whatever
/// their keys, so its rows commit in the order of their numbers (the receipts rely on it: the newest number acknowledged of a stream stands for all below).</para>
/// <para><b>Exact de-duplication.</b> <c>ON CONFLICT (message_id) DO NOTHING</c>: a message sent again is not stored again while its row is in the
/// table; a message the insert did not store is looked up, and the call faults unless it is there. The newest message acknowledged of each stream is kept
/// in <c>receipts</c>, written by every call of the stream after its inserts, in its transaction: a call whose messages were all there before (also those
/// of an earlier attempt whose COMMIT was still running: the insert waited for it) has the receipt as it is after them.</para>
/// <para><b>What it acknowledged may be gone.</b> A Postgres restored from an older backup, or a standby that took over without the newest commits,
/// loses rows and receipts together (they are committed together), while a consumer's retention deletes rows only. So the receipts say whether the
/// destination went back: every call checks, before it commits, that the receipts of its streams are not behind what was acknowledged, and so do the
/// audit and the verification of an earlier run's receipts. The identity is no witness: after a crash it comes back ahead of the last committed value
/// (by up to 32, measured: docs/postgres.md). When it went back, the sink fails for good (<see cref="SinkHealth.Failed"/>) and stores nothing more:
/// newer rows would come before the repetition of the lost ones. Whoever starts it again goes back first (<see cref="VerifyAsync"/>).</para>
/// <para><b>Durable acknowledgements.</b> With <c>synchronous_commit</c> or <c>fsync</c> off, or an unlogged table, Postgres acknowledges commits it may
/// lose in a crash: refused at the start and in every transaction (role and database defaults apply per session), unless allowed. <c>COMMIT</c> has no
/// timeout and is never cancelled: Postgres ends a cancelled wait for a synchronous standby by committing without it. A <c>COMMIT</c> that comes back with
/// a warning (that is how Postgres says it, when somebody else cancelled the wait) is not acknowledged. Every transaction writes (its streams' receipts,
/// or its heartbeats), so its <c>COMMIT</c> waits for a synchronous standby behind every earlier commit, also when its messages were all there before.</para>
/// <para><b>Heartbeats</b> are upserted in <c>heartbeats</c>, the newest per stream; they are never a receipt and never a row of <c>events</c>.</para>
/// <para><b>The newest change of each stream</b> (database and incarnation) is kept in <c>streams</c>, in the same transaction as its row, with its payload:
/// what the miner compares with its source at the start (<see cref="NewestChangesAsync"/>). A consumer's retention does not touch it; a restore takes it back
/// with the rows.</para>
/// <para><b>One miner per schema.</b> Receipts go by the name of a stream, which two miners may both have: the destination's row records the miner it
/// belongs to (<see cref="PostgresSinkOptions.Owner"/>), and another one is refused at the start.</para>
/// </summary>
public sealed partial class PostgresSink : ISink
{
    /// <summary>Rows and payload bytes of one statement: a call of any size is stored by several, in order, in its one transaction (a protocol message
    /// and an array have their limits).</summary>
    internal const int ChunkRows = 5000;
    internal const long ChunkBytes = 64L * 1024 * 1024;

    private readonly record struct Ack(long Seq, string Id);

    /// <summary>A call that is not acknowledged yet.</summary>
    private sealed class Pending(int messages, long bytes)
    {
        public readonly int Messages = messages;
        public readonly long Bytes = bytes;
        public readonly long Started = Stopwatch.GetTimestamp();
    }

    /// <summary>The rows of one insert statement, as arrays of columns.</summary>
    private sealed class Chunk(int capacity)
    {
        public readonly List<string> Ids = new(capacity), Destinations = new(capacity), Keys = new(capacity), Headers = new(capacity), Databases = new(capacity);
        public readonly List<string?> Streams = new(capacity), ContentTypes = new(capacity);
        public readonly List<byte[]?> Positions = new(capacity);
        public readonly List<byte[]> Payloads = new(capacity);
        public long Bytes;
    }

    /// <summary>A call's messages as the statements take them.</summary>
    private sealed class Batch
    {
        public readonly List<Chunk> Chunks = [];
        /// <summary>Streams the call has data of (names as stored).</summary>
        public string[] Databases = [];
        /// <summary>Streams the call has data or heartbeats of, in name order: the destination must not have gone back in any of them, and the call
        /// waits for its turn in each.</summary>
        public string[] Checked = [];
        /// <summary>Message id: place among the call's data, and stream.</summary>
        public readonly Dictionary<string, (int At, string Database)> Data = new(StringComparer.Ordinal);
        /// <summary>The last heartbeat of each stream.</summary>
        public readonly Dictionary<string, SinkMessage> Beats = new(StringComparer.Ordinal);
        public int Messages;
        public long Bytes;
    }

    private readonly PostgresSinkOptions _options;
    private readonly NpgsqlDataSource _source;
    private readonly SemaphoreSlim _slots;
    private readonly CancellationTokenSource _stop = new();
    private readonly Lock _gate = new();
    private readonly string _events, _receipts, _heartbeats, _destination, _streams;
    /// <summary>The newest message acknowledged of each stream by this sink: its receipts.</summary>
    private readonly ConcurrentDictionary<string, Ack> _acked = new(StringComparer.Ordinal);
    /// <summary>What the destination must still have of each stream: what this sink had acknowledged, and receipts of earlier runs it holds.</summary>
    private readonly ConcurrentDictionary<string, Ack> _expected = new(StringComparer.Ordinal);
    /// <summary>The turn of each stream: one of its transactions at a time.</summary>
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _turns = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<long, Pending> _pending = new();
    private long _floor; // the highest seq known to be acknowledged: every new one is above it
    private long _calls;
    private Guid? _id;
    private volatile string? _failed;
    private volatile bool _lastOk;
    private string? _lastError;
    private DateTimeOffset? _lastErrorAt;

    public PostgresSink(PostgresSinkOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _source = NpgsqlDataSource.Create(options.ConnectionString);
        _slots = new SemaphoreSlim(options.MaxConnections, options.MaxConnections);
        var s = Quote(options.Schema);
        (_events, _receipts, _heartbeats, _destination, _streams) = ($"{s}.events", $"{s}.receipts", $"{s}.heartbeats", $"{s}.destination", $"{s}.streams");
    }

    public string Name => $"postgres({_options.Schema})";
    public long MaxPayloadBytes => _options.MaxPayloadBytes;
    /// <summary>The destination's identity, a row of its own made once (null: not started).</summary>
    public Guid? DestinationId => _id;

    public SinkHealth Health
    {
        get
        {
            long messages = 0, bytes = 0, oldest = long.MaxValue;
            foreach (var p in _pending.Values) { messages += p.Messages; bytes += p.Bytes; oldest = Math.Min(oldest, p.Started); }
            return new SinkHealth(Name, _failed is null && _lastOk, messages, bytes, oldest == long.MaxValue ? null : Stopwatch.GetElapsedTime(oldest), _failed ?? _lastError, _lastErrorAt, _failed is not null);
        }
    }

    /// <summary>Checks that Postgres acknowledges durably, creates what is missing (<see cref="PostgresSinkOptions.ManageSchema"/>), refuses tables it cannot
    /// rely on, and reads the destination's identity and owner.</summary>
    public async Task StartAsync(CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
        using var both = CancellationTokenSource.CreateLinkedTokenSource(ct, _stop.Token);
        try
        {
            await using var conn = await _source.OpenConnectionAsync(both.Token);
            await using (var cmd = new NpgsqlCommand("SELECT current_setting('synchronous_commit'), current_setting('fsync')", conn))
            await using (var r = await cmd.ExecuteReaderAsync(both.Token))
            {
                await r.ReadAsync(both.Token);
                if (Undurable(r.GetString(0), r.GetString(1)) is { } why) throw new InvalidOperationException(why);
            }
            if (_options.ManageSchema) await CreateAsync(conn, both.Token);
            await CheckAsync(conn, both.Token);
            _id = await IdentifyAsync(conn, both.Token);
            _lastOk = true;
        }
        catch (Exception ex)
        {
            _lastOk = false;
            Note(ex.Message);
            throw;
        }
    }

    /// <summary>Null when the settings of the session acknowledge durably (or that is not asked for); otherwise why not.</summary>
    private string? Undurable(string synchronousCommit, string fsync) =>
        _options.AllowUndurableCommits || (synchronousCommit != "off" && fsync != "off") ? null
        : $"Postgres acknowledges commits it may lose in a crash (synchronous_commit = {synchronousCommit}, fsync = {fsync}): set synchronous_commit = on " +
          $"(the server's, or the database's or role's default) and fsync = on, or {PostgresSinkOptions.EnvironmentPrefix}AllowUndurableCommits=true to accept it";

    /// <summary>Null when a table (or the identity's sequence) is permanent (or that is not asked for); otherwise why it will not do.</summary>
    private string? Unlogged(string what, string persistence) =>
        _options.AllowUndurableCommits || persistence == "p" ? null
        : $"{what} is {(persistence == "u" ? "UNLOGGED" : "not permanent")}: Postgres empties it in a crash, after it acknowledged what is in it, while the receipts " +
          $"stay (ALTER TABLE ... SET LOGGED), or {PostgresSinkOptions.EnvironmentPrefix}AllowUndurableCommits=true to accept it";

    /// <summary>Creates what is missing, and nothing else: a start on a schema that has its tables takes no lock and needs no right to create. An index
    /// is made with its table (a table that exists is never changed).</summary>
    private async Task CreateAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        var (schema, tables) = await ExistingAsync(conn, null, ct);
        if (schema && tables.Count == 5) return;
        try
        {
            await using var tx = await conn.BeginTransactionAsync(ct);
            // one at a time (two instances starting together would race in CREATE ... IF NOT EXISTS), and not long behind a lock somebody holds
            await using (var cmd = new NpgsqlCommand("SET LOCAL lock_timeout = '10s'", conn, tx)) await cmd.ExecuteNonQueryAsync(ct);
            await using (var cmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('logminer schema ' || $1, 0))", conn, tx) { Parameters = { new() { Value = _options.Schema } } })
                await cmd.ExecuteNonQueryAsync(ct);
            (schema, tables) = await ExistingAsync(conn, tx, ct); // as another instance may have left it meanwhile
            var ddl = new List<string>();
            if (!schema) ddl.Add($"CREATE SCHEMA IF NOT EXISTS {Quote(_options.Schema)}");
            if (!tables.Contains("events"))
            {
                ddl.Add($"""
                    CREATE TABLE IF NOT EXISTS {_events} (
                        seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                        message_id text NOT NULL UNIQUE,
                        stream text,
                        database text,
                        position bytea,
                        destination text NOT NULL,
                        key text NOT NULL,
                        content_type text,
                        headers jsonb,
                        payload bytea NOT NULL,
                        stored_at timestamptz NOT NULL DEFAULT now())
                    """);
                // a consumer reads per key (seq order is call order only within a key: docs/postgres.md); by a hash of it, because a btree entry holds at
                // most 2704 bytes and a row's key (PartitionKey RowKey) can be longer
                ddl.Add($"CREATE INDEX IF NOT EXISTS events_key_seq ON {_events} (hashtextextended(key, 0), seq)");
            }
            if (!tables.Contains("destination"))
            {
                ddl.Add($"CREATE TABLE IF NOT EXISTS {_destination} (id uuid PRIMARY KEY, owner text NOT NULL, created timestamptz NOT NULL DEFAULT now())");
                ddl.Add($"CREATE UNIQUE INDEX IF NOT EXISTS destination_one_row ON {_destination} ((true))");
            }
            if (!tables.Contains("receipts"))
                ddl.Add($"CREATE TABLE IF NOT EXISTS {_receipts} (database text PRIMARY KEY, seq bigint NOT NULL, message_id text NOT NULL, stored_at timestamptz NOT NULL DEFAULT now())");
            if (!tables.Contains("heartbeats"))
                ddl.Add($"CREATE TABLE IF NOT EXISTS {_heartbeats} (database text PRIMARY KEY, message_id text NOT NULL, destination text NOT NULL, payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now())");
            if (!tables.Contains("streams"))
            {
                ddl.Add($"""
                    CREATE TABLE IF NOT EXISTS {_streams} (
                        stream text PRIMARY KEY, database text NOT NULL, seq bigint NOT NULL, message_id text NOT NULL, position bytea NOT NULL, headers jsonb, payload bytea NOT NULL,
                        stored_at timestamptz NOT NULL DEFAULT now())
                    """);
                // the newest stream of a database: another identity's change stored after this one's
                ddl.Add($"CREATE INDEX IF NOT EXISTS streams_database_seq ON {_streams} (database, seq)");
            }
            if (ddl.Count > 0)
            {
                await using var batch = new NpgsqlBatch(conn, tx);
                foreach (var statement in ddl) batch.BatchCommands.Add(new NpgsqlBatchCommand(statement));
                await batch.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
        }
        catch (PostgresException ex) when (ex.SqlState == "42501")
        {
            throw new InvalidOperationException($"the schema {_options.Schema} or a table of it is not there, and this role may not create it ({ex.MessageText}): create them " +
                $"(docs/postgres.md), or grant the role CREATE on the database (for the schema) or on the schema (for the tables)", ex);
        }
    }

    /// <summary>Whether the schema is there, and which of the sink's tables (by name, whatever they are).</summary>
    private async Task<(bool Schema, HashSet<string> Tables)> ExistingAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("""
            SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1),
                   ARRAY(SELECT c.relname::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = $1 AND c.relname IN ('events', 'destination', 'receipts', 'heartbeats', 'streams'))
            """, conn, tx) { Parameters = { new() { Value = _options.Schema } } };
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        return (r.GetBoolean(0), new HashSet<string>(r.GetFieldValue<string[]>(1), StringComparer.Ordinal));
    }

    /// <summary>What the sink relies on, in tables it may not have made: the columns, permanent tables, the unique keys of de-duplication and receipts,
    /// and an identity that numbers rows one by one and only forward. Nothing is changed.</summary>
    private async Task CheckAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        var wanted = new Dictionary<string, (string Column, string Type)[]>(StringComparer.Ordinal)
        {
            ["events"] = [("seq", "bigint"), ("message_id", "text"), ("stream", "text"), ("database", "text"), ("position", "bytea"), ("destination", "text"), ("key", "text"),
                          ("content_type", "text"), ("headers", "jsonb"), ("payload", "bytea"), ("stored_at", "timestamp with time zone")],
            ["destination"] = [("id", "uuid"), ("owner", "text"), ("created", "timestamp with time zone")],
            ["receipts"] = [("database", "text"), ("seq", "bigint"), ("message_id", "text"), ("stored_at", "timestamp with time zone")],
            ["heartbeats"] = [("database", "text"), ("message_id", "text"), ("destination", "text"), ("payload", "bytea"), ("stored_at", "timestamp with time zone")],
            ["streams"] = [("stream", "text"), ("database", "text"), ("seq", "bigint"), ("message_id", "text"), ("position", "bytea"), ("headers", "jsonb"), ("payload", "bytea"),
                           ("stored_at", "timestamp with time zone")],
        };
        var have = new HashSet<(string, string, string)>();
        var persistence = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var cmd = new NpgsqlCommand("""
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), c.relpersistence::text
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid
            WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
            """, conn) { Parameters = { new() { Value = _options.Schema } } })
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct))
            {
                have.Add((r.GetString(0), r.GetString(1), r.GetString(2)));
                persistence[r.GetString(0)] = r.GetString(3);
            }
        foreach (var (table, columns) in wanted)
        {
            var missing = columns.Where(c => !have.Contains((table, c.Column, c.Type))).Select(c => $"{c.Column} {c.Type}").ToList();
            if (missing.Count == columns.Length) throw new InvalidOperationException($"the table {Quote(_options.Schema)}.{table} is not there; create it (docs/postgres.md), or let the sink do it ({PostgresSinkOptions.EnvironmentPrefix}ManageSchema=true)");
            if (missing.Count > 0) throw new InvalidOperationException($"the table {Quote(_options.Schema)}.{table} has no column {string.Join(", ", missing)} (docs/postgres.md); a table that exists is never changed");
            if (Unlogged($"the table {Quote(_options.Schema)}.{table}", persistence[table]) is { } unlogged) throw new InvalidOperationException(unlogged);
        }
        var unique = new HashSet<(string, string)>();
        await using (var cmd = new NpgsqlCommand("""
            SELECT c.relname, string_agg(a.attname, ',' ORDER BY k.ord)
            FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
            CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
            WHERE n.nspname = $1 AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
            GROUP BY i.indexrelid, c.relname
            """, conn) { Parameters = { new() { Value = _options.Schema } } })
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct)) unique.Add((r.GetString(0), r.GetString(1)));
        foreach (var (table, column) in new[] { ("events", "message_id"), ("receipts", "database"), ("heartbeats", "database"), ("streams", "stream") })
            if (!unique.Contains((table, column)))
                throw new InvalidOperationException($"{Quote(_options.Schema)}.{table} has no unique index on ({column}) alone, which {(table == "events" ? "de-duplication" : "the upsert")} relies on (a partitioned events table cannot have one)");
        string sequence;
        long increment;
        await using (var cmd = new NpgsqlCommand("""
            SELECT pg_get_serial_sequence($1, 'seq'), q.seqincrement, q.seqcache, c.relpersistence::text
            FROM pg_sequence q JOIN pg_class c ON c.oid = q.seqrelid WHERE q.seqrelid = pg_get_serial_sequence($1, 'seq')::regclass
            """, conn) { Parameters = { new() { Value = _events } } })
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            if (!await r.ReadAsync(ct)) throw new InvalidOperationException($"{_events}.seq is not an identity column (GENERATED ... AS IDENTITY), which numbers the rows in their order");
            (sequence, increment) = (r.GetString(0), r.GetInt64(1));
            var cache = r.GetInt64(2);
            if (increment < 1 || cache != 1)
                throw new InvalidOperationException($"the identity of {_events}.seq counts by {increment} with a cache of {cache}: it must count up with a cache of 1 (with a cache, sessions hand out numbers out of order)");
            if (Unlogged($"the identity of {_events}.seq", r.GetString(3)) is { } unlogged) throw new InvalidOperationException(unlogged);
        }
        // the sequence's own row (pg_sequence_last_value is null after RESTART WITH n, whose next value is n)
        await using (var cmd = new NpgsqlCommand($"SELECT last_value, is_called, (SELECT max(seq) FROM {_events}), (SELECT max(seq) FROM {_receipts}) FROM {sequence}", conn))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            await r.ReadAsync(ct);
            var next = r.GetBoolean(1) ? r.GetInt64(0) + increment : r.GetInt64(0);
            var stored = Math.Max(r.IsDBNull(2) ? 0 : r.GetInt64(2), r.IsDBNull(3) ? 0 : r.GetInt64(3));
            if (next <= stored)
                throw new InvalidOperationException($"the identity of {_events}.seq would hand out {next}, but {stored} is stored or acknowledged already: it was reset, or restored without its rows. " +
                    $"Move it past them (SELECT setval(pg_get_serial_sequence('{_events}', 'seq'), {stored})) once nothing is lost, or start over in a new schema");
            RaiseFloor(stored);
        }
    }

    /// <summary>The destination's identity: a row of its own, made once, with the miner it belongs to. Its schema dropped and created again is another
    /// destination; a schema of another miner is refused.</summary>
    private async Task<Guid> IdentifyAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        await using var tx = await conn.BeginTransactionAsync(ct);
        // one at a time, also where the table was made without the index that keeps it to one row
        await using (var cmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('logminer schema ' || $1, 0))", conn, tx) { Parameters = { new() { Value = _options.Schema } } })
            await cmd.ExecuteNonQueryAsync(ct);
        await using (var cmd = new NpgsqlCommand($"INSERT INTO {_destination} (id, owner, created) SELECT $1, $2, now() WHERE NOT EXISTS (SELECT 1 FROM {_destination})", conn, tx)
                     { Parameters = { new() { Value = Guid.NewGuid() }, new() { Value = _options.Owner } } })
            await cmd.ExecuteNonQueryAsync(ct);
        var rows = new List<(Guid Id, string? Owner)>();
        await using (var cmd = new NpgsqlCommand($"SELECT id, owner FROM {_destination}", conn, tx))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct)) rows.Add((r.GetGuid(0), r.IsDBNull(1) ? null : r.GetString(1)));
        await tx.CommitAsync(ct);
        if (rows.Count != 1) throw new InvalidOperationException($"{_destination} has {rows.Count} rows; it must have exactly one, the destination's identity");
        if (rows[0].Owner != _options.Owner)
            throw new InvalidOperationException($"the schema {_options.Schema} belongs to the miner '{rows[0].Owner}' ({_destination}), not to '{_options.Owner}': receipts go by the " +
                $"names of the streams, which two miners may both have, so each miner needs a schema of its own ({PostgresSinkOptions.EnvironmentPrefix}Schema)");
        return rows[0].Id;
    }

    public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(messages);
        ObjectDisposedException.ThrowIf(_stop.IsCancellationRequested, this);
        if (_failed is { } why) throw new IOException(why);
        if (_id is null) throw new InvalidOperationException("sink not started");
        if (messages.Count == 0) return ValueTask.FromResult(Task.CompletedTask);
        return ValueTask.FromResult(RunAsync(Prepare(messages)));
    }

    private static Batch Prepare(IReadOnlyList<SinkMessage> messages)
    {
        var b = new Batch { Messages = messages.Count };
        var databases = new HashSet<string>(StringComparer.Ordinal);
        Chunk? chunk = null;
        foreach (var m in messages)
        {
            ArgumentNullException.ThrowIfNull(m);
            b.Bytes += m.Size;
            // a message id is an identity: changed, it could take another's place in the de-duplication
            if (Text(m.MessageId) != m.MessageId) throw new ArgumentException($"the message id '{Text(m.MessageId)}' holds a NUL or half of a surrogate pair, which a Postgres text cannot hold");
            // receipts, the audit and the turns go by the stream: without one, nothing would vouch for the message, and a call of such messages that were
            // all there before would write nothing (its COMMIT would not wait for a synchronous standby)
            var database = Text(m.Database) ?? throw new ArgumentException($"the {(m.Kind == SinkMessageKind.Heartbeat ? "heartbeat" : "message")} {m.MessageId} names no stream (Database)");
            if (m.Kind == SinkMessageKind.Heartbeat)
            {
                b.Beats[database] = m;
                continue;
            }
            if (chunk is null || chunk.Ids.Count >= ChunkRows || (chunk.Ids.Count > 0 && chunk.Bytes + m.Payload.Length > ChunkBytes)) b.Chunks.Add(chunk = new Chunk(Math.Min(messages.Count, ChunkRows)));
            chunk.Ids.Add(m.MessageId);
            chunk.Streams.Add(Text(m.Stream));
            chunk.Databases.Add(database);
            chunk.Positions.Add(m.Position is { } p ? p.ToArray() : null);
            chunk.Destinations.Add(Text(m.Destination)!);
            chunk.Keys.Add(Text(m.Key)!);
            chunk.ContentTypes.Add(Text(m.ContentType));
            chunk.Headers.Add(HeadersJson(m.Headers));
            chunk.Payloads.Add(m.Payload.ToArray());
            chunk.Bytes += m.Payload.Length;
            b.Data.TryAdd(m.MessageId, (b.Data.Count, database));
            databases.Add(database);
        }
        b.Databases = [.. databases];
        b.Checked = [.. databases.Union(b.Beats.Keys, StringComparer.Ordinal).Order(StringComparer.Ordinal)];
        return b;
    }

    private async Task RunAsync(Batch b)
    {
        var call = Interlocked.Increment(ref _calls);
        _pending[call] = new Pending(b.Messages, b.Bytes);
        var turns = new List<SemaphoreSlim>(b.Checked.Length);
        try
        {
            // a stream's transactions one at a time, so that they commit in the order of their numbers: a call of a stream that took higher numbers and
            // committed first would leave a moment in which its receipt stands for lower numbers that are not committed yet (a restore to that moment
            // would lose them unnoticed). Taken in name order, so that calls of several streams do not wait for each other in a circle.
            foreach (var stream in b.Checked)
            {
                var turn = _turns.GetOrAdd(stream, _ => new SemaphoreSlim(1, 1));
                await turn.WaitAsync(_stop.Token);
                turns.Add(turn);
            }
            await _slots.WaitAsync(_stop.Token);
            try { await StoreAsync(b, _stop.Token); }
            finally { _slots.Release(); }
            _lastOk = true;
        }
        catch (Exception ex)
        {
            _lastOk = false;
            if (ex is PostgresException { SqlState: "42P01" or "3F000" or "42703" } gone)
                Fail($"the tables in schema {_options.Schema} are not as they were: {gone.MessageText} (dropped, or changed); whoever starts the sink again creates them again, as another destination");
            else Note($"{ex.GetType().Name}: {ex.Message}");
            // the idle connections of the pool may be broken too (Npgsql drops those of a server that restarted by itself, measured; not those of a
            // network that went away): not one call to find each of them
            if (ex is NpgsqlException { IsTransient: true } or PostgresException { SqlState: "57P01" or "57P02" or "57P03" }) _source.Clear();
            if (ex is OperationCanceledException && _stop.IsCancellationRequested) throw new ObjectDisposedException($"{Name} was disposed before the call was acknowledged", ex);
            throw;
        }
        finally
        {
            foreach (var turn in turns) turn.Release();
            _pending.TryRemove(call, out _);
        }
    }

    private async Task StoreAsync(Batch b, CancellationToken ct)
    {
        // what was acknowledged before the call began: every seq it gets is above it, and the destination still has it
        var floor = Interlocked.Read(ref _floor);
        var expected = new Dictionary<string, Ack>(StringComparer.Ordinal);
        foreach (var db in b.Checked) if (_expected.TryGetValue(db, out var e)) expected[db] = e;

        await using var conn = await _source.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        var inserted = new List<(long Seq, string Id)>();
        // the receipts of the call's streams as its own statements left them (written after its inserts, and returned as they are then)
        var receipts = new Dictionary<string, Ack>(StringComparer.Ordinal);
        await using (var batch = new NpgsqlBatch(conn, tx))
        {
            batch.BatchCommands.Add(new NpgsqlBatchCommand($"SELECT current_setting('synchronous_commit'), current_setting('fsync'), (SELECT id FROM {_destination}), (SELECT relpersistence::text FROM pg_class WHERE oid = '{_events}'::regclass)"));
            if (b.Checked.Length > 0)
                batch.BatchCommands.Add(new NpgsqlBatchCommand($"SELECT database, seq, message_id FROM {_receipts} WHERE database = ANY($1)") { Parameters = { Array(b.Checked, NpgsqlDbType.Text) } });
            foreach (var chunk in b.Chunks) batch.BatchCommands.Add(Insert(chunk));
            if (b.Beats.Count > 0) batch.BatchCommands.Add(Beat(b.Beats.Values));

            await using var r = await batch.ExecuteReaderAsync(ct);
            await r.ReadAsync(ct);
            if (Undurable(r.GetString(0), r.GetString(1)) is { } undurable) throw Fail(undurable);
            Guid? id = r.IsDBNull(2) ? null : r.GetGuid(2);
            if (id != _id)
                throw Fail(id is null ? $"{_destination} lost its row, the destination's identity: what was published before is not there"
                    : $"{_destination} is another destination now ({id}, not {_id}): the schema was created again, and what was published before is not there");
            if (Unlogged($"the table {_events}", r.GetString(3)) is { } unlogged) throw Fail(unlogged);
            if (b.Checked.Length > 0)
            {
                // a heartbeat, too, is not acknowledged by a destination that went back: a position may move behind it
                var before = new Dictionary<string, Ack>(StringComparer.Ordinal);
                await r.NextResultAsync(ct);
                while (await r.ReadAsync(ct)) before[r.GetString(0)] = new Ack(r.GetInt64(1), r.GetString(2));
                foreach (var (db, e) in expected)
                    if (Behind(before.TryGetValue(db, out var got) ? got : null, e) is { } how) throw Fail(WentBack(db, how, e));
            }
            foreach (var _ in b.Chunks)
            {
                await r.NextResultAsync(ct);
                while (await r.ReadAsync(ct))
                    if (r.GetBoolean(0)) receipts[r.GetString(3)] = new Ack(r.GetInt64(1), r.GetString(2));
                    else inserted.Add((r.GetInt64(1), r.GetString(2)));
            }
        }
        inserted.Sort((x, y) => x.Seq.CompareTo(y.Seq));
        var last = -1;
        foreach (var (seq, id) in inserted)
        {
            if (seq <= floor)
                throw Fail($"the identity of {_events} went back: a new row got seq {seq}, but {floor} had been acknowledged (it was reset, or restored without its rows); newer rows would come before older ones");
            var at = b.Data[id].At;
            if (at <= last) throw Fail($"Postgres numbered the rows of a call out of their order (message {id}); the order of {_events} would not be the order of the calls");
            last = at;
        }
        var stored = inserted.Select(i => i.Id).ToHashSet(StringComparer.Ordinal);
        var missing = b.Data.Where(d => !stored.Contains(d.Key)).Select(d => (Id: d.Key, d.Value.Database)).ToList();
        if (missing.Count > 0) await ThereBeforeAsync(conn, tx, missing, receipts, ct);
        if (b.Databases.FirstOrDefault(db => !receipts.ContainsKey(db)) is { } without)
            throw new InvalidOperationException($"no receipt of {without} after the call's statements"); // each of its messages was stored or found, with its stream's receipt
        await CommitAsync(conn, tx);

        // acknowledged: the newest message of each stream as the destination has it after the call's inserts (also when they stored none of them)
        var top = floor;
        foreach (var (seq, _) in inserted) top = Math.Max(top, seq);
        foreach (var db in b.Databases)
        {
            var ack = receipts[db];
            _acked.AddOrUpdate(db, ack, (_, old) => ack.Seq >= old.Seq ? ack : old);
            _expected.AddOrUpdate(db, ack, (_, old) => ack.Seq >= old.Seq ? ack : old);
            top = Math.Max(top, ack.Seq);
        }
        RaiseFloor(top);
    }

    /// <summary>
    /// The call's messages the insert did not store: there before (sent again; or by an earlier attempt whose COMMIT was still running, which the insert
    /// waited for), or kept out by a trigger or a rule. Looked up in a statement of their own, which sees what committed while the insert waited; one
    /// that is not there faults the call. Their streams' receipts are written, also when they do not move, so that the transaction writes: its COMMIT
    /// then waits for a synchronous standby behind the commit that stored them.
    /// </summary>
    private async Task ThereBeforeAsync(NpgsqlConnection conn, NpgsqlTransaction tx, List<(string Id, string Database)> missing, Dictionary<string, Ack> receipts, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand($"""
            WITH m AS (SELECT * FROM unnest($1::text[], $2::text[]) AS m(message_id, database)),
            d AS (SELECT e.seq, m.message_id, m.database FROM m JOIN {_events} e ON e.message_id = m.message_id),
            up AS ({Upsert("d")})
            SELECT false, seq, message_id, database FROM d
            UNION ALL SELECT true, seq, message_id, database FROM up
            """, conn, tx)
        {
            Parameters = { Array(missing.Select(m => m.Id).ToList(), NpgsqlDbType.Text), Array(missing.Select(m => m.Database).ToList(), NpgsqlDbType.Text) },
        };
        var found = new HashSet<string>(StringComparer.Ordinal);
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct))
                if (r.GetBoolean(0)) receipts[r.GetString(3)] = new Ack(r.GetInt64(1), r.GetString(2));
                else found.Add(r.GetString(2));
        if (missing.FirstOrDefault(m => !found.Contains(m.Id)) is { Id: { } lost })
            throw new IOException($"message {lost} was not stored by the insert and is not in {_events}: a trigger or a rule there keeps rows out (or a consumer deleted it meanwhile); not acknowledged");
    }

    /// <summary>
    /// COMMIT, without a timeout and without a cancel. Postgres answers a cancel while it waits for a synchronous standby by committing without the standby,
    /// with a warning ("the transaction has already committed locally, but might not have been replicated"); a COMMIT that comes back with a warning (a
    /// cancel somebody else sent: pg_cancel_backend) is therefore not known to be durable: the call faults, is sent again, and that transaction waits for
    /// the standby. (A statement_timeout does not end that wait: Postgres turns it off before it commits, measured.) A network that goes away meanwhile is
    /// noticed by TCP keepalive (<see cref="PostgresSinkOptions"/>).
    /// </summary>
    private static async Task CommitAsync(NpgsqlConnection conn, NpgsqlTransaction tx)
    {
        string? warning = null;
        void Heard(object sender, NpgsqlNoticeEventArgs e)
        {
            if ((e.Notice.InvariantSeverity ?? e.Notice.Severity) == "WARNING") warning ??= e.Notice.MessageText;
        }
        conn.Notice += Heard;
        try
        {
            await using var commit = new NpgsqlCommand("COMMIT", conn, tx) { CommandTimeout = 0 };
            await commit.ExecuteNonQueryAsync(CancellationToken.None);
        }
        finally { conn.Notice -= Heard; }
        if (warning is not null)
            throw new IOException($"COMMIT came back with a warning ({warning}), so it is not known to be durable: a cancelled wait for a synchronous standby commits on the primary only; not acknowledged");
    }

    private NpgsqlBatchCommand Insert(Chunk c) => new($"""
        WITH m AS (
            SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::bytea[], $5::text[], $6::text[], $7::text[], $8::jsonb[], $9::bytea[]) WITH ORDINALITY
                AS m(message_id, stream, database, position, destination, key, content_type, headers, payload, ord)),
        ins AS (
            INSERT INTO {_events} (message_id, stream, database, position, destination, key, content_type, headers, payload)
            SELECT message_id, stream, database, position, destination, key, content_type, headers, payload FROM m ORDER BY ord
            ON CONFLICT (message_id) DO NOTHING
            RETURNING seq, message_id, database, stream, position, headers, payload),
        up AS ({Upsert("ins")}),
        -- the newest change of each stream, which only a higher position replaces (a change sent again after a consumer deleted its row is stored again
        -- with a new seq, and leaves it); in the order of the streams, as the receipts are written in the order of the databases
        st AS (
            INSERT INTO {_streams} AS t (stream, database, seq, message_id, position, headers, payload)
            SELECT DISTINCT ON (stream) stream, database, seq, message_id, position, headers, payload FROM ins
            WHERE stream IS NOT NULL AND database IS NOT NULL AND position IS NOT NULL ORDER BY stream, seq DESC
            ON CONFLICT (stream) DO UPDATE SET database = excluded.database, seq = excluded.seq, message_id = excluded.message_id, position = excluded.position,
                headers = excluded.headers, payload = excluded.payload, stored_at = now() WHERE t.seq < excluded.seq AND t.position < excluded.position)
        SELECT false, seq, message_id, database FROM ins
        UNION ALL SELECT true, seq, message_id, database FROM up
        """)
    {
        Parameters =
        {
            Array(c.Ids, NpgsqlDbType.Text), Array(c.Streams, NpgsqlDbType.Text), Array(c.Databases, NpgsqlDbType.Text), Array(c.Positions, NpgsqlDbType.Bytea),
            Array(c.Destinations, NpgsqlDbType.Text), Array(c.Keys, NpgsqlDbType.Text), Array(c.ContentTypes, NpgsqlDbType.Text), Array(c.Headers, NpgsqlDbType.Jsonb),
            Array(c.Payloads, NpgsqlDbType.Bytea),
        },
    };

    /// <summary>The receipts of the streams of <paramref name="rows"/> (seq, message_id, database): the newest message of each, written also when it does
    /// not move (a transaction that writes nothing does not wait for a synchronous standby), and returned as they are afterwards. In READ COMMITTED an
    /// upsert takes the row as the last commit left it, also one after the statement began.</summary>
    private string Upsert(string rows) => $"""
        INSERT INTO {_receipts} AS r (database, seq, message_id)
        SELECT DISTINCT ON (database) database, seq, message_id FROM {rows} ORDER BY database, seq DESC
        ON CONFLICT (database) DO UPDATE SET seq = GREATEST(r.seq, excluded.seq),
            message_id = CASE WHEN excluded.seq > r.seq THEN excluded.message_id ELSE r.message_id END, stored_at = now()
        RETURNING database, seq, message_id
        """;

    private NpgsqlBatchCommand Beat(IEnumerable<SinkMessage> beats)
    {
        var list = beats.ToList();
        return new NpgsqlBatchCommand($"""
            INSERT INTO {_heartbeats} AS h (database, message_id, destination, payload, stored_at)
            SELECT database, message_id, destination, payload, now() FROM unnest($1::text[], $2::text[], $3::text[], $4::bytea[]) AS u(database, message_id, destination, payload)
            ORDER BY database -- rows locked in one order: calls with heartbeats of several streams do not deadlock
            ON CONFLICT (database) DO UPDATE SET message_id = excluded.message_id, destination = excluded.destination, payload = excluded.payload, stored_at = excluded.stored_at
            """)
        {
            Parameters =
            {
                Array(list.Select(m => Text(m.Database)!).ToList(), NpgsqlDbType.Text), Array(list.Select(m => m.MessageId).ToList(), NpgsqlDbType.Text),
                Array(list.Select(m => Text(m.Destination)!).ToList(), NpgsqlDbType.Text), Array(list.Select(m => m.Payload.ToArray()).ToList(), NpgsqlDbType.Bytea),
            },
        };
    }

    private static NpgsqlParameter Array<T>(IReadOnlyCollection<T> values, NpgsqlDbType type) => new() { Value = values.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | type };

    /// <summary>How the destination's receipt of a stream (null: it has none) is behind what it acknowledged (null: it is not).</summary>
    private static string? Behind(Ack? receipt, Ack acknowledged) =>
        receipt is not { } r ? "it has no receipt of it any more"
        : r.Seq < acknowledged.Seq ? $"its newest message of it is {r.Seq} ({r.Id})"
        : r.Seq == acknowledged.Seq && r.Id != acknowledged.Id ? $"its message {r.Seq} is {r.Id}"
        : null;

    private string WentBack(string database, string how, Ack acknowledged) =>
        $"the destination went back ({_receipts}: {how} for {database}, which had acknowledged {acknowledged.Seq} ({acknowledged.Id})): " +
        "restored from an older backup, or a standby took over without the newest commits; it lost what it had acknowledged";

    /// <summary>Does the destination hold what it acknowledged of these streams? It went back, or is another destination: a problem (and the sink is
    /// done with, so that the next one goes back first). A row a consumer deleted is not missing: retention is the consumer's. It reads the primary
    /// (Target Session Attributes); what that vouches for with a standby: docs/postgres.md.</summary>
    public async ValueTask<IReadOnlyDictionary<string, string>> AuditAsync(IReadOnlyCollection<string> databases, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(databases);
        Dictionary<string, string> All(string problem) => databases.Distinct(StringComparer.Ordinal).ToDictionary(d => d, _ => problem, StringComparer.Ordinal);
        if (_failed is { } why) return All(why);
        if (_id is not { } current) return All("the sink is not started");
        // what it must hold, taken before the receipts are read: a call that commits meanwhile can only make them newer than this, never older
        var expected = new Dictionary<string, Ack>(StringComparer.Ordinal);
        foreach (var db in databases.Distinct(StringComparer.Ordinal))
            if (_expected.TryGetValue(Text(db)!, out var e)) expected[db] = e;
        if (expected.Count == 0) return new Dictionary<string, string>();
        Guid? id;
        Dictionary<string, Ack> receipts;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var conn = await _source.OpenConnectionAsync(ct);
                (id, receipts) = await ReadAsync(conn, expected.Keys.Select(d => Text(d)!).ToArray(), ct);
                break;
            }
            catch (PostgresException ex) when (ex.SqlState is "42P01" or "3F000" or "42703")
            {
                return All(Fail($"the tables in schema {_options.Schema} are not as they were: {ex.MessageText} (dropped, or changed); what was published before is not there").Message);
            }
            catch (Exception ex) when (attempt == 1 && Broken(ex) && !ct.IsCancellationRequested)
            {
                // a pooled connection that the server or the network closed while it was idle fails at its first use: that says nothing about the
                // destination, so once more, on a new connection
                Note($"{ex.GetType().Name}: {ex.Message}");
                _source.Clear();
            }
            catch (Exception ex) when (ex is NpgsqlException or IOException or TimeoutException or SocketException && !ct.IsCancellationRequested)
            {
                Note($"{ex.GetType().Name}: {ex.Message}");
                return All($"Postgres cannot be asked whether it holds what it acknowledged: {ex.Message}");
            }
        }
        if (id != current) return All(Fail($"{_destination} is not the destination that acknowledged ({id?.ToString() ?? "no row"}, not {current}): what was published before is not there").Message);
        var problems = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (db, e) in expected)
            if (Behind(receipts.TryGetValue(Text(db)!, out var got) ? got : null, e) is { } how) problems[db] = WentBack(db, how, e);
        if (problems.Count > 0) Fail(problems.First().Value);
        return problems;
    }

    /// <summary>A connection that broke or could not be made (not an answer of Postgres about the destination).</summary>
    private static bool Broken(Exception ex) =>
        ex is IOException or TimeoutException or SocketException or NpgsqlException { IsTransient: true } or PostgresException { SqlState: "57P01" or "57P02" or "57P03" }
        || (ex is NpgsqlException && ex is not PostgresException);

    /// <summary>The destination's identity, and its receipts of these streams.</summary>
    private async Task<(Guid? Id, Dictionary<string, Ack> Receipts)> ReadAsync(NpgsqlConnection conn, string[] databases, CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(conn)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand($"SELECT (SELECT id FROM {_destination})"),
                new NpgsqlBatchCommand($"SELECT database, seq, message_id FROM {_receipts} WHERE database = ANY($1)") { Parameters = { Array(databases, NpgsqlDbType.Text) } },
            },
        };
        await using var r = await batch.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        Guid? id = r.IsDBNull(0) ? null : r.GetGuid(0);
        await r.NextResultAsync(ct);
        var receipts = new Dictionary<string, Ack>(StringComparer.Ordinal);
        while (await r.ReadAsync(ct)) receipts[r.GetString(0)] = new Ack(r.GetInt64(1), r.GetString(2));
        return (id, receipts);
    }

    /// <summary>The destination, its sequence number and the message id of the newest message acknowledged of the stream.</summary>
    public string? ReceiptOf(string database) =>
        _id is { } id && _acked.TryGetValue(Text(database)!, out var ack)
            ? string.Join('|', "pg", id.ToString("D"), ack.Seq.ToString(CultureInfo.InvariantCulture), ack.Id) : null;

    /// <summary>The type of a receipt ("pg", "js", ...): the text before its first '|'.</summary>
    [GeneratedRegex("^[a-z][a-z0-9-]*$", RegexOptions.CultureInvariant)]
    private static partial Regex ReceiptType();

    /// <summary>Receipts of an earlier run, before anything is sent: another destination (also a receipt of another sink: what it published is not here);
    /// the same, but behind them (it went back: <c>Lost</c>); the row is there (<c>Present</c>); it is not, but the destination is not behind it (a
    /// consumer deleted it: <c>Unknown</c>). It reads the primary (Target Session Attributes).</summary>
    public async ValueTask<IReadOnlyDictionary<string, ReceiptState>> VerifyAsync(IReadOnlyDictionary<string, string> receipts, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(receipts);
        if (_id is not { } current) throw new InvalidOperationException("sink not started");
        var states = new Dictionary<string, ReceiptState>(StringComparer.Ordinal);
        var parsed = new Dictionary<string, (Guid Destination, Ack Ack)>(StringComparer.Ordinal);
        foreach (var (db, receipt) in receipts)
        {
            var p = receipt.Split('|', 4); // a message id may hold a '|'
            if (p.Length > 1 && p[0] != "pg" && ReceiptType().IsMatch(p[0]))
                states[db] = ReceiptState.OtherDestination; // a sink of another type (js|...) acknowledged it: switching to this one is a gap
            else if (p.Length != 4 || p[0] != "pg" || !Guid.TryParse(p[1], out var destination) || !long.TryParse(p[2], NumberStyles.None, CultureInfo.InvariantCulture, out var seq))
                states[db] = ReceiptState.Unknown;
            else parsed[db] = (destination, new Ack(seq, p[3]));
        }
        if (parsed.Count == 0) return states;
        await using var conn = await _source.OpenConnectionAsync(ct);
        var (id, held) = await ReadAsync(conn, parsed.Keys.Select(d => Text(d)!).Distinct(StringComparer.Ordinal).ToArray(), ct);
        if (id != current) throw Fail($"{_destination} is not the destination the sink started with ({id?.ToString() ?? "no row"}, not {current})");
        var rows = new Dictionary<long, string>();
        await using (var cmd = new NpgsqlCommand($"SELECT seq, message_id FROM {_events} WHERE seq = ANY($1)", conn) { Parameters = { Array(parsed.Values.Select(v => v.Ack.Seq).Distinct().ToList(), NpgsqlDbType.Bigint) } })
        await using (var r = await cmd.ExecuteReaderAsync(ct))
            while (await r.ReadAsync(ct)) rows[r.GetInt64(0)] = r.GetString(1);
        foreach (var (db, (destination, ack)) in parsed)
        {
            var receipt = held.TryGetValue(Text(db)!, out var h) ? h : (Ack?)null;
            var state = destination != current ? ReceiptState.OtherDestination
                : Behind(receipt, ack) is not null ? ReceiptState.Lost
                : rows.TryGetValue(ack.Seq, out var at) ? (at == ack.Id ? ReceiptState.Present : ReceiptState.Lost) // another message under its number: the identity went back
                : ReceiptState.Unknown;
            states[db] = state;
            if (state is ReceiptState.Present or ReceiptState.Unknown && receipt is { } newest)
            {
                // from now on every call and audit checks that the destination keeps it
                _expected.AddOrUpdate(Text(db)!, newest, (_, old) => newest.Seq >= old.Seq ? newest : old);
                RaiseFloor(newest.Seq);
            }
        }
        return states;
    }

    /// <summary>
    /// What the destination holds of each stream (<see cref="ISink.NewestChangesAsync"/>), from <c>streams</c>: its newest change (the row kept with its
    /// payload when it was stored; a consumer's retention does not touch it), and the newest change of another identity of the database stored after it (a
    /// later seq). No row of the stream: the destination holds nothing of it when it holds nothing of the database (no receipt); otherwise it cannot tell
    /// (the database's messages are rows of loads only, or were stored before there was <c>streams</c>). The destinations are not needed: rows say which
    /// database and stream they are of. Two primary key lookups per stream, in one batch for all.
    /// </summary>
    public async ValueTask<IReadOnlyDictionary<string, StreamHolding>> NewestChangesAsync(IReadOnlyDictionary<string, StreamQuery> streams, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(streams);
        if (_id is not { } current) throw new InvalidOperationException("sink not started");
        var answers = new Dictionary<string, StreamHolding>(StringComparer.Ordinal);
        if (streams.Count == 0) return answers;
        var asked = streams.Select(s => (Database: s.Key, Text: Text(s.Key)!, Stream: Text(s.Value.Stream)!)).ToList();
        await using var conn = await _source.OpenConnectionAsync(ct);
        await using var batch = new NpgsqlBatch(conn)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand($"SELECT (SELECT id FROM {_destination})"),
                new NpgsqlBatchCommand($"""
                    SELECT a.ord, r.seq IS NOT NULL, s.message_id, s.position, s.headers::text, s.payload, s.seq, o.message_id, o.position, o.headers::text, o.payload, o.seq
                    FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS a(database, stream, ord)
                    LEFT JOIN {_receipts} r ON r.database = a.database
                    LEFT JOIN {_streams} s ON s.stream = a.stream
                    LEFT JOIN LATERAL (SELECT message_id, position, headers, payload, seq FROM {_streams} x
                                       WHERE x.database = a.database AND x.stream <> a.stream ORDER BY x.seq DESC LIMIT 1) o ON true
                    """) { Parameters = { Array(asked.Select(a => a.Text).ToList(), NpgsqlDbType.Text), Array(asked.Select(a => a.Stream).ToList(), NpgsqlDbType.Text) } },
            },
        };
        await using var r = await batch.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        Guid? id = r.IsDBNull(0) ? null : r.GetGuid(0);
        if (id != current) throw Fail($"{_destination} is not the destination the sink started with ({id?.ToString() ?? "no row"}, not {current})");
        await r.NextResultAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var database = asked[(int)r.GetInt64(0) - 1].Database;
            if (r.IsDBNull(2))
            {
                if (!r.GetBoolean(1)) answers[database] = new StreamHolding(null); // nothing of the database at all
                continue; // rows of loads only, or from before there was a table of streams: it cannot tell
            }
            var newest = Change(r, 2, current);
            // of another identity, stored after this one's newest change: the stream's position is older than what the destination got
            answers[database] = new StreamHolding(newest, !r.IsDBNull(7) && r.GetInt64(11) > r.GetInt64(6) ? Change(r, 7, current) : null);
        }
        return answers;
    }

    /// <summary>A row of <c>streams</c> from column <paramref name="at"/> on (message id, position, headers, payload, seq), with the receipt <see cref="ReceiptOf"/>
    /// would give for it.</summary>
    private static HeldChange Change(NpgsqlDataReader r, int at, Guid destination)
    {
        var headers = new List<KeyValuePair<string, string>>();
        if (!r.IsDBNull(at + 2))
            using (var doc = JsonDocument.Parse(r.GetString(at + 2)))
                foreach (var p in doc.RootElement.EnumerateObject()) headers.Add(new(p.Name, p.Value.ValueKind == JsonValueKind.String ? p.Value.GetString()! : p.Value.GetRawText()));
        var messageId = r.GetString(at);
        return new HeldChange(messageId, headers, r.GetFieldValue<byte[]>(at + 3), StreamPosition.FromBytes(r.GetFieldValue<byte[]>(at + 1)),
            string.Join('|', "pg", destination.ToString("D"), r.GetInt64(at + 4).ToString(CultureInfo.InvariantCulture), messageId));
    }

    private void RaiseFloor(long seq)
    {
        for (var now = Interlocked.Read(ref _floor); seq > now; now = Interlocked.Read(ref _floor))
            if (Interlocked.CompareExchange(ref _floor, seq, now) == now) return;
    }

    /// <summary>It will not recover by itself: nothing more is stored, and the host starts over (whoever starts it again goes back first).</summary>
    private IOException Fail(string why)
    {
        lock (_gate) _failed ??= why;
        Note(why);
        return new IOException(why);
    }

    private void Note(string error)
    {
        _lastError = error;
        _lastErrorAt = DateTimeOffset.UtcNow;
    }

    /// <summary>Ends in bounded time: calls in flight are cancelled (their transactions roll back), except one in its COMMIT, which is never cancelled
    /// (its outcome would be unknown, and a cancelled wait for a synchronous standby commits without it): whatever has not ended after 5 s is left to end
    /// by itself, unacknowledged until its COMMIT returns. A transaction that commits late is harmless: what is sent again has the same ids.</summary>
    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_stop.IsCancellationRequested) return;
            _stop.Cancel();
        }
        for (var i = 0; i < 100 && !_pending.IsEmpty; i++) await Task.Delay(50);
        try { await _source.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(3)); }
        catch (TimeoutException) { /* it is given up either way */ }
    }

    /// <summary>A Postgres text holds neither a NUL nor half of a surrogate pair: in names, keys and headers they become U+FFFD (the payload keeps them).</summary>
    internal static string? Text(string? s)
    {
        if (s is null) return null;
        var i = 0;
        for (; i < s.Length; i++)
        {
            var c = s[i];
            if (c == '\0' || char.IsLowSurrogate(c)) break;
            if (char.IsHighSurrogate(c)) { if (i + 1 < s.Length && char.IsLowSurrogate(s[i + 1])) i++; else break; }
        }
        if (i == s.Length) return s;
        var sb = new StringBuilder(s.Length).Append(s, 0, i);
        for (; i < s.Length; i++)
        {
            var c = s[i];
            if (char.IsHighSurrogate(c) && i + 1 < s.Length && char.IsLowSurrogate(s[i + 1])) { sb.Append(c).Append(s[++i]); continue; }
            sb.Append(c == '\0' || char.IsSurrogate(c) ? '�' : c);
        }
        return sb.ToString();
    }

    private static string HeadersJson(IReadOnlyList<KeyValuePair<string, string>> headers)
    {
        if (headers.Count == 0) return "{}";
        var buffer = new ArrayBufferWriter<byte>(64 * headers.Count);
        using (var w = new Utf8JsonWriter(buffer))
        {
            w.WriteStartObject();
            foreach (var (k, v) in headers) w.WriteString(Text(k) ?? "", Text(v));
            w.WriteEndObject();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static string Quote(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
