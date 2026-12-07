using System.Buffers;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using LogMiner.Events;
using LogMiner.Rows;
using LogMiner.Schema;

namespace LogMiner.Sinks;

public enum PartitionKeyMode
{
    /// <summary>Key = database: total commit order per database (default).</summary>
    Database,
    /// <summary>Key = database + table: order per table, more parallelism in partitioned sinks.</summary>
    Table,
    /// <summary>Key = database + table + primary key: order per row, maximum parallelism.</summary>
    RowKey,
}

public sealed class EncoderOptions
{
    /// <summary>Logical source name (appears in events and destinations). Defaults to the machine name.</summary>
    public string ServerName { get; init; } = Environment.MachineName;
    /// <summary>Destination template. Tokens: {server} {db} {schema} {table} {op}. Each token is sanitised to [A-Za-z0-9_-].</summary>
    public string DestinationTemplate { get; init; } = "cdc.{server}.{db}.{schema}.{table}";
    public PartitionKeyMode PartitionKey { get; init; } = PartitionKeyMode.Database;
    /// <summary>Destination of a database's heartbeats. Tokens: {server} {db}. Never one of <see cref="DestinationTemplate"/>
    /// (<see cref="EventEncoder.HeartbeatTemplateProblem"/>): a sink may keep only the newest message of it.</summary>
    public string HeartbeatDestinationTemplate { get; init; } = "cdc.{server}.{db}._heartbeat";
}

/// <summary>Turns change events into transport-neutral <see cref="SinkMessage"/>s (JSON envelope, routing, idempotency key).</summary>
public sealed class EventEncoder(EncoderOptions options)
{
    // by name, not by layout: every reload makes new layouts
    private readonly ConcurrentDictionary<(string Database, string Schema, string Table, ChangeOp Op), string> _destinations = new();

    public EncoderOptions Options { get; } = options;

    public SinkMessage Encode(ChangeEvent e)
    {
        var buffer = new ArrayBufferWriter<byte>(512);
        ChangeEventJson.Write(e, Options.ServerName, buffer);
        return new SinkMessage
        {
            Database = e.Table.Database,
            Stream = e.SnapshotId is null ? $"{e.Table.Database}#{e.Incarnation}" : null, // QueryOf asks for it
            Position = e.SnapshotId is null ? SqlServerPosition.Of(e.CommitLsn, e.Sequence) : null,
            Destination = _destinations.GetOrAdd((e.Table.Database, e.Table.Schema, e.Table.Table, e.Op), k => Render(k.Database, k.Schema, k.Table, k.Op)),
            Key = KeyFor(e),
            MessageId = e.MessageId(Options.ServerName),
            Payload = buffer.WrittenMemory,
            ContentType = "application/json",
            Headers = e.SnapshotId is null
                ? [new("lm-db", HeaderValue(e.Table.Database)), new("lm-table", HeaderValue($"{e.Table.Schema}.{e.Table.Table}")), new("lm-op", OpCode(e.Op)), new("lm-commit-lsn", e.CommitLsn.ToString())]
                : [new("lm-db", HeaderValue(e.Table.Database)), new("lm-table", HeaderValue($"{e.Table.Schema}.{e.Table.Table}")), new("lm-op", OpCode(e.Op))],
        };
    }

    public List<SinkMessage> Encode(IReadOnlyList<ChangeEvent> events, long maxPayload = long.MaxValue)
    {
        var list = new List<SinkMessage>(events.Count);
        foreach (var e in events) list.Add(Encode(e, maxPayload));
        return list;
    }

    /// <summary>An event that is too large for the destination would stop its database for good. Its largest values are marked as unavailable
    /// (as LOBs that are not in the log are), largest first, never those of the key.</summary>
    public SinkMessage Encode(ChangeEvent e, long maxPayload)
    {
        var message = Encode(e);
        if (message.Payload.Length <= maxPayload) return message;
        var (before, after) = (Copy(e.Before), Copy(e.After));
        var large = new[] { before, after }.Where(i => i is not null)
            .SelectMany(i => i!.Values.Select((v, n) => (Image: i, Index: n, Size: Size(v), Key: i.Layout.Visible[n].KeyOrdinal > 0)))
            .Where(x => x.Size > 256 && !x.Key).OrderByDescending(x => x.Size);
        foreach (var x in large)
        {
            x.Image.Values[x.Index] = Unavailable.Value;
            message = Encode(e.With(before, after));
            if (message.Payload.Length <= maxPayload) return message;
        }
        return message; // the destination will say no
    }

    /// <summary>
    /// A heartbeat of a database: its log was read through <paramref name="readThrough"/> by a read that began at <paramref name="readAt"/>, and every change
    /// committed at or before that which is published at all was acknowledged by the destination before this message (changes in a recorded gap are
    /// not published). Not a change: no position, no receipt. On a key of its own (<see cref="HeartbeatKey"/>), so that nothing that happens to it
    /// happens to the database's changes; it comes behind those it speaks of because it is made only once they are acknowledged.
    /// </summary>
    /// <param name="database">The database.</param>
    /// <param name="incarnation">Its incarnation.</param>
    /// <param name="readThrough">The last record the read returned.</param>
    /// <param name="readAt">When the read began.</param>
    /// <param name="lastCommit">The commit of the newest change at or before <paramref name="readThrough"/> that the destination acknowledged (zero: none).</param>
    /// <param name="interval">How often the database sends one.</param>
    /// <param name="sentAt">When it is sent, Unix milliseconds, different for every heartbeat of the database: its id and ts_ms.</param>
    public SinkMessage EncodeHeartbeat(string database, string incarnation, Lsn readThrough, DateTimeOffset readAt, Lsn lastCommit, TimeSpan interval, long sentAt)
    {
        var buffer = new ArrayBufferWriter<byte>(320);
        using (var w = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = false }))
        {
            w.WriteStartObject();
            w.WriteString("op"u8, "h");
            w.WriteNull("key"u8);
            w.WriteNull("before"u8);
            w.WriteNull("after"u8);
            w.WriteStartObject("source"u8);
            w.WriteString("server"u8, Options.ServerName);
            w.WriteString("db"u8, database);
            w.WriteString("incarnation"u8, ChangeEvent.IncarnationId(incarnation));
            w.WriteString("lsn"u8, readThrough.ToString());
            w.WriteEndObject();
            w.WriteStartObject("heartbeat"u8);
            w.WriteString("read_at"u8, readAt.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", System.Globalization.CultureInfo.InvariantCulture));
            if (lastCommit.IsZero) w.WriteNull("last_commit_lsn"u8); else w.WriteString("last_commit_lsn"u8, lastCommit.ToString());
            w.WriteNumber("interval_ms"u8, (long)interval.TotalMilliseconds);
            w.WriteEndObject();
            w.WriteNumber("ts_ms"u8, sentAt);
            w.WriteEndObject();
        }
        return new SinkMessage
        {
            Database = database,
            Kind = SinkMessageKind.Heartbeat,
            Destination = Options.HeartbeatDestinationTemplate.Replace("{server}", Token(Options.ServerName), StringComparison.Ordinal).Replace("{db}", Token(database), StringComparison.Ordinal),
            Key = HeartbeatKey(database),
            MessageId = string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{ChangeEvent.StreamIdPrefix(Options.ServerName, database, incarnation)}hb:{sentAt}"),
            Payload = buffer.WrittenMemory,
            ContentType = "application/json",
            Headers = [new("lm-db", HeaderValue(database)), new("lm-op", "h")],
        };
    }

    /// <summary>The ordering key of a database's heartbeats: never one of its changes' (those are the database, or database/schema.table with a dot
    /// after the slash), so a heartbeat that fails or goes unanswered fails no change.</summary>
    public static string HeartbeatKey(string database) => database + "/_heartbeat";

    private static RowImage? Copy(RowImage? image) => image is null ? null : new RowImage(image.Layout, [.. image.Values]);
    private static long Size(object? v) => v switch { string s => 6L * s.Length, byte[] b => b.Length * 4L / 3, RawText t => t.Bytes.Length * 4L / 3, _ => 0 };

    private string KeyFor(ChangeEvent e) => Options.PartitionKey switch
    {
        PartitionKeyMode.Table => $"{e.Table.Database}/{e.Table.Schema}.{e.Table.Table}",
        PartitionKeyMode.RowKey => $"{e.Table.Database}/{e.Table.Schema}.{e.Table.Table}/{RowKeyJson(e)}",
        _ => e.Table.Database,
    };

    private static string RowKeyJson(ChangeEvent e)
    {
        var image = e.After ?? e.Before;
        if (image is null || e.Table.Key.Count == 0) return "";
        var buffer = new ArrayBufferWriter<byte>(64);
        using (var w = new Utf8JsonWriter(buffer))
        {
            w.WriteStartArray();
            foreach (var k in e.Table.Key) ChangeEventJson.WriteValue(w, image.Values[e.Table.VisibleIndex[k.ColumnId]]);
            w.WriteEndArray();
        }
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>Header values cannot hold line breaks; those (and other control characters, and '%') are percent-encoded.</summary>
    public static string HeaderValue(string s)
    {
        if (!s.Any(c => c is < ' ' or '%' or '\x7f') && s.Trim(' ') == s) return s;
        var sb = new StringBuilder(s.Length + 8);
        for (var i = 0; i < s.Length; i++)
            if (s[i] is < ' ' or '%' or '\x7f' || (s[i] == ' ' && (i == 0 || i == s.Length - 1))) sb.Append('%').Append(((int)s[i]).ToString("X2", System.Globalization.CultureInfo.InvariantCulture));
            else sb.Append(s[i]);
        return sb.ToString();
    }

    private string Render(string database, string schema, string table, ChangeOp op) => Options.DestinationTemplate
        .Replace("{server}", Token(Options.ServerName), StringComparison.Ordinal)
        .Replace("{db}", Token(database), StringComparison.Ordinal)
        .Replace("{schema}", Token(schema), StringComparison.Ordinal)
        .Replace("{table}", Token(table), StringComparison.Ordinal)
        .Replace("{op}", OpCode(op), StringComparison.Ordinal);

    /// <summary>
    /// Where a database's changes go, as a pattern (<see cref="ISink.NewestChangesAsync"/>): the destination template with <c>{server}</c> and <c>{db}</c>
    /// rendered, and every part that holds another token as <c>*</c> (a NATS wildcard stands for a whole part). Its heartbeats never match it (they have
    /// another number of parts: <see cref="HeartbeatTemplateProblem"/>); rows of loads do, and the sink passes over them.
    /// </summary>
    public string DestinationsOf(string database) => string.Join('.', Options.DestinationTemplate.Split('.').Select(part =>
        part.Contains("{schema}", StringComparison.Ordinal) || part.Contains("{table}", StringComparison.Ordinal) || part.Contains("{op}", StringComparison.Ordinal) ? "*"
        : part.Replace("{server}", Token(Options.ServerName), StringComparison.Ordinal).Replace("{db}", Token(database), StringComparison.Ordinal)));

    /// <summary>What a destination is asked about a stream (<see cref="ISink.NewestChangesAsync"/>): where its changes go, what the ids of its identity begin
    /// with, and the receipt and the last acknowledged commit stored with its position (every change sent after the position was saved committed after it).</summary>
    public StreamQuery QueryOf(string database, string incarnation, string? receipt, Lsn lastCommit) =>
        new(DestinationsOf(database), $"{database}#{incarnation}", ChangeEvent.StreamIdPrefix(Options.ServerName, database, incarnation), receipt,
            lastCommit.IsZero ? null : SqlServerPosition.Of(lastCommit, int.MaxValue));

    /// <summary>The position of a change of the stream whose ids begin with <paramref name="idPrefix"/>, from its message id (<see cref="ChangeEvent.MessageId"/>:
    /// the commit LSN and the sequence follow the prefix), as <see cref="SinkMessage.Position"/> has it: for a destination that keeps the id and not the
    /// position. Null for any other id (a row or a marker of a load, another stream's).</summary>
    public static StreamPosition? PositionOf(string? messageId, string idPrefix)
    {
        ArgumentNullException.ThrowIfNull(idPrefix);
        if (messageId is null || !messageId.StartsWith(idPrefix, StringComparison.Ordinal)) return null;
        var rest = messageId.AsSpan(idPrefix.Length);
        var colon = rest.LastIndexOf(':');
        return colon > 0 && Lsn.TryParse(rest[..colon], out var commit) && !commit.IsZero
            && int.TryParse(rest[(colon + 1)..], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var sequence)
            ? SqlServerPosition.Of(commit, sequence) : null;
    }

    /// <summary>Several databases share the destinations of the template (no part of it renders the database's name without a table's or an operation's in
    /// it, <see cref="DestinationsOf"/>): a destination then finds a database's newest change among every database's, and cannot tell when it meets another's.</summary>
    public bool DestinationsShared => !Options.DestinationTemplate.Split('.').Any(part => part.Contains("{db}", StringComparison.Ordinal)
        && !part.Contains("{schema}", StringComparison.Ordinal) && !part.Contains("{table}", StringComparison.Ordinal) && !part.Contains("{op}", StringComparison.Ordinal));

    /// <summary>Why a destination template cannot work, or null.</summary>
    public static string? TemplateProblem(string template)
    {
        var rest = template;
        foreach (var token in new[] { "{server}", "{db}", "{schema}", "{table}", "{op}" }) rest = rest.Replace(token, "x", StringComparison.Ordinal);
        if (rest.Length == 0 || rest.Split('.').Any(part => part.Length == 0)) return $"the destination template '{template}' has an empty part";
        return rest.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-') ? null
            : $"the destination template '{template}' may only contain {{server}}, {{db}}, {{schema}}, {{table}}, {{op}}, letters, digits, '_', '-' and '.'";
    }

    /// <summary>
    /// Why a heartbeat destination template cannot work beside the routing template, or null. A sink may keep only the newest message of a heartbeat's
    /// destination (a JetStream roll-up purges the rest of its subject), so it must never be a table's: rendered, the two have a different number of
    /// parts (a token never holds a dot). Each database has its own (<c>{db}</c>), or one database's heartbeat would take another's place.
    /// </summary>
    public static string? HeartbeatTemplateProblem(string template, string routingTemplate)
    {
        var rest = template.Replace("{server}", "x", StringComparison.Ordinal).Replace("{db}", "x", StringComparison.Ordinal);
        if (rest.Length == 0 || rest.Split('.').Any(part => part.Length == 0)) return $"the heartbeat destination template '{template}' has an empty part";
        if (!rest.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-'))
            return $"the heartbeat destination template '{template}' may only contain {{server}}, {{db}}, letters, digits, '_', '-' and '.'";
        if (!template.Contains("{db}", StringComparison.Ordinal)) return $"the heartbeat destination template '{template}' has no {{db}}: every database needs a destination of its own";
        if (Parts(template) == Parts(routingTemplate))
            return $"the heartbeat destination template '{template}' has as many parts as the destination template '{routingTemplate}', so a table's subject could be a heartbeat's, and a roll-up of heartbeats would purge it; give it one part more or fewer";
        return null;
    }

    /// <summary>Parts of what a template renders to: tokens are sanitised, so the dots are the template's own.</summary>
    private static int Parts(string template) => template.Count(c => c == '.') + 1;

    public static string OpCode(ChangeOp op) => op switch { ChangeOp.Create => "c", ChangeOp.Update => "u", ChangeOp.Delete => "d", ChangeOp.LoadBegin or ChangeOp.LoadEnd => "l", _ => "r" };

    /// <summary>Keeps [A-Za-z0-9_-]; anything else (dots, spaces, wildcards, non-ASCII) becomes '_'. Safe for NATS subjects and Kafka topics.</summary>
    public static string Token(string s)
    {
        var sb = new StringBuilder(s.Length);
        foreach (var ch in s) sb.Append(ch is (>= 'A' and <= 'Z') or (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_' or '-' ? ch : '_');
        return sb.Length == 0 ? "_" : sb.ToString();
    }
}
