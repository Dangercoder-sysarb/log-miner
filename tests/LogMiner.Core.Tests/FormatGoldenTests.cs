using System.Buffers;
using System.Text;
using System.Text.RegularExpressions;
using LogMiner.Events;
using LogMiner.Pipeline;
using LogMiner.Rows;
using LogMiner.Schema;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// Wire and storage formats as literal bytes and strings: message ids, headers, the JSON envelope, spool records and checkpoints. Consumers,
/// destinations' de-duplication and the next version read what this version wrote, so none of it may change as a side effect. The literals were
/// taken from the code before the sink and source seams were cut, and the test is meant to stay as it is: a failure here is a change of format.
/// </summary>
public class FormatGoldenTests
{
    internal const string Server = "sql01";
    internal const string Incarnation = "4F0B6C2D9E8A4B1C8D7E6F5A4B3C2D1E-2026-11-2419:55:13.750";
    private static readonly Guid Ref = Guid.Parse("c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11");
    private static readonly DateTime Placed = new(2026, 11, 26, 10, 15, 0, 250);

    internal static TableLayout Orders(string database = "tenant_0042") => new(5, database, 1, "dbo", "orders", 1, DataCompression.None,
    [
        new ColumnLayout { ColumnId = 1, PartitionColumnId = 1, Name = "id", Type = SqlType.Int, MaxLength = 4, MaxInRowLength = 4, LeafOffset = 4, LeafNullBit = 1, KeyOrdinal = 1 },
        new ColumnLayout { ColumnId = 2, PartitionColumnId = 2, Name = "customer", Type = SqlType.NVarChar, MaxLength = 200, MaxInRowLength = 200, LeafOffset = -1, LeafNullBit = 2, IsNullable = true },
        new ColumnLayout { ColumnId = 3, PartitionColumnId = 3, Name = "amount", Type = SqlType.Decimal, MaxLength = 9, MaxInRowLength = 9, Precision = 10, Scale = 2, LeafOffset = 8, LeafNullBit = 3, IsNullable = true },
        new ColumnLayout { ColumnId = 4, PartitionColumnId = 4, Name = "placed", Type = SqlType.DateTime2, MaxLength = 8, MaxInRowLength = 8, Scale = 7, LeafOffset = 17, LeafNullBit = 4, IsNullable = true },
        new ColumnLayout { ColumnId = 5, PartitionColumnId = 5, Name = "paid", Type = SqlType.Bit, MaxLength = 1, MaxInRowLength = 1, LeafOffset = 25, LeafNullBit = 5 },
        new ColumnLayout { ColumnId = 6, PartitionColumnId = 6, Name = "ref", Type = SqlType.UniqueIdentifier, MaxLength = 16, MaxInRowLength = 16, LeafOffset = 26, LeafNullBit = 6, IsNullable = true },
        new ColumnLayout { ColumnId = 7, PartitionColumnId = 7, Name = "doc", Type = SqlType.VarBinary, MaxLength = -1, MaxInRowLength = 8000, LeafOffset = -2, LeafNullBit = 7, IsNullable = true },
    ]);

    /// <summary>An update with everything the envelope can say about a change.</summary>
    internal static ChangeEvent Update(string database = "tenant_0042") => new()
    {
        Table = Orders(database), Op = ChangeOp.Update,
        Before = new RowImage(Orders(database), [1, "Ada", 120.50m, Placed, false, Ref, new byte[] { 1, 2, 3 }]),
        After = new RowImage(Orders(database), [1, "Ada Lovelace", 118.00m, Placed, true, Ref, Unavailable.Value]),
        Lsn = new Lsn(0x3D, 0x558, 0x44), CommitLsn = new Lsn(0x3D, 0x558, 0x46), BeginLsn = new Lsn(0x3D, 0x558, 0x29),
        CommitTime = new DateTime(2026, 11, 26, 9, 38, 23, 487, DateTimeKind.Utc), TransactionId = 0x457, Sequence = 1, TransactionSize = 2,
        LookedUp = ["customer"], Incarnation = Incarnation,
    };

    /// <summary>A commit LSN and a sequence whose bytes all differ: byte order shows.</summary>
    internal static ChangeEvent Positioned() => new()
    {
        Table = Orders(), Op = ChangeOp.Create, After = new RowImage(Orders(), [2, "Grace", null, null, false, null, null]),
        Lsn = new Lsn(0x0A0B0C0D, 0x11121314, 0x2120), CommitLsn = new Lsn(0x0A0B0C0D, 0x11121314, 0x2122), Sequence = 0x01020304, Incarnation = Incarnation,
    };

    internal static ChangeEvent LoadRow() => new()
    {
        Table = Orders(), Op = ChangeOp.Read, After = new RowImage(Orders(), [3, "Hedy", 7.25m, Placed, true, Ref, new byte[] { 0xFF }]),
        Lsn = new Lsn(0x3D, 0x600, 0x1), CommitLsn = new Lsn(0x3D, 0x600, 0x1), Sequence = 3, TransactionSize = 5,
        SnapshotId = "req7.dbo.orders", SnapshotRead = "req7.dbo.orders.r1", Incarnation = Incarnation,
    };

    internal static ChangeEvent Marker(ChangeOp op) => new()
    {
        Table = Orders(), Op = op, Lsn = new Lsn(0x3D, 0x5F0, 0x2), CommitLsn = new Lsn(0x3D, 0x5F0, 0x2), Sequence = 0,
        SnapshotId = "req7.dbo.orders", SnapshotRead = "req7.dbo.orders.r1", Incarnation = Incarnation, LoadRows = op == ChangeOp.LoadEnd ? 42 : 0,
    };

    internal static SinkMessage Encode(ChangeEvent e, string server = Server) => new EventEncoder(new EncoderOptions { ServerName = server }).Encode(e);

    /// <summary>The message as the encoder made it, with a payload that does not hold the clock (the envelope's ts_ms).</summary>
    internal static SinkMessage WithPayload(SinkMessage m, byte[] payload) => new()
    {
        Database = m.Database, Stream = m.Stream, Position = m.Position, Destination = m.Destination, Key = m.Key, MessageId = m.MessageId,
        Payload = payload, Headers = m.Headers, ContentType = m.ContentType,
    };

    internal static readonly byte[] Payload = Encoding.UTF8.GetBytes("{\"op\":\"c\"}");

    internal static byte[] Spooled(SpoolRecord r)
    {
        var buffer = new ArrayBufferWriter<byte>();
        SpoolCodec.Write(r, buffer);
        return buffer.WrittenSpan.ToArray();
    }

    private static string Hex(IEnumerable<string> fields) => string.Concat(fields);

    // ---------------------------------------------------------------- message ids

    [Fact]
    public void Message_ids_are_as_before()
    {
        Assert.Equal("sql01:tenant_0042:942A93C48466:0000003D:00000558:0046:1", Update().MessageId(Server));
        Assert.Equal("sql01:tenant_0042:942A93C48466:0A0B0C0D:11121314:2122:16909060", Positioned().MessageId(Server));
        Assert.Equal("sql01:tenant_0042:942A93C48466:snap:req7.dbo.orders.r1:3", LoadRow().MessageId(Server));
        Assert.Equal("sql01:tenant_0042:942A93C48466:snap:req7.dbo.orders.r1:begin", Marker(ChangeOp.LoadBegin).MessageId(Server));
        Assert.Equal("sql01:tenant_0042:942A93C48466:snap:req7.dbo.orders.r1:end", Marker(ChangeOp.LoadEnd).MessageId(Server));
        // names are escaped, ASCII; an incarnation is its hash
        Assert.Equal("sql%2001%3Aa%2Fb:tenant%3A%C3%A4%20%25%0A:942A93C48466:0000003D:00000558:0046:1", Update("tenant:ä %\n").MessageId("sql 01:a/b"));
        var unknown = Update();
        Assert.Equal("sql01:tenant_0042:E3B0C44298FC:0000003D:00000558:0046:0",
            new ChangeEvent { Table = unknown.Table, Op = unknown.Op, After = unknown.After, Lsn = unknown.Lsn, CommitLsn = unknown.CommitLsn, Sequence = 0 }.MessageId(Server));
        // the message carries the event's id
        foreach (var e in new[] { Update(), Positioned(), LoadRow(), Marker(ChangeOp.LoadBegin), Marker(ChangeOp.LoadEnd) }) Assert.Equal(e.MessageId(Server), Encode(e).MessageId);
    }

    // ---------------------------------------------------------------- headers and routing

    [Fact]
    public void Headers_and_routing_are_as_before()
    {
        var change = Encode(Update());
        Assert.Equal(
        [
            new("lm-db", "tenant_0042"), new("lm-table", "dbo.orders"), new("lm-op", "u"), new KeyValuePair<string, string>("lm-commit-lsn", "0000003D:00000558:0046"),
        ], change.Headers);
        Assert.Equal(("tenant_0042", "tenant_0042#" + Incarnation, "cdc.sql01.tenant_0042.dbo.orders", "tenant_0042", "application/json"),
            (change.Database, change.Stream, change.Destination, change.Key, change.ContentType));
        Assert.Equal([new("lm-db", "tenant_0042"), new("lm-table", "dbo.orders"), new("lm-op", "c"), new KeyValuePair<string, string>("lm-commit-lsn", "0A0B0C0D:11121314:2122")], Encode(Positioned()).Headers);
        // rows and markers of a load: no place in the commit order
        var row = Encode(LoadRow());
        Assert.Equal([new("lm-db", "tenant_0042"), new("lm-table", "dbo.orders"), new KeyValuePair<string, string>("lm-op", "r")], row.Headers);
        Assert.Equal(("tenant_0042", null, "cdc.sql01.tenant_0042.dbo.orders", "tenant_0042"), (row.Database, row.Stream, row.Destination, row.Key));
        Assert.Null(row.Position);
        Assert.Equal([new("lm-db", "tenant_0042"), new("lm-table", "dbo.orders"), new KeyValuePair<string, string>("lm-op", "l")], Encode(Marker(ChangeOp.LoadEnd)).Headers);
        // header values without line breaks, subjects with tokens only
        var escaped = Encode(Update("tenant:ä %\n"), "sql 01:a/b");
        Assert.Equal("tenant:ä %25%0A", escaped.Headers[0].Value);
        Assert.Equal("cdc.sql_01_a_b.tenant_____.dbo.orders", escaped.Destination);
    }

    // ---------------------------------------------------------------- the JSON envelope

    /// <summary>Everything up to ts_ms, which is the clock of the encoding (Unix milliseconds).</summary>
    private static void Envelope(string expectedUpToTs, ChangeEvent e)
    {
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var json = Encoding.UTF8.GetString(Encode(e).Payload.Span);
        var after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        Assert.StartsWith(expectedUpToTs + ",\"ts_ms\":", json, StringComparison.Ordinal);
        var ts = Regex.Match(json[(expectedUpToTs.Length + 9)..], @"^(\d+)\}$");
        Assert.True(ts.Success, json);
        Assert.InRange(long.Parse(ts.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture), before, after);
        Assert.StartsWith(expectedUpToTs + ",\"ts_ms\":", Encoding.UTF8.GetString(ChangeEventJson.ToUtf8(e, Server)), StringComparison.Ordinal);
    }

    [Fact]
    public void The_envelope_is_as_before()
    {
        Envelope("""
            {"op":"u","key":{"id":1},"before":{"id":1,"customer":"Ada","amount":"120.50","placed":"2026-11-26T10:15:00.2500000","paid":false,"ref":"c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11","doc":"AQID"},"after":{"id":1,"customer":"Ada Lovelace","amount":"118.00","placed":"2026-11-26T10:15:00.2500000","paid":true,"ref":"c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11","doc":{"unavailable":true}},"source":{"server":"sql01","db":"tenant_0042","incarnation":"942A93C48466","schema":"dbo","table":"orders","lsn":"0000003D:00000558:0044","commit_lsn":"0000003D:00000558:0046","begin_lsn":"0000003D:00000558:0029","xid":"0000:00000457","seq":1,"txn_size":2,"commit_time":"2026-11-26T09:38:23.487Z","looked_up":["customer"]}
            """, Update());
        Envelope("""
            {"op":"r","key":{"id":3},"before":null,"after":{"id":3,"customer":"Hedy","amount":"7.25","placed":"2026-11-26T10:15:00.2500000","paid":true,"ref":"c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11","doc":"/w=="},"source":{"server":"sql01","db":"tenant_0042","incarnation":"942A93C48466","schema":"dbo","table":"orders","lsn":"0000003D:00000600:0001","txn_size":5,"snapshot":"req7.dbo.orders"}
            """, LoadRow());
        Envelope("""
            {"op":"l","key":null,"before":null,"after":null,"load":{"id":"req7.dbo.orders","phase":"begin"},"source":{"server":"sql01","db":"tenant_0042","incarnation":"942A93C48466","schema":"dbo","table":"orders","lsn":"0000003D:000005F0:0002","snapshot":"req7.dbo.orders"}
            """, Marker(ChangeOp.LoadBegin));
        Envelope("""
            {"op":"l","key":null,"before":null,"after":null,"load":{"id":"req7.dbo.orders","phase":"end","rows":42},"source":{"server":"sql01","db":"tenant_0042","incarnation":"942A93C48466","schema":"dbo","table":"orders","lsn":"0000003D:000005F0:0002","snapshot":"req7.dbo.orders"}
            """, Marker(ChangeOp.LoadEnd));
    }

    // ---------------------------------------------------------------- spool records

    /// <summary>A change: seq 7, appended at 1795685903506, group commit 5.</summary>
    private static readonly string[] ChangeRecord =
    [
        "4C4D5332", // magic "LMS2"
        "81010000", // body length 385
        "B9F7ACDD", // CRC-32C of the body
        "0700000000000000", // seq 7
        "926C3817A2010000", // appended (Unix ms) 1795685903506
        "0500000000000000", // batch 5
        "01", // flags: a stream and a position follow
        "0B00000074656E616E745F30303432", // database: 11 bytes, "tenant_0042"
        "4300000074656E616E745F303034322334463042364332443945384134423143384437453646354134423343324431452D323032362D31312D323431393A35353A31332E373530", // stream: 67 bytes, "tenant_0042#4F0B6C2D9E8A4B1C8D7E6F5A4B3C2D1E-2026-11-2419:55:13.750"
        "0A0B0C0D111213142122", // commit LSN, 10 bytes big endian
        "04030201", // sequence, int32 little endian (16909060)
        "200000006364632E73716C30312E74656E616E745F303034322E64626F2E6F7264657273", // destination: 32 bytes, "cdc.sql01.tenant_0042.dbo.orders"
        "0B00000074656E616E745F30303432", // key: 11 bytes, "tenant_0042"
        "3E00000073716C30313A74656E616E745F303034323A3934324139334334383436363A30413042304330443A31313132313331343A323132323A3136393039303630", // message id: 62 bytes, "sql01:tenant_0042:942A93C48466:0A0B0C0D:11121314:2122:16909060"
        "100000006170706C69636174696F6E2F6A736F6E", // content type: 16 bytes, "application/json"
        "0400", // headers: 4
        "050000006C6D2D6462", // name: 5 bytes, "lm-db"
        "0B00000074656E616E745F30303432", // value: 11 bytes, "tenant_0042"
        "080000006C6D2D7461626C65", // name: 8 bytes, "lm-table"
        "0A00000064626F2E6F7264657273", // value: 10 bytes, "dbo.orders"
        "050000006C6D2D6F70", // name: 5 bytes, "lm-op"
        "0100000063", // value: 1 byte, "c"
        "0D0000006C6D2D636F6D6D69742D6C736E", // name: 13 bytes, "lm-commit-lsn"
        "1600000030413042304330443A31313132313331343A32313232", // value: 22 bytes, "0A0B0C0D:11121314:2122"
        "0A000000", // payload length 10
        "7B226F70223A2263227D", // payload
    ];

    /// <summary>A row of a load: no stream, no position.</summary>
    private static readonly string[] LoadRowRecord =
    [
        "4C4D5332", // magic "LMS2"
        "FB000000", // body length 251
        "23665D92", // CRC-32C of the body
        "0800000000000000", // seq 8
        "936C3817A2010000", // appended (Unix ms) 1795685903507
        "0500000000000000", // batch 5
        "00", // flags: nothing follows
        "0B00000074656E616E745F30303432", // database: 11 bytes, "tenant_0042"
        "200000006364632E73716C30312E74656E616E745F303034322E64626F2E6F7264657273", // destination: 32 bytes, "cdc.sql01.tenant_0042.dbo.orders"
        "0B00000074656E616E745F30303432", // key: 11 bytes, "tenant_0042"
        "3800000073716C30313A74656E616E745F303034323A3934324139334334383436363A736E61703A726571372E64626F2E6F72646572732E72313A33", // message id: 56 bytes, "sql01:tenant_0042:942A93C48466:snap:req7.dbo.orders.r1:3"
        "100000006170706C69636174696F6E2F6A736F6E", // content type: 16 bytes, "application/json"
        "0300", // headers: 3
        "050000006C6D2D6462", // name: 5 bytes, "lm-db"
        "0B00000074656E616E745F30303432", // value: 11 bytes, "tenant_0042"
        "080000006C6D2D7461626C65", // name: 8 bytes, "lm-table"
        "0A00000064626F2E6F7264657273", // value: 10 bytes, "dbo.orders"
        "050000006C6D2D6F70", // name: 5 bytes, "lm-op"
        "0100000072", // value: 1 byte, "r"
        "0A000000", // payload length 10
        "7B226F70223A2263227D", // payload
    ];

    /// <summary>The change of <see cref="ChangeRecord"/> as the first layout ('LMS1', without the group commit) had it.</summary>
    private static readonly string[] FirstLayoutRecord =
    [
        "4C4D5331", // magic "LMS1"
        "79010000", // body length 377
        "23449B39", // CRC-32C of the body
        "0700000000000000", // seq 7
        "926C3817A2010000", // appended (Unix ms) 1795685903506
        "01", // flags: a stream and a position follow
        "0B00000074656E616E745F30303432", // database: 11 bytes, "tenant_0042"
        "4300000074656E616E745F303034322334463042364332443945384134423143384437453646354134423343324431452D323032362D31312D323431393A35353A31332E373530", // stream: 67 bytes, "tenant_0042#4F0B6C2D9E8A4B1C8D7E6F5A4B3C2D1E-2026-11-2419:55:13.750"
        "0A0B0C0D111213142122", // commit LSN, 10 bytes big endian
        "04030201", // sequence, int32 little endian (16909060)
        "200000006364632E73716C30312E74656E616E745F303034322E64626F2E6F7264657273", // destination: 32 bytes, "cdc.sql01.tenant_0042.dbo.orders"
        "0B00000074656E616E745F30303432", // key: 11 bytes, "tenant_0042"
        "3E00000073716C30313A74656E616E745F303034323A3934324139334334383436363A30413042304330443A31313132313331343A323132323A3136393039303630", // message id: 62 bytes, "sql01:tenant_0042:942A93C48466:0A0B0C0D:11121314:2122:16909060"
        "100000006170706C69636174696F6E2F6A736F6E", // content type: 16 bytes, "application/json"
        "0400", // headers: 4
        "050000006C6D2D6462", // name: 5 bytes, "lm-db"
        "0B00000074656E616E745F30303432", // value: 11 bytes, "tenant_0042"
        "080000006C6D2D7461626C65", // name: 8 bytes, "lm-table"
        "0A00000064626F2E6F7264657273", // value: 10 bytes, "dbo.orders"
        "050000006C6D2D6F70", // name: 5 bytes, "lm-op"
        "0100000063", // value: 1 byte, "c"
        "0D0000006C6D2D636F6D6D69742D6C736E", // name: 13 bytes, "lm-commit-lsn"
        "1600000030413042304330443A31313132313331343A32313232", // value: 22 bytes, "0A0B0C0D:11121314:2122"
        "0A000000", // payload length 10
        "7B226F70223A2263227D", // payload
    ];

    [Fact]
    public void Spool_records_are_written_as_before()
    {
        Assert.Equal(Hex(ChangeRecord), Convert.ToHexString(Spooled(new SpoolRecord(7, 1795685903506, WithPayload(Encode(Positioned()), Payload), 5))));
        Assert.Equal(Hex(LoadRowRecord), Convert.ToHexString(Spooled(new SpoolRecord(8, 1795685903507, WithPayload(Encode(LoadRow()), Payload), 5))));
    }

    [Fact]
    public void Spool_records_read_back_and_are_written_again_as_they_were()
    {
        foreach (var (hex, e, seq) in new[] { (Hex(ChangeRecord), Positioned(), 7L), (Hex(LoadRowRecord), LoadRow(), 8L) })
        {
            var bytes = Convert.FromHexString(hex);
            Assert.True(SpoolCodec.TryRead(bytes, out var read, out var consumed));
            Assert.Equal(bytes.Length, consumed);
            Assert.Equal((seq, 1795685903506 + seq - 7, 5L), (read!.Seq, read.AppendedUnixMs, read.Batch));
            var m = Encode(e);
            var g = read.Message;
            Assert.Equal((m.Database, m.Stream, m.Destination, m.Key, m.MessageId, m.ContentType), (g.Database, g.Stream, g.Destination, g.Key, g.MessageId, g.ContentType));
            Assert.Equal(m.Position, g.Position);
            Assert.Equal(m.Headers, g.Headers);
            Assert.Equal(Payload, g.Payload.ToArray());
            Assert.Equal(hex, Convert.ToHexString(Spooled(read)));
        }
        // the first layout reads as the same change, without a group commit; it is written in the current one
        var first = Convert.FromHexString(Hex(FirstLayoutRecord));
        Assert.True(SpoolCodec.TryRead(first, out var old, out var length));
        Assert.Equal((first.Length, 7L, 1795685903506L, 0L), (length, old!.Seq, old.AppendedUnixMs, old.Batch));
        Assert.Equal(Encode(Positioned()).Position, old.Message.Position);
        Assert.Equal(Hex(ChangeRecord), Convert.ToHexString(Spooled(old with { Batch = 5 })));
    }

    /// <summary>Positions of a stream order as (commit LSN, sequence): the spool's and the consumers' order.</summary>
    [Fact]
    public void Positions_order_by_commit_and_sequence()
    {
        static SinkMessage At(Lsn commit, int seq) => Encode(new ChangeEvent { Table = Orders(), Op = ChangeOp.Create, Lsn = commit, CommitLsn = commit, Sequence = seq, Incarnation = Incarnation });
        var ordered = new[]
        {
            At(new Lsn(1, 2, 3), 0), At(new Lsn(1, 2, 3), 1), At(new Lsn(1, 2, 3), 255), At(new Lsn(1, 2, 3), 256), At(new Lsn(1, 2, 3), 0x01020304),
            At(new Lsn(1, 2, 4), 0), At(new Lsn(1, 2, 0xFFFF), int.MaxValue), At(new Lsn(1, 3, 0), 0), At(new Lsn(1, 0xFFFFFFFF, 0xFFFF), 7), At(new Lsn(2, 0, 0), 0),
        };
        for (var i = 0; i + 1 < ordered.Length; i++)
        {
            Assert.True(ordered[i].Position < ordered[i + 1].Position, $"{i}");
            Assert.False(ordered[i + 1].Position < ordered[i].Position, $"{i}");
            Assert.NotEqual(ordered[i].Position, ordered[i + 1].Position);
        }
        Assert.Equal(At(new Lsn(1, 2, 3), 1).Position, At(new Lsn(1, 2, 3), 1).Position);
    }

    // ---------------------------------------------------------------- checkpoints

    [Fact]
    public void Checkpoints_are_serialized_as_before()
    {
        var full = new Checkpoint("tenant_0042", Incarnation, new Lsn(0x3D, 0x500, 1), new Lsn(0x3D, 0x558, 0x46), new Lsn(0x3D, 0x558, 0x29),
            DateTimeOffset.FromUnixTimeMilliseconds(1795685903506), Held: true, ResumedAt: new Lsn(0x3C, 0x10, 2), ResumedInGap: true, Settled: true,
            Receipt: "js|LOGMINER|639000000000000000|42|sql01:tenant_0042:ABCDEF012345:0000003D:00000558:0046:1 %",
            Safe: new SafePosition(new Lsn(0x3D, 0x400, 1), new Lsn(0x3D, 0x450, 3), new Lsn(0x3D, 0x450, 1), Held: false));
        const string fullText = "0000003D:00000500:0001|0000003D:00000558:0046|0000003D:00000558:0029|1795685903506|4F0B6C2D9E8A4B1C8D7E6F5A4B3C2D1E-2026-11-2419:55:13.750"
                              + "|1|0000003C:00000010:0002|1|1|js%7CLOGMINER%7C639000000000000000%7C42%7Csql01%3Atenant_0042%3AABCDEF012345%3A0000003D%3A00000558%3A0046%3A1%20%25"
                              + "|0000003D:00000400:0001|0000003D:00000450:0003|0000003D:00000450:0001|False";
        Assert.Equal(fullText, full.Serialize());
        Assert.Equal(full, Checkpoint.Deserialize("tenant_0042", fullText));
        var bare = new Checkpoint("tenant_0042", Incarnation, new Lsn(0x3D, 0x500, 1), new Lsn(0x3D, 0x558, 0x46), new Lsn(0x3D, 0x558, 0x29), DateTimeOffset.FromUnixTimeMilliseconds(1795685903506));
        const string bareText = "0000003D:00000500:0001|0000003D:00000558:0046|0000003D:00000558:0029|1795685903506|4F0B6C2D9E8A4B1C8D7E6F5A4B3C2D1E-2026-11-2419:55:13.750|0|00000000:00000000:0000|0|0|||||";
        Assert.Equal(bareText, bare.Serialize());
        Assert.Equal(bare, Checkpoint.Deserialize("tenant_0042", bareText));
        // the forms of earlier versions: before Held (5 fields), before ResumedAt (6), before Settled (8)
        Assert.Equal(bare, Checkpoint.Deserialize("tenant_0042", "0000003D:00000500:0001|0000003D:00000558:0046|0000003D:00000558:0029|1795685903506|" + Incarnation));
        Assert.Equal(bare with { Held = true }, Checkpoint.Deserialize("tenant_0042", "0000003D:00000500:0001|0000003D:00000558:0046|0000003D:00000558:0029|1795685903506|" + Incarnation + "|1"));
        Assert.Equal(bare with { Held = true, ResumedAt = new Lsn(0x3C, 0x10, 2), ResumedInGap = true },
            Checkpoint.Deserialize("tenant_0042", "0000003D:00000500:0001|0000003D:00000558:0046|0000003D:00000558:0029|1795685903506|" + Incarnation + "|1|0000003C:00000010:0002|1"));
    }
}
