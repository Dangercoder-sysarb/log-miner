using Hegel;
using Hegel.Xunit;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>Positions are bytes, compared as bytes: SQL Server's order as (commit LSN, sequence), read back exactly, equal when their bytes are.</summary>
public class StreamPositionProperties
{
    /// <summary>Often the same LSN, or one next to it: the sequence then decides.</summary>
    private static readonly Generator<Lsn> Lsns = Generators.OneOf(
        Generators.Composite(tc => new Lsn((uint)tc.Draw(Generators.Integers().Min(0).Max(2), "vlf"), (uint)tc.Draw(Generators.Integers().Min(0).Max(2), "block"), (ushort)tc.Draw(Generators.Integers().Min(0).Max(2), "slot"))),
        Generators.Composite(tc => new Lsn((uint)tc.Draw(Generators.Longs().Min(0).Max(uint.MaxValue), "vlf"), (uint)tc.Draw(Generators.Longs().Min(0).Max(uint.MaxValue), "block"), (ushort)tc.Draw(Generators.Integers().Min(0).Max(ushort.MaxValue), "slot"))));

    private static readonly Generator<int> Sequences = Generators.OneOf(Generators.Integers().Min(0).Max(300), Generators.Integers().Min(0));

    [HegelTest(TestCases = 2000)]
    public void SQL_Server_positions_order_as_commit_LSN_then_sequence(TestCase tc)
    {
        var (lsnA, seqA) = (tc.Draw(Lsns, "lsn a"), tc.Draw(Sequences, "seq a"));
        var (lsnB, seqB) = (tc.Draw(Lsns, "lsn b"), tc.Draw(Sequences, "seq b"));
        var (a, b) = (SqlServerPosition.Of(lsnA, seqA), SqlServerPosition.Of(lsnB, seqB));
        var expected = Math.Sign(lsnA != lsnB ? lsnA.CompareTo(lsnB) : seqA.CompareTo(seqB));
        Assert.Equal(expected, Math.Sign(a.CompareTo(b)));
        Assert.Equal(expected < 0, a < b);
        Assert.Equal(expected <= 0, a <= b);
        Assert.Equal(expected > 0, a > b);
        Assert.Equal(expected >= 0, a >= b);
        Assert.Equal(expected == 0, a == b);
        Assert.Equal(expected == 0, a.Equals(b));
        if (expected == 0) Assert.Equal(a.GetHashCode(), b.GetHashCode());
    }

    /// <summary>Every sequence is kept, also one below 0 (which no change has, and which does not order).</summary>
    [HegelTest(TestCases = 2000)]
    public void SQL_Server_positions_read_back_exactly(TestCase tc)
    {
        var lsn = tc.Draw(Lsns, "lsn");
        var seq = tc.Draw(Generators.Integers(), "seq");
        var p = SqlServerPosition.Of(lsn, seq);
        Assert.Equal(SqlServerPosition.Size, p.Length);
        Assert.Equal([.. lsn.ToBinary(), (byte)(seq >> 24), (byte)(seq >> 16), (byte)(seq >> 8), (byte)seq], p.ToArray());
        Assert.True(SqlServerPosition.TryRead(p, out var gotLsn, out var gotSeq));
        Assert.Equal((lsn, seq), (gotLsn, gotSeq));
        Assert.Equal(Convert.ToHexString(p.ToArray()), p.ToString());
        Assert.Equal(p, StreamPosition.FromBytes(p.Bytes));
    }

    private static int Ordinal(byte[] a, byte[] b)
    {
        for (var i = 0; i < Math.Min(a.Length, b.Length); i++)
            if (a[i] != b[i]) return a[i] < b[i] ? -1 : 1;
        return a.Length.CompareTo(b.Length);
    }

    /// <summary>Any bytes, of any length: unsigned, byte by byte, a prefix first.</summary>
    [HegelTest(TestCases = 2000)]
    public void Positions_compare_as_bytes(TestCase tc)
    {
        var bytes = Generators.Lists(Generators.SampledFrom(new byte[] { 0, 1, 0x7F, 0x80, 0xFF })).MaxSize(5).Select(l => l.ToArray());
        var (x, y) = (tc.Draw(bytes, "a"), tc.Draw(bytes, "b"));
        var (a, b) = (StreamPosition.FromBytes(x), StreamPosition.FromBytes(y));
        Assert.Equal(Math.Sign(Ordinal(x, y)), Math.Sign(a.CompareTo(b)));
        Assert.Equal(x.AsSpan().SequenceEqual(y), a == b);
        Assert.Equal(!x.AsSpan().SequenceEqual(y), a != b);
        if (a == b) Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.Equal(x.Length == SqlServerPosition.Size, SqlServerPosition.TryRead(a, out _, out _));
        // a copy: what is done to the bytes afterwards does not move it
        if (x.Length > 0)
        {
            var before = a.ToArray();
            x[0] ^= 0xFF;
            Assert.Equal(before, a.ToArray());
        }
    }

    [Fact]
    public void The_default_position_is_the_empty_one()
    {
        Assert.Equal(StreamPosition.FromBytes([]), default);
        Assert.Equal(0, default(StreamPosition).Length);
        Assert.True(default(StreamPosition) < StreamPosition.FromBytes([0]));
        Assert.Equal("", default(StreamPosition).ToString());
    }
}
