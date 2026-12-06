using System.Buffers.Binary;

namespace LogMiner.Sinks;

/// <summary>
/// SQL Server's <see cref="StreamPosition"/>: the transaction's commit LSN (10 bytes big endian, the binary form sp_repldone takes) and then the
/// change's sequence in its transaction (4 bytes big endian). LSN order is byte order (LsnProperties), so the positions of a database order as
/// (commit LSN, sequence) for every sequence of 0 or more, which is what a change has (its index in the transaction). Any other sequence is kept
/// exactly, but does not order.
/// </summary>
public static class SqlServerPosition
{
    public const int Size = Lsn.BinarySize + 4;

    public static StreamPosition Of(Lsn commitLsn, int sequence)
    {
        Span<byte> bytes = stackalloc byte[Size];
        commitLsn.WriteBinary(bytes);
        BinaryPrimitives.WriteInt32BigEndian(bytes[Lsn.BinarySize..], sequence);
        return StreamPosition.FromBytes(bytes);
    }

    /// <summary>The commit LSN and sequence of a position of this form (false: it is of another length).</summary>
    public static bool TryRead(StreamPosition position, out Lsn commitLsn, out int sequence)
    {
        (commitLsn, sequence) = (default, 0);
        if (position.Length != Size) return false;
        commitLsn = Lsn.FromBinary(position.Bytes[..Lsn.BinarySize]);
        sequence = BinaryPrimitives.ReadInt32BigEndian(position.Bytes[Lsn.BinarySize..]);
        return true;
    }
}
