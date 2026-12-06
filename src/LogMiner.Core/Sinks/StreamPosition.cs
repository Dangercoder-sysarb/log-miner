namespace LogMiner.Sinks;

/// <summary>
/// Position of a message in the order of its stream (<see cref="SinkMessage.Stream"/>): bytes the source makes, compared byte by byte (ordinal, as
/// unsigned bytes; of two positions where one begins with the other, the shorter comes first). What the bytes mean is the source's affair (SQL
/// Server: <see cref="SqlServerPosition"/>); a sink, the spool and a consumer only compare them, and only within one stream.
/// </summary>
public readonly struct StreamPosition : IEquatable<StreamPosition>, IComparable<StreamPosition>
{
    private readonly byte[]? _bytes;

    private StreamPosition(byte[] bytes) => _bytes = bytes;

    /// <summary>A position with a copy of <paramref name="bytes"/>.</summary>
    public static StreamPosition FromBytes(ReadOnlySpan<byte> bytes) => new(bytes.ToArray());

    public ReadOnlySpan<byte> Bytes => _bytes;
    public int Length => _bytes?.Length ?? 0;
    public byte[] ToArray() => Bytes.ToArray();

    public int CompareTo(StreamPosition other) => Bytes.SequenceCompareTo(other.Bytes);
    public bool Equals(StreamPosition other) => Bytes.SequenceEqual(other.Bytes);
    public override bool Equals(object? obj) => obj is StreamPosition other && Equals(other);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes);
        return hash.ToHashCode();
    }

    /// <summary>Hex, as the bytes are compared.</summary>
    public override string ToString() => Convert.ToHexString(Bytes);

    public static bool operator ==(StreamPosition a, StreamPosition b) => a.Equals(b);
    public static bool operator !=(StreamPosition a, StreamPosition b) => !a.Equals(b);
    public static bool operator <(StreamPosition a, StreamPosition b) => a.CompareTo(b) < 0;
    public static bool operator >(StreamPosition a, StreamPosition b) => a.CompareTo(b) > 0;
    public static bool operator <=(StreamPosition a, StreamPosition b) => a.CompareTo(b) <= 0;
    public static bool operator >=(StreamPosition a, StreamPosition b) => a.CompareTo(b) >= 0;
}
