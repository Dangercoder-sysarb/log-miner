using LogMiner.Capture;
using LogMiner.Rows;
using LogMiner.Schema;
using Xunit;

namespace LogMiner.Tests;

/// <summary>
/// When a chunk of a historical load is read again (<see cref="TableSnapshot"/>). A chunk leaves out the rows whose key a transaction committed while it
/// was read touched: their changes are all a consumer gets of them. Where a row came onto a key and a row left that key later in the same transaction,
/// those changes cannot say whether a row stays (two rows alike exchanging keys on a heap, and one row moving there and back, publish the same; so do a
/// MERGE that inserts a row alike the one it deletes, and an insert deleted again), and a consumer whose copy lacked the rows ends without one (a
/// review of heapkey): the chunk is read again, and its rows then come after the changes. Only where it can matter, so that inserts and deletes of
/// new keys on a clustered table never hold a load up: the key is among the chunk's rows, or the transaction shows a key that is not the clustered
/// index (a u that moves a row, or a second row arriving on a key before one left it), so the key may have been empty when the chunk was read.
/// Changes are written "c2x" (insert row 2), "d2x" (delete it), "u1x>2x" (change row 1 into row 2), transactions parted by " / ".
/// </summary>
public class LoadChunkTests
{
    private static readonly TableLayout Layout = new(5, "db", 1, "dbo", "t", 1, DataCompression.None,
    [
        new ColumnLayout { ColumnId = 1, PartitionColumnId = 1, Name = "id", Type = SqlType.Int, MaxLength = 4, MaxInRowLength = 4, LeafOffset = 4, LeafNullBit = 1, KeyOrdinal = 1 },
        new ColumnLayout { ColumnId = 2, PartitionColumnId = 2, Name = "v", Type = SqlType.NVarChar, MaxLength = -1, MaxInRowLength = 8000, LeafOffset = -1, LeafNullBit = 2, IsNullable = true },
    ]);

    private static RowImage Row(char id, char v) => new(Layout, [id - '0', v.ToString()]);

    private static bool ReadAgain(string chunkRows, string changes)
    {
        var rows = chunkRows.Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(r => Row(r[0], r[1])).ToList();
        var load = new TableSnapshot(Layout, "load", 100);
        load.Start(new SnapshotChunk { Table = Layout, Low = new Lsn(1, 10, 1), High = new Lsn(1, 90, 1), Rows = rows, LastKey = null });
        var block = 10u;
        foreach (var transaction in changes.Split(" / "))
        {
            var commit = new Lsn(1, ++block, 1);
            foreach (var c in transaction.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (c[0] == 'c') load.Observe(commit, Layout, null, Row(c[1], c[2]));
                else if (c[0] == 'd') load.Observe(commit, Layout, Row(c[1], c[2]), null);
                else load.Observe(commit, Layout, Row(c[1], c[2]), Row(c[4], c[5]));
            }
        }
        return load.MustReadAgain;
    }

    [Theory]
    // a heap's alike rows exchange keys, or shift (the key 2 is among the rows read either way)
    [InlineData("1x 2x", "u1x>2x u2x>1x", true)]
    [InlineData("1x 2x", "u1x>2x u2x>3x", true)]
    [InlineData("2x 3x", "u1x>2x u2x>3x", true)]                  // and row 1 was not read
    [InlineData("1a 2b", "u1a>2a u2b>1b", true)]                  // also rows that differ: the stream tells them, a re-read costs a chunk
    [InlineData("1a 2b", "u1a>2a d2b", true)]                     // a MERGE that moves a row onto the key of one it deletes
    [InlineData("1a 2b", "c2m d2b", true)]                        // or inserts one there, logged first (a hash join)
    [InlineData("1a", "u1a>2a d2a", true)]                        // a row came and left, a moving u: key 2 may have had a row unseen
    [InlineData("4y", "c2y c2y d2y", true)]                       // two rows arrived on key 2 before one left: not a clustered key
    [InlineData("4y", "c2y / c2y d2y", false)]                    // in two transactions: the second insert is onto a key that was empty
    // a clustered key: inserts and deletes of keys the chunk did not read never make it read again
    [InlineData("1a", "c3c d3c", false)]                          // inserted and deleted again
    [InlineData("1a", "c3c d3c c6c", false)]                      // an insert whose key changes
    [InlineData("1x", "d1x c2x d2x c1x", false)]                  // a key changed and changed back
    [InlineData("1a 2b", "d2b c2m", false)]                       // a MERGE that deletes first
    [InlineData("1a 2b 3c", "d1a u2b>2a u3c>3b c4c", false)]      // a shift
    [InlineData("5a", "d5a c5b", false)]                          // deleted and inserted again: nothing arrived before a row left
    [InlineData("5a", "d5a c5b d5b", true)]                       // and deleted again: the key is among the rows
    [InlineData("1a", "c3c / d3c", false)]                        // two transactions
    [InlineData("1a 2b", "u1a>1b u2b>2a", false)]                 // an update that keeps the keys
    public void A_chunk_is_read_again_where_a_row_came_onto_a_key_and_one_left_it_in_the_same_transaction(string chunkRows, string changes, bool again) =>
        Assert.Equal(again, ReadAgain(chunkRows, changes));

    [Fact]
    public void Changes_outside_the_chunk_s_reading_do_not_count()
    {
        var load = new TableSnapshot(Layout, "load", 100);
        load.Start(new SnapshotChunk { Table = Layout, Low = new Lsn(1, 10, 1), High = new Lsn(1, 20, 1), Rows = [Row('1', 'x'), Row('2', 'x')], LastKey = null });
        load.Observe(new Lsn(1, 20, 1), Layout, Row('1', 'x'), Row('2', 'x')); // committed at H: after the chunk was read
        load.Observe(new Lsn(1, 20, 1), Layout, Row('2', 'x'), Row('1', 'x'));
        Assert.False(load.MustReadAgain);
        var (rows, _, _) = load.Complete();
        Assert.Equal(2, rows.Count);
    }

    [Fact]
    public void A_chunk_started_again_forgets_what_the_reading_before_saw()
    {
        var load = new TableSnapshot(Layout, "load", 100);
        load.Start(new SnapshotChunk { Table = Layout, Low = new Lsn(1, 10, 1), High = new Lsn(1, 90, 1), Rows = [Row('1', 'x'), Row('2', 'x')], LastKey = null });
        load.Observe(new Lsn(1, 11, 1), Layout, Row('1', 'x'), Row('2', 'x'));
        load.Observe(new Lsn(1, 11, 1), Layout, Row('2', 'x'), Row('1', 'x'));
        load.Start(new SnapshotChunk { Table = Layout, Low = new Lsn(1, 90, 1), High = new Lsn(1, 95, 1), Rows = [Row('1', 'x'), Row('2', 'x')], LastKey = null });
        Assert.False(load.MustReadAgain);
        Assert.Equal(2, load.Complete().Rows.Count);
    }
}
