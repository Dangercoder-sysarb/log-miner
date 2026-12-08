using LogMiner.SqlServer;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>
/// <see cref="EngineLogHistory"/> against SQL Server itself, with positions taken from the log (sys.fn_dblog): what the comparison of a start asks of a
/// position (<see cref="LogMiner.Capture.Reconciliation.WentBackAsync"/>). The model and the unit tests have their own logs; this is the one that runs.
/// </summary>
public sealed class EngineLogHistoryTests(ITestOutputHelper output)
{
    /// <summary>
    /// Between an uncaptured commit and a later one, a captured commit is found (and not when the range begins at it, nor at the end of the range itself);
    /// a record at the end of the range is told from a position that is none; a range that begins before the record the log begins with is read from
    /// there. The commit at a position: a captured one with its transaction and begin, an uncaptured one, none where there is no record.
    /// </summary>
    [Fact]
    public async Task What_the_log_has_between_two_positions_and_at_one()
    {
        ThrowawayLab.Require();
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL); CREATE TABLE dbo.u (id int IDENTITY NOT NULL PRIMARY KEY, pad char(200) NOT NULL DEFAULT 'x');", "t");
        try
        {
            async Task<Lsn> NewestCommitAsync(bool captured) => Lsn.Parse((string)(await ThrowawayLab.ScalarAsync(
                $"SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 {(captured ? "=" : "<>")} 4", db))!);
            await TestServer.ExecAsync("INSERT dbo.u DEFAULT VALUES;", db);
            var before = await NewestCommitAsync(captured: false);
            await TestServer.ExecAsync("INSERT dbo.t (id, v) VALUES (1, 1);", db);
            var captured = await NewestCommitAsync(captured: true);
            var begin = Lsn.Parse((string)(await ThrowawayLab.ScalarAsync($"SELECT [Transaction Begin] FROM sys.fn_dblog(NULL, NULL) WHERE [Current LSN] = N'{captured}'", db))!);
            await TestServer.ExecAsync("INSERT dbo.u DEFAULT VALUES;", db);
            var after = await NewestCommitAsync(captured: false);
            for (var i = 0; i < 60; i++) await TestServer.ExecAsync("INSERT dbo.u DEFAULT VALUES;", db); // the log goes on beyond them
            var none = new Lsn(after.Vlf, after.Block, 0x7FFF); // no block has that many records
            var history = new EngineLogHistory(TestServer.ConnectionString());
            var database = await ThrowawayLab.RefAsync(db);
            var (oldest, end) = await history.BoundsAsync(database, CancellationToken.None);
            output.WriteLine($"the log begins at {oldest}, ends at {end}; uncaptured commits at {before} and {after}, the captured one at {captured} (began {begin}); no record at {none}");
            Assert.True(oldest <= before && none < end, "the premise: the positions are inside the log");

            Assert.Equal(new LogMiner.Capture.LogRange(captured, false), await history.RangeAsync(database, before, after, CancellationToken.None)); // found first: the end not looked at
            Assert.Equal(new LogMiner.Capture.LogRange(null, true), await history.RangeAsync(database, captured, after, CancellationToken.None));
            Assert.Equal(new LogMiner.Capture.LogRange(null, true), await history.RangeAsync(database, before, captured, CancellationToken.None)); // at the end itself: read there
            Assert.Equal(new LogMiner.Capture.LogRange(null, false), await history.RangeAsync(database, captured, none, CancellationToken.None));
            // from where the log begins (enabling CDC may have committed captured transactions of its own before)
            var first = Lsn.Parse((string)(await ThrowawayLab.ScalarAsync($"SELECT MIN([Current LSN]) FROM sys.fn_dblog(NULL, NULL) WHERE Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4 AND [Current LSN] < N'{after}'", db))!);
            Assert.Equal(new LogMiner.Capture.LogRange(first, false), await history.RangeAsync(database, default, after, CancellationToken.None));

            var commit = await history.CommitAtAsync(database, captured, CancellationToken.None);
            Assert.True(commit is not null && commit.Lsn == captured && commit.BeginLsn == begin && commit.CommitTime is not null, $"{commit}");
            Assert.NotNull(await history.CommitAtAsync(database, after, CancellationToken.None)); // a commit, captured or not
            Assert.Null(await history.CommitAtAsync(database, none, CancellationToken.None));
            Assert.Null(await history.CommitAtAsync(database, begin, CancellationToken.None)); // a record, no commit
        }
        finally { await TestServer.DropDatabaseAsync(db); }
    }
}
