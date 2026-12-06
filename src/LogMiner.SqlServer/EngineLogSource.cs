using System.Runtime.CompilerServices;
using LogMiner.Capture;
using LogMiner.Log;
using LogMiner.Pipeline;
using LogMiner.Schema;
using Microsoft.Data.SqlClient;

namespace LogMiner.SqlServer;

/// <summary>
/// Production <see cref="ILogSource"/>: sys.fn_full_dblog on the worker's long-lived connection; layout (catalog) queries on a
/// separate pooled connection, because a schema reload can be needed while the log reader is still open on the first one. With
/// <paramref name="serverStarted"/> every read checks that SQL Server did not start again since (<see cref="EngineLogReader"/>).
/// </summary>
public sealed class EngineLogSource(SqlConnection readerConnection, string connectionString, CaptureScope scope, long serverStarted = 0) : ILogSource
{
    private DatabaseRef? _held;

    public bool Unhardened { get; private set; }

    public async IAsyncEnumerable<LogRecord> ReadAsync(DatabaseRef database, Lsn? start, int maxRows, [EnumeratorCancellation] CancellationToken ct, bool settled = false)
    {
        var reader = new EngineLogReader(readerConnection, serverStarted);
        Unhardened = false;
        try
        {
            await foreach (var r in reader.ReadAsync(database, start, maxRows, scope, ct, settled))
            {
                _held = database;
                yield return r;
            }
            Unhardened = reader.Unhardened;
        }
        finally { _held = null; }
    }

    public async Task VerifyAsync(DatabaseRef database, CancellationToken ct)
    {
        // a read that is open has proven it, and keeps it that way. (Entering it again, on another connection, would wait behind somebody who
        // waits for that read to end, e.g. to restore the database.)
        if (_held == database && readerConnection.State == System.Data.ConnectionState.Open) return;
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await DatabaseIdentity.VerifyAsync(conn, database, ct);
    }

    public async Task<DatabaseSchema> LoadSchemaAsync(DatabaseRef database, Lsn? from, IReadOnlySet<long> unresolvedRowsets, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        try { return await SchemaLoader.LoadAsync(conn, database, scope, from, unresolvedRowsets, ct); }
        catch (SqlException ex) when (ex.Number == EngineLogReader.WentBackError) { throw new LogWentBackException($"{database}: {ex.Message}", ex); }
        catch (SqlException ex)
        {
            await DatabaseIdentity.ThrowIfChangedAsync(connectionString, database, ex, ct);
            throw;
        }
    }

    public async Task<(LogContinuity Continuity, string Detail)> CheckContinuityAsync(DatabaseRef database, Checkpoint position, CancellationToken ct)
    {
        if (!position.Held || position.LastBeginLsn.IsZero)
            return (LogContinuity.Unknown, "no transaction was held back at this position, so it cannot be verified that all captured changes after it were retained");
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        Lsn? oldest;
        try { oldest = await ReplDoneClient.OldestUnreleasedAsync(conn, database, ct); }
        catch (SqlException ex)
        {
            await DatabaseIdentity.ThrowIfChangedAsync(connectionString, database, ex, ct);
            throw;
        }
        return ReplDoneClient.Explain(oldest, position) is { } broken
            ? (LogContinuity.Broken, broken)
            : (LogContinuity.Intact, "the held-back transaction is still unreleased");
    }
}

/// <summary>
/// Production <see cref="ILogHistory"/>: where a database's log begins and ends (sys.dm_db_log_stats), and the record at a position (sys.fn_full_dblog). A
/// position read in another history may not be a record of this one, and fn_full_dblog given such a position fails with error 9003 (severity 20: the
/// session ends), 9004 or 9005 (experiments/31). So the scan starts where a record certainly is, at the first record of the position's VLF
/// (sys.dm_db_log_info's vlf_first_lsn, measured: <c>VLF:00000010:0001</c>) or where the log begins, and goes up to the position: at most one VLF.
/// </summary>
public sealed class EngineLogHistory(string connectionString) : ILogHistory
{
    private const string BoundsQuery = "SELECT log_min_lsn, log_end_lsn FROM sys.dm_db_log_stats(@dbid);";

    private const string CommitQuery = """
        DECLARE @min nvarchar(46), @end nvarchar(46), @from nvarchar(46);
        SELECT @min = log_min_lsn, @end = log_end_lsn FROM sys.dm_db_log_stats(@dbid);
        IF @min IS NULL OR @end IS NULL THROW 50001, 'database is not readable (offline or no log stats)', 1;
        IF @at COLLATE Latin1_General_BIN2 < @min COLLATE Latin1_General_BIN2 OR @at COLLATE Latin1_General_BIN2 >= @end COLLATE Latin1_General_BIN2
        BEGIN SELECT N'outside', NULL, NULL, NULL, NULL, NULL, NULL; RETURN; END
        SET @from = CASE WHEN LEFT(@at, 8) = LEFT(@min, 8) THEN @min
                         ELSE (SELECT TOP (1) vlf_first_lsn FROM sys.dm_db_log_info(@dbid) WHERE vlf_sequence_number = @vlf AND vlf_active = 1) END;
        IF @from IS NULL BEGIN SELECT N'unknown', NULL, NULL, NULL, NULL, NULL, NULL; RETURN; END
        IF @from COLLATE Latin1_General_BIN2 > @at COLLATE Latin1_General_BIN2 BEGIN SELECT N'none', NULL, NULL, NULL, NULL, NULL, NULL; RETURN; END
        SELECT TOP (1) N'record', [Current LSN], Operation, [Transaction ID], [Transaction Begin], [End Time], CURRENT_TIMEZONE_ID()
        FROM sys.fn_full_dblog('0x' + @from, NULL, @dbid, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
        WHERE [Current LSN] >= @at
        OPTION (MAXDOP 1) /*logminer-history*/;
        """;

    private static readonly string CommitBatch = DatabaseIdentity.HeldText(", @at nvarchar(46), @vlf bigint", ", @at, @vlf");

    // From where a record certainly is (the record the log begins with, or the first record of the VLF of @after) up to the first record at or after @through,
    // or the first commit of a captured transaction after @after, whichever comes first: the scan ends there (the end parameter is never passed, 9003).
    private const string RangeQuery = """
        DECLARE @min nvarchar(46), @end nvarchar(46), @from nvarchar(46);
        SELECT @min = log_min_lsn, @end = log_end_lsn FROM sys.dm_db_log_stats(@dbid);
        IF @min IS NULL OR @end IS NULL THROW 50001, 'database is not readable (offline or no log stats)', 1;
        IF @through COLLATE Latin1_General_BIN2 < @min COLLATE Latin1_General_BIN2 OR @through COLLATE Latin1_General_BIN2 >= @end COLLATE Latin1_General_BIN2
        BEGIN SELECT N'outside', NULL, NULL; RETURN; END
        SET @from = CASE WHEN @after COLLATE Latin1_General_BIN2 < @min COLLATE Latin1_General_BIN2 OR LEFT(@after, 8) = LEFT(@min, 8) THEN @min
                         ELSE (SELECT TOP (1) vlf_first_lsn FROM sys.dm_db_log_info(@dbid) WHERE vlf_sequence_number = @vlf AND vlf_active = 1) END;
        IF @from IS NULL BEGIN SELECT N'unknown', NULL, NULL; RETURN; END
        SELECT TOP (1) N'record', [Current LSN], CASE WHEN Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4 THEN 1 ELSE 0 END
        FROM sys.fn_full_dblog('0x' + @from, NULL, @dbid, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
        WHERE [Current LSN] COLLATE Latin1_General_BIN2 >= @through COLLATE Latin1_General_BIN2
           OR ([Current LSN] COLLATE Latin1_General_BIN2 > @after COLLATE Latin1_General_BIN2 AND Operation = N'LOP_COMMIT_XACT' AND CONVERT(int, [Flag Bits]) & 4 = 4)
        OPTION (MAXDOP 1) /*logminer-history*/;
        """;

    private static readonly string RangeBatch = DatabaseIdentity.HeldText(", @after nvarchar(46), @through nvarchar(46), @vlf bigint", ", @after, @through, @vlf");

    public async Task<(Lsn Oldest, Lsn End)> BoundsAsync(DatabaseRef database, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString); // pooled; databases are asked about in parallel
        await conn.OpenAsync(ct);
        await using var cmd = DatabaseIdentity.Held(conn, database, BoundsQuery);
        try
        {
            await using var r = await cmd.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct) || r.IsDBNull(0) || r.IsDBNull(1)) throw new InvalidOperationException($"{database}: where its log begins and ends is not known (is it offline?)");
            return (Lsn.Parse(r.GetString(0)), Lsn.Parse(r.GetString(1)));
        }
        catch (SqlException ex) when (DatabaseIdentity.IsChanged(ex)) { throw new DatabaseChangedException(database, ex); }
    }

    public async Task<LoggedCommit?> CommitAtAsync(DatabaseRef database, Lsn position, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = DatabaseIdentity.Held(conn, database, CommitQuery, CommitBatch);
        cmd.CommandTimeout = 120;
        cmd.Parameters.Add(new SqlParameter("@at", System.Data.SqlDbType.NVarChar, 46) { Value = position.ToString() });
        cmd.Parameters.Add(new SqlParameter("@vlf", System.Data.SqlDbType.BigInt) { Value = (long)position.Vlf });
        try
        {
            await using var r = await cmd.ExecuteReaderAsync(ct);
            // no row: the log has nothing at or after the position on disk
            if (!await r.ReadAsync(ct)) return null;
            switch (r.GetString(0))
            {
                case "outside": throw new InvalidOperationException($"{database}: {position} is not between the beginning and the end of its log any more");
                case "unknown": throw new InvalidOperationException($"{database}: the first record of the VLF of {position} is not known");
                case "none": return null; // before the first record of its VLF: no record of this log
            }
            if (Lsn.Parse(r.GetString(1)) != position || r.GetString(2) != "LOP_COMMIT_XACT") return null;
            var zone = TimeZoneInfo.FindSystemTimeZoneById(r.GetString(6));
            return new LoggedCommit(position, LogRecord.ParseTransactionId(r.GetString(3)), r.IsDBNull(4) ? default : Lsn.Parse(r.GetString(4)),
                r.IsDBNull(5) ? null : LogRecord.ParseLogTime(r.GetString(5)) is { } local ? EngineLogReader.ToUtc(local, zone) : null);
        }
        catch (SqlException ex) when (DatabaseIdentity.IsChanged(ex)) { throw new DatabaseChangedException(database, ex); }
    }

    public async Task<LogRange> RangeAsync(DatabaseRef database, Lsn after, Lsn through, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = DatabaseIdentity.Held(conn, database, RangeQuery, RangeBatch);
        cmd.CommandTimeout = 120;
        cmd.Parameters.Add(new SqlParameter("@after", System.Data.SqlDbType.NVarChar, 46) { Value = after.ToString() });
        cmd.Parameters.Add(new SqlParameter("@through", System.Data.SqlDbType.NVarChar, 46) { Value = through.ToString() });
        cmd.Parameters.Add(new SqlParameter("@vlf", System.Data.SqlDbType.BigInt) { Value = (long)after.Vlf });
        try
        {
            await using var r = await cmd.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct)) return new LogRange(null, false); // the log has nothing at or after the range's end on disk
            switch (r.GetString(0))
            {
                case "outside": throw new InvalidOperationException($"{database}: {through} is not between the beginning and the end of its log any more");
                case "unknown": throw new InvalidOperationException($"{database}: the first record of the VLF of {after} is not known");
            }
            var at = Lsn.Parse(r.GetString(1));
            return r.GetInt32(2) == 1 && at < through ? new LogRange(at, false) : new LogRange(null, at == through);
        }
        catch (SqlException ex) when (DatabaseIdentity.IsChanged(ex)) { throw new DatabaseChangedException(database, ex); }
    }
}

/// <summary>Production <see cref="ILogReleaser"/>: sp_repldone + sp_replflush on a dedicated connection.</summary>
public sealed class SqlLogReleaser(string connectionString) : ILogReleaser, IAsyncDisposable
{
    private SqlConnection? _conn;

    public async Task ReleaseAsync(DatabaseRef database, Lsn beginLsn, Lsn commitLsn, CancellationToken ct)
    {
        if (_conn is null || _conn.State != System.Data.ConnectionState.Open)
        {
            if (_conn is not null) await _conn.DisposeAsync();
            _conn = new SqlConnection(connectionString);
            await _conn.OpenAsync(ct);
        }
        try { await ReplDoneClient.MarkDistributedAsync(_conn, database, beginLsn, commitLsn, ct); }
        catch (SqlException ex)
        {
            await DatabaseIdentity.ThrowIfChangedAsync(connectionString, database, ex, ct);
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_conn is not null) await _conn.DisposeAsync();
    }
}
