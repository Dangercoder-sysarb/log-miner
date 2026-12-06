using Microsoft.Data.SqlClient;

namespace LogMiner.SqlServer;

/// <summary>One database's log as sys.databases and sys.dm_db_log_stats show it. Neither enters the database, so a restore is never in their way
/// (design.md, section 1: sys.database_recovery_status, read from master, made restores fail).</summary>
/// <param name="DatabaseId">Its id.</param>
/// <param name="Name">Its name.</param>
/// <param name="Wait">sys.databases.log_reuse_wait: what keeps the log from being truncated (6 REPLICATION, 2 LOG_BACKUP, 4 ACTIVE_TRANSACTION, 0 NOTHING).</param>
/// <param name="CdcEnabled">CDC is enabled in it.</param>
/// <param name="Recovery">SIMPLE, FULL or BULK_LOGGED.</param>
/// <param name="ActiveMb">The active log: what cannot be truncated now.</param>
/// <param name="TotalMb">The size of its log files now (not what they may grow to).</param>
/// <param name="BackupAgeSeconds">Since its last log backup, or since it was created if it never had one (the server's clock against itself).</param>
/// <param name="Min">Where its log begins (log_min_lsn).</param>
public sealed record LogStats(int DatabaseId, string Name, int Wait, bool CdcEnabled, string Recovery, double ActiveMb, double TotalMb, long BackupAgeSeconds, Lsn? Min);

/// <summary>The log of the included databases at one sample: numbers over all of them (never one per database), and the database each worst one is of.</summary>
/// <param name="At">When it was sampled.</param>
/// <param name="Databases">Included databases that are online.</param>
/// <param name="ByWait">How many wait on what (<see cref="LogHolds.Reasons"/>, each there).</param>
/// <param name="ReplicationMb">Active log of those that wait on REPLICATION, together.</param>
/// <param name="MostReplicationDb">The one of them with the most active log.</param>
/// <param name="MostReplicationMb">Its active log.</param>
/// <param name="FullestDb">The one whose active log fills the largest part of its log files.</param>
/// <param name="FullestRatio">That part (0 to 1).</param>
/// <param name="OldestBackupDb">The FULL or BULK_LOGGED one whose last log backup is the oldest (null: none of them is).</param>
/// <param name="OldestBackupSeconds">How old.</param>
/// <param name="HeldLongestDb">The one that has held more than MaxHeldLogMb while waiting on REPLICATION for the longest, without a break between samples.</param>
/// <param name="HeldLongest">For how long (from the first sample that saw it).</param>
public sealed record LogHoldSample(DateTimeOffset At, int Databases, IReadOnlyDictionary<string, int> ByWait, double ReplicationMb, string? MostReplicationDb, double MostReplicationMb,
                                   string? FullestDb, double FullestRatio, string? OldestBackupDb, long OldestBackupSeconds, string? HeldLongestDb, TimeSpan HeldLongest);

/// <summary>
/// Who holds the log of the included databases, how much, for how long; how full it is; how old the last log backup is. Sampled by the capture engine's
/// hold check while it captures and by the source while it waits for the lease, with one statement (<see cref="QueryAsync"/>) for every database, once per
/// hold check interval. Kept for the life of the process, so that how long a database has been held does not start over with a run.
/// <para>REPLICATION as such is normal: the newest captured transaction of every database is held back as its bookmark. What tells is the size (more than
/// MaxHeldLogMb, which the bookmark is not allowed to hold once a log backup has cut the log at it) and for how long.</para>
/// </summary>
/// <param name="maxHeldLogMb">The log a bookmark may hold (MaxHeldLogMb).</param>
/// <param name="included">The databases the source takes, by name (null: every one with CDC enabled).</param>
public sealed class LogHolds(int maxHeldLogMb, Func<string, bool>? included)
{
    /// <summary>What the log waits on, as /metrics labels it: a small fixed set.</summary>
    public static IReadOnlyList<string> Reasons { get; } = ["replication", "log_backup", "active_transaction", "other", "nothing"];

    private readonly Lock _gate = new();
    private readonly Dictionary<string, DateTimeOffset> _heldSince = new(StringComparer.Ordinal);
    private LogHoldSample? _latest;

    /// <summary>The newest sample (null: none yet).</summary>
    public LogHoldSample? Latest => Volatile.Read(ref _latest);

    public static string Reason(int logReuseWait) => logReuseWait switch { 6 => "replication", 2 => "log_backup", 4 => "active_transaction", 0 => "nothing", _ => "other" };

    /// <summary>Every online user database's log, in one statement of master (what the hold check has always asked, with more columns).</summary>
    public static async Task<List<LogStats>> QueryAsync(SqlConnection conn, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(conn);
        await using var cmd = new SqlCommand("""
            SELECT d.database_id, d.name, d.log_reuse_wait, d.is_cdc_enabled, s.recovery_model, s.active_log_size_mb, s.total_log_size_mb,
                   DATEDIFF_BIG(second, CASE WHEN s.log_backup_time > d.create_date THEN s.log_backup_time ELSE d.create_date END, SYSDATETIME()), s.log_min_lsn
            FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
            WHERE d.state = 0 AND d.database_id > 4
            """, conn) { CommandTimeout = 60 };
        var rows = new List<LogStats>();
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
            rows.Add(new LogStats(r.GetInt32(0), r.GetString(1), r.GetByte(2), r.GetBoolean(3), r.IsDBNull(4) ? "" : r.GetString(4), r.GetDouble(5), r.GetDouble(6),
                r.IsDBNull(7) ? 0 : r.GetInt64(7), r.IsDBNull(8) ? null : Lsn.Parse(r.GetString(8))));
        return rows;
    }

    /// <summary>A sample of what <see cref="QueryAsync"/> returned: of the included databases (CDC enabled, the filter takes them, not the self-test's).</summary>
    public LogHoldSample Sample(IReadOnlyList<LogStats> rows, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var mine = rows.Where(r => r.CdcEnabled && r.Name != SelfTest.DatabaseName && (included?.Invoke(r.Name) ?? true)).ToList();
        var byWait = Reasons.ToDictionary(x => x, _ => 0, StringComparer.Ordinal);
        foreach (var r in mine) byWait[Reason(r.Wait)]++;
        var replication = mine.Where(r => r.Wait == 6).ToList();
        var most = replication.MaxBy(r => r.ActiveMb);
        var fullest = mine.Where(r => r.TotalMb > 0).MaxBy(r => r.ActiveMb / r.TotalMb);
        var oldest = mine.Where(r => r.Recovery is "FULL" or "BULK_LOGGED").MaxBy(r => r.BackupAgeSeconds);
        LogHoldSample sample;
        lock (_gate)
        {
            // held, by sampling: from the first sample that saw it over the limit, as long as every sample after it did
            var over = mine.Where(r => r.Wait == 6 && r.ActiveMb > maxHeldLogMb).Select(r => r.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var name in _heldSince.Keys.Where(n => !over.Contains(n)).ToList()) _heldSince.Remove(name);
            foreach (var name in over) _heldSince.TryAdd(name, now);
            var longest = _heldSince.Count == 0 ? (KeyValuePair<string, DateTimeOffset>?)null : _heldSince.MinBy(h => h.Value);
            sample = new LogHoldSample(now, mine.Count, byWait, replication.Sum(r => r.ActiveMb), most?.Name, most?.ActiveMb ?? 0, fullest?.Name, fullest is null ? 0 : fullest.ActiveMb / fullest.TotalMb,
                oldest?.Name, oldest?.BackupAgeSeconds ?? 0, longest?.Key, longest is { } l ? now - l.Value : TimeSpan.Zero);
        }
        Volatile.Write(ref _latest, sample);
        return sample;
    }

    /// <summary>Queries on a connection of its own and samples.</summary>
    public async Task<LogHoldSample> SampleAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        return Sample(await QueryAsync(conn, ct), DateTimeOffset.UtcNow);
    }
}
