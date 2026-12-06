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
/// <param name="BackupAgeSeconds">Since its last log backup (a full backup and a restore set that time too; the server's clock against itself). Null: it never had
/// one (log_backup_time 1900-01-01). In FULL recovery such a database is in auto-truncate mode: SQL Server truncates its log at checkpoints and no log backup
/// is possible (measured: log_reuse_wait NOTHING after writes and a checkpoint; a restored copy had a log_backup_time of its restore). Not create_date: a
/// rename sets that too (measured), and a database renamed after its last backup is not one that never had one.</param>
/// <param name="Min">Where its log begins (log_min_lsn).</param>
public sealed record LogStats(int DatabaseId, string Name, int Wait, bool CdcEnabled, string Recovery, double ActiveMb, double TotalMb, long? BackupAgeSeconds, Lsn? Min);

/// <summary>The log of the included databases at one sample: numbers over all of them (never one per database), and the database each worst one is of.</summary>
/// <param name="At">When it was sampled.</param>
/// <param name="Databases">Included databases that are online.</param>
/// <param name="ByWait">How many wait on what (<see cref="LogHolds.Reasons"/>, each there).</param>
/// <param name="ReplicationMb">Active log of those that wait on REPLICATION, together.</param>
/// <param name="MostReplicationDb">The one of them with the most active log.</param>
/// <param name="MostReplicationMb">Its active log.</param>
/// <param name="FullestDb">The one whose active log fills the largest part of its log files.</param>
/// <param name="FullestRatio">That part (0 to 1).</param>
/// <param name="OldestBackupDb">The FULL or BULK_LOGGED one whose last log backup is the oldest, of those that ever had a backup (null: none).</param>
/// <param name="OldestBackupSeconds">How old.</param>
/// <param name="HeldLongestDb">The one that has held more than MaxHeldLogMb while waiting on REPLICATION for the longest, without a break (one or two samples that
/// do not see it are no break: <see cref="LogHolds.MissesForgiven"/>).</param>
/// <param name="HeldLongest">For how long (from the first sample that saw it).</param>
/// <param name="HeldOverLimit">How many are held over the limit as the age counts them. Unlike the age, a new process says so at its first sample: an alert
/// that wants an hour of it can take the hour from Prometheus' history (a restart of both pods starts every age over).</param>
public sealed record LogHoldSample(DateTimeOffset At, int Databases, IReadOnlyDictionary<string, int> ByWait, double ReplicationMb, string? MostReplicationDb, double MostReplicationMb,
                                   string? FullestDb, double FullestRatio, string? OldestBackupDb, long OldestBackupSeconds, string? HeldLongestDb, TimeSpan HeldLongest, int HeldOverLimit = 0);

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

    /// <summary>Samples in a row that may not see a database held over the limit before its age starts over: SQL Server names one wait reason only, and
    /// that of a held log can change for a sample (measured: REPLICATION, then LOG_BACKUP, while log backups failed).</summary>
    public const int MissesForgiven = 2;

    private readonly Lock _gate = new();
    /// <summary>Databases held over the limit: since when, and how many samples in a row have not seen it since.</summary>
    private readonly Dictionary<string, (DateTimeOffset Since, int Misses)> _heldSince = new(StringComparer.Ordinal);
    private LogHoldSample? _latest;

    /// <summary>The newest sample (null: none yet).</summary>
    public LogHoldSample? Latest => Volatile.Read(ref _latest);

    private DateTimeOffset _healthAt = DateTimeOffset.MinValue;

    /// <summary>Whether the log's health line is due, at most once per <paramref name="every"/> in the process whichever run asks (a run that starts over
    /// every few seconds would write it at every start); if so, it counts as written now.</summary>
    public bool HealthDue(DateTimeOffset now, TimeSpan every)
    {
        lock (_gate)
        {
            if (now - _healthAt < every) return false;
            _healthAt = now;
            return true;
        }
    }

    public static string Reason(int logReuseWait) => logReuseWait switch { 6 => "replication", 2 => "log_backup", 4 => "active_transaction", 0 => "nothing", _ => "other" };

    /// <summary>
    /// The log of every online CDC-enabled user database, in one statement of master (what the hold check has always asked, with more columns). Database
    /// snapshots are left out: they are online and have no log of their own (no sizes), and one of them anywhere on the instance must not fail the statement
    /// for all (it did). Nor does a row without sizes for any other reason: it is skipped.
    /// </summary>
    public static async Task<List<LogStats>> QueryAsync(SqlConnection conn, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(conn);
        await using var cmd = new SqlCommand("""
            SELECT d.database_id, d.name, d.log_reuse_wait, d.is_cdc_enabled, s.recovery_model, s.active_log_size_mb, s.total_log_size_mb,
                   CASE WHEN s.log_backup_time > '19000101' THEN DATEDIFF_BIG(second, s.log_backup_time, SYSDATETIME()) END, s.log_min_lsn
            FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
            WHERE d.state = 0 AND d.database_id > 4 AND d.source_database_id IS NULL AND d.is_cdc_enabled = 1
            """, conn) { CommandTimeout = 60 };
        var rows = new List<LogStats>();
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            if (r.IsDBNull(5) || r.IsDBNull(6)) continue; // no log of its own to speak of
            rows.Add(new LogStats(r.GetInt32(0), r.GetString(1), r.GetByte(2), r.GetBoolean(3), r.IsDBNull(4) ? "" : r.GetString(4), r.GetDouble(5), r.GetDouble(6),
                r.IsDBNull(7) ? null : r.GetInt64(7), r.IsDBNull(8) ? null : Lsn.Parse(r.GetString(8))));
        }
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
        // (one that never had a backup needs none: in FULL recovery its log is truncated at checkpoints until its first full backup)
        var oldest = mine.Where(r => r.Recovery is "FULL" or "BULK_LOGGED" && r.BackupAgeSeconds is not null).MaxBy(r => r.BackupAgeSeconds);
        LogHoldSample sample;
        lock (_gate)
        {
            // held, by sampling: from the first sample that saw it over the limit, as long as no more than MissesForgiven samples in a row did not
            var over = mine.Where(r => r.Wait == 6 && r.ActiveMb > maxHeldLogMb).Select(r => r.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var (name, held) in _heldSince.ToList())
            {
                if (over.Contains(name)) _heldSince[name] = (held.Since, 0);
                else if (held.Misses >= MissesForgiven) _heldSince.Remove(name);
                else _heldSince[name] = (held.Since, held.Misses + 1);
            }
            foreach (var name in over) _heldSince.TryAdd(name, (now, 0));
            var longest = _heldSince.Count == 0 ? ((string Name, DateTimeOffset Since)?)null : _heldSince.Select(h => (h.Key, h.Value.Since)).MinBy(h => h.Since);
            sample = new LogHoldSample(now, mine.Count, byWait, replication.Sum(r => r.ActiveMb), most?.Name, most?.ActiveMb ?? 0, fullest?.Name, fullest is null ? 0 : fullest.ActiveMb / fullest.TotalMb,
                oldest?.Name, oldest?.BackupAgeSeconds ?? 0, longest?.Name, longest is { } l ? now - l.Since : TimeSpan.Zero, _heldSince.Count);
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
