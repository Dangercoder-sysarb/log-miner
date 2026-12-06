using LogMiner.Capture;
using LogMiner.Sinks;

namespace LogMiner.SqlServer;

/// <summary>The SQL Server source's settings: the top of the configuration section "LogMiner", where they were before sources were pluggable
/// (LogMiner__ServerName, LogMiner__Sql__*, LogMiner__State__*, LogMiner__Signal__*, ...). The service's own settings are next to them.</summary>
public sealed class SqlServerSourceSettings
{
    /// <summary>Logical name of this SQL Server in events and subjects, and the name of its lease and positions: the same in every instance (pod) that
    /// captures it, and never changed. Defaults to the machine name on Windows; required elsewhere (a pod's host name differs from pod to pod).</summary>
    public string ServerName { get; set; } = OperatingSystem.IsWindows() ? Environment.MachineName : "";
    /// <summary>A whole SqlClient connection string to the instance (master); or <see cref="Sql"/>, not both. Neither: shared memory ("lpc:.") with
    /// the process's Windows account, the lowest-latency option on the database host (Windows only).</summary>
    public string? ConnectionString { get; set; }
    /// <summary>The connection to the instance in parts (host, login, TLS): what a container is given.</summary>
    public SqlSettings Sql { get; set; } = new();
    public CaptureScope Scope { get; set; } = CaptureScope.CdcTrackedTables;
    public StartPosition StartPosition { get; set; } = StartPosition.Auto;
    /// <summary>Database name patterns to capture ('*' and '?' wildcards); empty = every CDC-enabled database.</summary>
    public string[] Databases { get; set; } = [];
    public string[] ExcludeDatabases { get; set; } = [];
    public int Workers { get; set; } = 8;
    public int MaxRowsPerRead { get; set; } = 20_000;
    /// <summary>Row images of uncommitted transactions buffered per database; a transaction that needs more stops its database's stream.</summary>
    public int MaxBufferedMb { get; set; } = 1024;
    public int CheckpointIntervalMs { get; set; } = 1000;
    /// <remarks>Also how long SQL Server keeps a change after its checkpoint: longer than the sink may take to have an acknowledged event on disk
    /// (JetStream's sync_interval).</remarks>
    public int ReleaseIntervalMs { get; set; } = 10_000;
    public bool ReleaseLog { get; set; } = true;
    /// <summary>Verification of this SQL Server build in a scratch database, once per server version and miner build (see LogMiner.SqlServer.SelfTest).</summary>
    public SelfTestMode SelfTest { get; set; } = SelfTestMode.Require;
    /// <summary>What to do when captured changes may be missing (someone else released the log, the database was restored): load the database
    /// again, or just go on. Always recorded in logminer.dbo.gaps.</summary>
    public GapPolicy OnGap { get; set; } = GapPolicy.Resync;
    /// <summary>Log a database may hold for the newest captured transaction (kept unreleased as a bookmark) before that is released too. The
    /// worst case is this times the number of databases, if all of them are busy with tables that are not captured.</summary>
    public int MaxHeldLogMb { get; set; } = 64;
    /// <summary>How often the log of the included databases is sampled (who holds how much, how full it is: /metrics) and the bookmarks are checked (one that
    /// holds more than MaxHeldLogMb, somebody else releasing the log). The standby samples as often while it waits for the lease.</summary>
    public int HoldCheckIntervalSeconds { get; set; } = 60;
    /// <summary>The service's health line interval (the same setting): while the source does not capture (standby, starting), it writes the log's part of
    /// the health line itself, naming the worst databases, as often.</summary>
    public int HealthLogIntervalSeconds { get; set; } = 30;
    public int SweepIntervalSeconds { get; set; } = 30;
    public StateSettings State { get; set; } = new();
    public SignalSettings Signal { get; set; } = new();
    public RoutingSettings Routing { get; set; } = new();
    public HeartbeatSettings Heartbeat { get; set; } = new();
}

/// <summary>Heartbeats, as Debezium's: a message per database and interval that says how far its log was read, also when nothing of it changes.</summary>
public sealed class HeartbeatSettings
{
    /// <summary>A heartbeat per database at most this often, when its stream has caught up; 0: none (Debezium's heartbeat.interval.ms).</summary>
    public int IntervalSeconds { get; set; }
    /// <summary>Their subject; tokens {server} and {db}. Never the subject of a table: it has a different number of parts than Routing:DestinationTemplate.</summary>
    public string DestinationTemplate { get; set; } = "cdc.{server}.{db}._heartbeat";
    /// <summary>A statement run in every captured database once per interval (Debezium's heartbeat.action.query), e.g. an update of a CDC-enabled table, so
    /// that quiet databases have changes, too. Empty: none.</summary>
    public string ActionQuery { get; set; } = "";
    /// <summary>How long the statement may take in one database.</summary>
    public int ActionQueryTimeoutSeconds { get; set; } = 10;
}

public enum SelfTestMode
{
    /// <summary>Do not capture on a server build that was not verified.</summary>
    Require,
    /// <summary>Verify, report loudly, capture anyway.</summary>
    Warn,
    Off,
}

public enum StateStoreType
{
    /// <summary>Checkpoints in a small database on the captured instance; exclusive lease for active/standby HA (default).</summary>
    SqlServer,
    /// <summary>Checkpoints in a local file (host-local mode, pairs with a spool that acknowledges on its own fsync).</summary>
    File,
}

public sealed class StateSettings
{
    public StateStoreType Type { get; set; } = StateStoreType.SqlServer;
    /// <summary>State database on the captured instance (created by infra/sqlserver/setup-logminer-db.sql).</summary>
    public string Database { get; set; } = "logminer";
    public string File { get; set; } = Path.Combine(AppContext.BaseDirectory, "state", "checkpoints.lmc");
}

public sealed class SignalSettings
{
    /// <summary>Let SQL Server push log flushes through an extended-event session (needs ALTER ANY EVENT SESSION). Off, or while it does not
    /// work: poll.</summary>
    public bool Push { get; set; } = true;
    /// <summary>How often pushed events are collected (~55 µs of SQL Server CPU each time, whatever the number of databases).</summary>
    public int DispatchIntervalMs { get; set; } = 4;
    /// <summary>Name of the event session, server-wide (empty: logminer_doorbell_ and <see cref="SqlServerSourceSettings.ServerName"/>). Two miners on
    /// one instance must not share it: each would replace the other's.</summary>
    public string EventSession { get; set; } = "";
    /// <summary>While pushing: poll of every database's log writes that checks the push.</summary>
    public int AuditIntervalMs { get; set; } = 1000;
    /// <summary>While polling: every database's log writes (~2 µs of SQL Server CPU per log file per poll).</summary>
    public int FullPollIntervalMs { get; set; } = 100;
    /// <summary>While polling: databases that wrote within <see cref="HotWindowSeconds"/> (cheap: only their log files).</summary>
    public int HotPollIntervalMs { get; set; } = 5;
    public int HotWindowSeconds { get; set; } = 10;
}

public sealed class RoutingSettings
{
    public string DestinationTemplate { get; set; } = "cdc.{server}.{db}.{schema}.{table}";
    public PartitionKeyMode PartitionKey { get; set; } = PartitionKeyMode.Database;
}
