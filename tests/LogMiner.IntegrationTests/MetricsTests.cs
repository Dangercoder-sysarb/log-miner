using System.Diagnostics.Metrics;
using LogMiner.Hosting;
using LogMiner.Service;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// /metrics for fixed states, as literal text: names, types, help texts and label sets are what dashboards and alerts are written against. No SQL
/// Server, no NATS.
/// </summary>
public sealed class MetricsTests
{
    private static readonly DateTimeOffset T = new(2026, 12, 6, 10, 15, 0, 250, TimeSpan.Zero);

    /// <summary>A source whose status is what it is given.</summary>
    private sealed class FixedSource(SourceStatus status) : ISource
    {
        public SourceStatus Status { get; set; } = status;
        public Task<int?> StartAsync(ISink sink, ISourceHost host, CancellationToken ct) => Task.FromResult<int?>(null);
        public Task CheckAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync() => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FixedSink(SinkHealth health) : ISink
    {
        public string Name => health.Sink;
        public SinkHealth Health => health;
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => ValueTask.FromResult(Task.CompletedTask);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>The log as a sample of the SQL Server source has it: three databases, two held by REPLICATION, one waiting for a log backup.</summary>
    private static LogHoldSample Log() => new(T, 3, new Dictionary<string, int> { ["replication"] = 2, ["log_backup"] = 1, ["active_transaction"] = 0, ["other"] = 0, ["nothing"] = 0 },
        96.5, "tenant_a", 80, "tenant_b", 0.625, "tenant_b", 7200, "tenant_a", TimeSpan.FromMinutes(25), 2);

    /// <summary>The SQL Server source's metrics of a run, by its own code: the engine's numbers.</summary>
    private static List<SourceMetric> SqlServerMetrics() =>
        SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(1, 1, 0, false, true, 42, 3, 9, TimeSpan.FromSeconds(12.5), T.AddHours(-1), TimeSpan.FromSeconds(4.5), NotCompared: 2,
            InAvailabilityGroup: 1, LoadChunksReadAgain: 6, LoadChunksReadLocked: 2));

    /// <summary>The SQL Server source's numbers of no run (its provider's): the log.</summary>
    private static List<SourceMetric> LogMetrics() => SqlServerSource.LogMetrics(Log());

    /// <summary>Three databases (one faulted, one that published nothing yet), heartbeats with failures, a healthy sink with messages in flight.</summary>
    private static SourceStatus Busy() => new(
        [
            new StreamStatus("tenant_a", StreamState.Running, EventsPublished: 7, LastPublishedAt: T, Gaps: 1, OpenTransactions: 2, HeartbeatsSent: 5, HeartbeatFailures: 1,
                LastHeartbeatAt: T.AddSeconds(1.25), PublishLag: TimeSpan.FromSeconds(0.75), PublishLagAt: DateTimeOffset.UtcNow),
            // its newest batch is too old to count for the publish lag
            new StreamStatus("tenant_b", StreamState.Faulted, "IOException: boom", T.AddSeconds(30), EventsPublished: 3, LastPublishedAt: T.AddMinutes(-1), HeartbeatsSent: 2,
                LastHeartbeatAt: T.AddMinutes(-4), HeartbeatStale: true, PublishLag: TimeSpan.FromSeconds(99), PublishLagAt: DateTimeOffset.UtcNow - LogMinerMetrics.Recently - TimeSpan.FromSeconds(1)),
            new StreamStatus("tenant_c", StreamState.Idle),
        ],
        SqlServerMetrics(),
        new HeartbeatStatus(TimeSpan.FromSeconds(60), 30, 2, "tenant_b: timeout", T));

    private const string ActiveBusy = """
        # HELP logminer_active 1 while this instance holds the lease and captures
        # TYPE logminer_active gauge
        logminer_active 1
        # HELP logminer_standby 1 while this instance waits for the lease
        # TYPE logminer_standby gauge
        logminer_standby 0
        # HELP logminer_databases captured databases
        # TYPE logminer_databases gauge
        logminer_databases 3
        # HELP logminer_databases_faulted captured databases whose stream has failed and is tried again
        # TYPE logminer_databases_faulted gauge
        logminer_databases_faulted 1
        # HELP logminer_databases_not_opened included databases that cannot be opened or taken over and are not captured
        # TYPE logminer_databases_not_opened gauge
        logminer_databases_not_opened 1
        # HELP logminer_databases_not_compared captured databases the destination said nothing comparable of at their take-over: a whole-server restore is noticed for them from the log alone (or, on a destination that removes messages by itself, a loss of the destination's is not noticed)
        # TYPE logminer_databases_not_compared gauge
        logminer_databases_not_compared 2
        # HELP logminer_databases_in_availability_group databases logminer captures, should capture or keeps its state in that are in an availability group at the last check (every few minutes), which logminer does not support yet
        # TYPE logminer_databases_in_availability_group gauge
        logminer_databases_in_availability_group 1
        # HELP logminer_databases_with_untracked_tables captured databases with tables that are not CDC-enabled
        # TYPE logminer_databases_with_untracked_tables gauge
        logminer_databases_with_untracked_tables 1
        # HELP logminer_events_published_total events acknowledged by the destination since the process started
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 10
        # HELP logminer_gaps_total gaps recorded since the process started (see logminer.dbo.gaps)
        # TYPE logminer_gaps_total counter
        logminer_gaps_total 1
        # HELP logminer_open_transactions transactions read and not yet committed
        # TYPE logminer_open_transactions gauge
        logminer_open_transactions 2
        # HELP logminer_foreign_releases databases whose log somebody else releases
        # TYPE logminer_foreign_releases gauge
        logminer_foreign_releases 0
        # HELP logminer_release_blocked 1 while no log is released because the destination does not have what it acknowledged
        # TYPE logminer_release_blocked gauge
        logminer_release_blocked 0
        # HELP logminer_last_published_timestamp_seconds when the newest event was acknowledged
        # TYPE logminer_last_published_timestamp_seconds gauge
        logminer_last_published_timestamp_seconds 1796552100.25
        # HELP logminer_heartbeats_total heartbeats the destination acknowledged since the process started (none of them is an event)
        # TYPE logminer_heartbeats_total counter
        logminer_heartbeats_total 7
        # HELP logminer_heartbeat_failures_total heartbeats that failed since the process started (the data is not affected)
        # TYPE logminer_heartbeat_failures_total counter
        logminer_heartbeat_failures_total 1
        # HELP logminer_heartbeat_last_success_timestamp_seconds when the newest heartbeat was acknowledged (0: none yet)
        # TYPE logminer_heartbeat_last_success_timestamp_seconds gauge
        logminer_heartbeat_last_success_timestamp_seconds 1796552101.5
        # HELP logminer_heartbeat_stale_databases databases without a heartbeat for three intervals: stuck, faulted or not caught up
        # TYPE logminer_heartbeat_stale_databases gauge
        logminer_heartbeat_stale_databases 1
        # HELP logminer_heartbeat_action_failures_total runs of the heartbeat action query that failed since the process started
        # TYPE logminer_heartbeat_action_failures_total counter
        logminer_heartbeat_action_failures_total 2
        # HELP logminer_sink_healthy 1 while the destination is connected
        # TYPE logminer_sink_healthy gauge
        logminer_sink_healthy 1
        # HELP logminer_sink_pending_messages messages sent and not acknowledged
        # TYPE logminer_sink_pending_messages gauge
        logminer_sink_pending_messages 4
        # HELP logminer_doorbell_pushing 1 while SQL Server pushes log flushes (0: polling, higher latency)
        # TYPE logminer_doorbell_pushing gauge
        logminer_doorbell_pushing 1
        # HELP logminer_doorbell_flushes_total pushed log flushes
        # TYPE logminer_doorbell_flushes_total counter
        logminer_doorbell_flushes_total 42
        # HELP logminer_doorbell_found_by_audit_total log writes the audit found before the push
        # TYPE logminer_doorbell_found_by_audit_total counter
        logminer_doorbell_found_by_audit_total 3
        # HELP logminer_early_reads_total reads repeated because a pushed block was not on disk yet
        # TYPE logminer_early_reads_total counter
        logminer_early_reads_total 9
        # HELP logminer_load_chunks_read_again_total chunks of historical loads read again: a transaction committed while the chunk was read brought a row onto a key and took one away, or changed a row whose key is not known
        # TYPE logminer_load_chunks_read_again_total counter
        logminer_load_chunks_read_again_total 6
        # HELP logminer_load_chunks_read_locked_total chunks of historical loads read under a shared lock on their table after readings discarded in a row: the table's writers waited for that reading
        # TYPE logminer_load_chunks_read_locked_total counter
        logminer_load_chunks_read_locked_total 2
        # HELP logminer_release_lag_max_seconds the longest a saved position the miner made releasable has waited to be released (normally up to two release intervals)
        # TYPE logminer_release_lag_max_seconds gauge
        logminer_release_lag_max_seconds 12.5
        # HELP logminer_lease_acquired_timestamp_seconds when this instance acquired the lease
        # TYPE logminer_lease_acquired_timestamp_seconds gauge
        logminer_lease_acquired_timestamp_seconds 1796548500.25
        # HELP logminer_stream_wait_max_seconds the longest a database's read and publish has not come back: a destination or a server that does not answer (0: none under way)
        # TYPE logminer_stream_wait_max_seconds gauge
        logminer_stream_wait_max_seconds 4.5
        # HELP logminer_log_replication_held_bytes active log of the included databases whose log waits on REPLICATION, together (the bookmark makes that the usual reason; the size tells)
        # TYPE logminer_log_replication_held_bytes gauge
        logminer_log_replication_held_bytes 101187584
        # HELP logminer_log_replication_held_max_bytes the most active log one included database has while its log waits on REPLICATION
        # TYPE logminer_log_replication_held_max_bytes gauge
        logminer_log_replication_held_max_bytes 83886080
        # HELP logminer_log_wait_databases included databases by what their log waits on to be truncated (sys.databases.log_reuse_wait)
        # TYPE logminer_log_wait_databases gauge
        logminer_log_wait_databases{reason="replication"} 2
        logminer_log_wait_databases{reason="log_backup"} 1
        logminer_log_wait_databases{reason="active_transaction"} 0
        logminer_log_wait_databases{reason="other"} 0
        logminer_log_wait_databases{reason="nothing"} 0
        # HELP logminer_log_used_max_ratio the largest part of its log files an included database's active log fills (of their size now, not of what they may grow to)
        # TYPE logminer_log_used_max_ratio gauge
        logminer_log_used_max_ratio 0.625
        # HELP logminer_log_backup_age_max_seconds since the oldest last log backup of an included database in FULL or BULK_LOGGED recovery (a full backup counts; one that never had a backup needs none)
        # TYPE logminer_log_backup_age_max_seconds gauge
        logminer_log_backup_age_max_seconds 7200
        # HELP logminer_log_held_over_limit_max_seconds the longest an included database has held more than MaxHeldLogMb of active log waiting on REPLICATION, sampled without a break
        # TYPE logminer_log_held_over_limit_max_seconds gauge
        logminer_log_held_over_limit_max_seconds 1500
        # HELP logminer_log_held_over_limit_databases included databases that hold more than MaxHeldLogMb of active log waiting on REPLICATION, as the age counts them
        # TYPE logminer_log_held_over_limit_databases gauge
        logminer_log_held_over_limit_databases 2
        # HELP logminer_runs_failed_total runs that ended with an error and were started again
        # TYPE logminer_runs_failed_total counter
        logminer_runs_failed_total 0
        # HELP logminer_publish_lag_max_seconds the largest publish lag of the databases' newest batches acknowledged in the last 5 minutes: acknowledged minus committed (the server's clock against this host's)
        # TYPE logminer_publish_lag_max_seconds gauge
        logminer_publish_lag_max_seconds 0.75

        """;

    [Fact]
    public void Active_with_everything()
    {
        Assert.Equal(Lf(ActiveBusy), Render(Phase.Active, new FixedSource(Busy()), new FixedSink(new SinkHealth("nats-jetstream", true, 4)), LogMetrics()));
    }

    private const string ActiveQuiet = """
        # HELP logminer_active 1 while this instance holds the lease and captures
        # TYPE logminer_active gauge
        logminer_active 1
        # HELP logminer_standby 1 while this instance waits for the lease
        # TYPE logminer_standby gauge
        logminer_standby 0
        # HELP logminer_databases captured databases
        # TYPE logminer_databases gauge
        logminer_databases 0
        # HELP logminer_databases_faulted captured databases whose stream has failed and is tried again
        # TYPE logminer_databases_faulted gauge
        logminer_databases_faulted 0
        # HELP logminer_events_published_total events acknowledged by the destination since the process started
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 0
        # HELP logminer_gaps_total gaps recorded since the process started (see logminer.dbo.gaps)
        # TYPE logminer_gaps_total counter
        logminer_gaps_total 0
        # HELP logminer_open_transactions transactions read and not yet committed
        # TYPE logminer_open_transactions gauge
        logminer_open_transactions 0
        # HELP logminer_heartbeat_action_failures_total runs of the heartbeat action query that failed since the process started
        # TYPE logminer_heartbeat_action_failures_total counter
        logminer_heartbeat_action_failures_total 0
        # HELP logminer_sink_healthy 1 while the destination is connected
        # TYPE logminer_sink_healthy gauge
        logminer_sink_healthy 0
        # HELP logminer_sink_pending_messages messages sent and not acknowledged
        # TYPE logminer_sink_pending_messages gauge
        logminer_sink_pending_messages 0
        # HELP logminer_runs_failed_total runs that ended with an error and were started again
        # TYPE logminer_runs_failed_total counter
        logminer_runs_failed_total 0
        # HELP logminer_publish_lag_max_seconds the largest publish lag of the databases' newest batches acknowledged in the last 5 minutes: acknowledged minus committed (the server's clock against this host's)
        # TYPE logminer_publish_lag_max_seconds gauge
        logminer_publish_lag_max_seconds 0

        """;

    /// <summary>No stream yet (no time of a newest event), heartbeats that only run the action query (spooled acknowledgements), the destination not
    /// connected.</summary>
    [Fact]
    public void Active_without_a_stream()
    {
        var status = new SourceStatus([], [], new HeartbeatStatus(TimeSpan.Zero, 3, 0));
        Assert.Equal(Lf(ActiveQuiet), Render(Phase.Active, new FixedSource(status), new FixedSink(new SinkHealth("nats-jetstream", false))));
    }

    private const string Standby = """
        # HELP logminer_active 1 while this instance holds the lease and captures
        # TYPE logminer_active gauge
        logminer_active 0
        # HELP logminer_standby 1 while this instance waits for the lease
        # TYPE logminer_standby gauge
        logminer_standby 1
        # HELP logminer_events_published_total events acknowledged by the destination since the process started
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 0
        # HELP logminer_gaps_total gaps recorded since the process started (see logminer.dbo.gaps)
        # TYPE logminer_gaps_total counter
        logminer_gaps_total 0
        # HELP logminer_runs_failed_total runs that ended with an error and were started again
        # TYPE logminer_runs_failed_total counter
        logminer_runs_failed_total 0

        """;

    [Fact]
    public void Standby_waiting_for_the_lease()
    {
        Assert.Equal(Lf(Standby), Render(Phase.Standby, new FixedSource(new SourceStatus([], [])), new FixedSink(new SinkHealth("nats-jetstream", false))));
    }

    private const string SqlServerStandby = """
        # HELP logminer_active 1 while this instance holds the lease and captures
        # TYPE logminer_active gauge
        logminer_active 0
        # HELP logminer_standby 1 while this instance waits for the lease
        # TYPE logminer_standby gauge
        logminer_standby 1
        # HELP logminer_events_published_total events acknowledged by the destination since the process started
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 0
        # HELP logminer_gaps_total gaps recorded since the process started (see logminer.dbo.gaps)
        # TYPE logminer_gaps_total counter
        logminer_gaps_total 0
        # HELP logminer_log_replication_held_bytes active log of the included databases whose log waits on REPLICATION, together (the bookmark makes that the usual reason; the size tells)
        # TYPE logminer_log_replication_held_bytes gauge
        logminer_log_replication_held_bytes 101187584
        # HELP logminer_log_replication_held_max_bytes the most active log one included database has while its log waits on REPLICATION
        # TYPE logminer_log_replication_held_max_bytes gauge
        logminer_log_replication_held_max_bytes 83886080
        # HELP logminer_log_wait_databases included databases by what their log waits on to be truncated (sys.databases.log_reuse_wait)
        # TYPE logminer_log_wait_databases gauge
        logminer_log_wait_databases{reason="replication"} 2
        logminer_log_wait_databases{reason="log_backup"} 1
        logminer_log_wait_databases{reason="active_transaction"} 0
        logminer_log_wait_databases{reason="other"} 0
        logminer_log_wait_databases{reason="nothing"} 0
        # HELP logminer_log_used_max_ratio the largest part of its log files an included database's active log fills (of their size now, not of what they may grow to)
        # TYPE logminer_log_used_max_ratio gauge
        logminer_log_used_max_ratio 0.625
        # HELP logminer_log_backup_age_max_seconds since the oldest last log backup of an included database in FULL or BULK_LOGGED recovery (a full backup counts; one that never had a backup needs none)
        # TYPE logminer_log_backup_age_max_seconds gauge
        logminer_log_backup_age_max_seconds 7200
        # HELP logminer_log_held_over_limit_max_seconds the longest an included database has held more than MaxHeldLogMb of active log waiting on REPLICATION, sampled without a break
        # TYPE logminer_log_held_over_limit_max_seconds gauge
        logminer_log_held_over_limit_max_seconds 1500
        # HELP logminer_log_held_over_limit_databases included databases that hold more than MaxHeldLogMb of active log waiting on REPLICATION, as the age counts them
        # TYPE logminer_log_held_over_limit_databases gauge
        logminer_log_held_over_limit_databases 2
        # HELP logminer_runs_failed_total runs that ended with an error and were started again
        # TYPE logminer_runs_failed_total counter
        logminer_runs_failed_total 0

        """;

    /// <summary>The SQL Server source's standby says what the log looks like (it samples it while it waits for the lease), and nothing of the engine.</summary>
    [Fact]
    public void The_SQL_Server_source_waiting_for_the_lease()
    {
        Assert.Equal(Lf(SqlServerStandby), Render(Phase.Standby, new FixedSource(SourceStatus.None), new FixedSink(new SinkHealth("nats-jetstream", false)), LogMetrics()));
    }

    /// <summary>A run that starts over (Retrying), or the pause between two runs, when there is no source to ask: the log is served all the same (the provider's
    /// numbers), when it may grow most.</summary>
    [Fact]
    public void The_log_while_a_run_starts_over()
    {
        var expected = Lf(SqlServerStandby).Replace("logminer_standby 1\n", "logminer_standby 0\n", StringComparison.Ordinal);
        Assert.Equal(expected, Render(Phase.Retrying, null, null, LogMetrics()));
        Assert.Equal(expected, Render(Phase.Starting, new FixedSource(SourceStatus.None), new FixedSink(new SinkHealth("nats-jetstream", false)), LogMetrics()));
    }

    /// <summary>
    /// What OTLP exports is what a MeterListener of the meter collects: every instrument, of its kind, with its unit and description, and the measurements
    /// /metrics prints (the label sets too). The publish lag histogram is recorded by a batch, not observed.
    /// </summary>
    [Fact]
    public void Every_instrument_is_collected_through_a_MeterListener()
    {
        var (services, metrics) = NewMetrics();
        using var container = services;
        metrics.Phase = WorkerPhase.Active;
        metrics.Serve(LogMetrics);
        metrics.Observe(new FixedSource(Busy()), new FixedSink(new SinkHealth("nats-jetstream", true, 4)));
        _ = metrics.Prometheus(); // the source's instruments are made when they are first seen
        var seen = new List<(Instrument Instrument, double Value, KeyValuePair<string, object?>[] Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (ReferenceEquals(i.Meter, metrics.Meter)) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<double>((i, v, tags, _) => { lock (seen) seen.Add((i, v, tags.ToArray())); });
        listener.Start();
        listener.RecordObservableInstruments();
        metrics.Published(TimeSpan.FromMilliseconds(20));

        Assert.Equal(("LogMiner", LogMinerMetrics.Version), (metrics.Meter.Name, metrics.Meter.Version));
        var expected = new (string Name, string Kind, string? Unit)[]
        {
            ("logminer_active", "gauge", null), ("logminer_standby", "gauge", null), ("logminer_databases", "gauge", "{database}"), ("logminer_databases_faulted", "gauge", "{database}"),
            ("logminer_databases_not_opened", "gauge", "{database}"), ("logminer_databases_not_compared", "gauge", "{database}"),
            ("logminer_databases_in_availability_group", "gauge", "{database}"),
            ("logminer_databases_with_untracked_tables", "gauge", "{database}"), ("logminer_events_published_total", "counter", "{event}"),
            ("logminer_gaps_total", "counter", "{gap}"), ("logminer_open_transactions", "gauge", "{transaction}"), ("logminer_foreign_releases", "gauge", "{database}"),
            ("logminer_release_blocked", "gauge", null), ("logminer_last_published_timestamp_seconds", "gauge", "s"), ("logminer_heartbeats_total", "counter", "{heartbeat}"),
            ("logminer_heartbeat_failures_total", "counter", "{heartbeat}"), ("logminer_heartbeat_last_success_timestamp_seconds", "gauge", "s"),
            ("logminer_heartbeat_stale_databases", "gauge", "{database}"), ("logminer_heartbeat_action_failures_total", "counter", "{run}"), ("logminer_sink_healthy", "gauge", null),
            ("logminer_sink_pending_messages", "gauge", "{message}"), ("logminer_doorbell_pushing", "gauge", null), ("logminer_doorbell_flushes_total", "counter", "{flush}"),
            ("logminer_doorbell_found_by_audit_total", "counter", "{write}"), ("logminer_early_reads_total", "counter", "{read}"),
            ("logminer_load_chunks_read_again_total", "counter", "{chunk}"), ("logminer_load_chunks_read_locked_total", "counter", "{chunk}"), ("logminer_log_replication_held_bytes", "gauge", "By"),
            ("logminer_log_replication_held_max_bytes", "gauge", "By"), ("logminer_log_wait_databases", "gauge", "{database}"), ("logminer_log_used_max_ratio", "gauge", "1"),
            ("logminer_log_backup_age_max_seconds", "gauge", "s"), ("logminer_log_held_over_limit_max_seconds", "gauge", "s"), ("logminer_log_held_over_limit_databases", "gauge", "{database}"),
            ("logminer_release_lag_max_seconds", "gauge", "s"),
            ("logminer_lease_acquired_timestamp_seconds", "gauge", "s"), ("logminer_stream_wait_max_seconds", "gauge", "s"),
            ("logminer_runs_failed_total", "counter", "{run}"), ("logminer_publish_lag_max_seconds", "gauge", "s"),
            ("logminer_publish_lag_seconds", "histogram", "s"),
        };
        static string Kind(Instrument i) => i switch { ObservableCounter<double> => "counter", ObservableGauge<double> => "gauge", Histogram<double> => "histogram", _ => i.GetType().Name };
        var instruments = seen.Select(x => x.Instrument).Distinct().OrderBy(i => Array.FindIndex(expected, e => e.Name == i.Name)).ToList();
        Assert.Equal(expected, instruments.Select(i => (i.Name, Kind(i), i.Unit)).ToArray());
        Assert.All(instruments, i => Assert.False(string.IsNullOrWhiteSpace(i.Description), i.Name));
        // the description is the help text /metrics prints
        var text = metrics.Prometheus();
        Assert.All(instruments, i => Assert.Contains($"# HELP {i.Name} {i.Description}\n", text, StringComparison.Ordinal));
        Assert.Equal([("replication", 2.0), ("log_backup", 1.0), ("active_transaction", 0.0), ("other", 0.0), ("nothing", 0.0)],
            seen.Where(x => x.Instrument.Name == "logminer_log_wait_databases").Select(x => (Assert.Single(x.Tags, t => t.Key == "reason").Value as string, x.Value)).ToArray());
        Assert.Equal(0.02, seen.Single(x => x.Instrument.Name == "logminer_publish_lag_seconds").Value, 6);
        Assert.Equal(10.0, seen.Single(x => x.Instrument.Name == "logminer_events_published_total").Value);
    }

    /// <summary>Nobody collects the histogram until /metrics is first asked (or OTLP exports): a batch records nothing until then. Then every batch
    /// lands in its bucket, and a lag below zero (a source's clock that runs ahead) in the first.</summary>
    [Fact]
    public void The_histogram_costs_nothing_until_somebody_collects_it()
    {
        var (services, metrics) = NewMetrics();
        using var container = services;
        Assert.False(metrics.PublishLagCollected);
        metrics.Published(TimeSpan.FromSeconds(1));
        Assert.DoesNotContain("logminer_publish_lag_seconds", metrics.Prometheus(), StringComparison.Ordinal); // listening from now on, nothing recorded before
        Assert.True(metrics.PublishLagCollected);
        metrics.Published(TimeSpan.FromSeconds(-2));
        metrics.Published(TimeSpan.FromSeconds(0.2));
        metrics.Published(TimeSpan.FromSeconds(45));
        Assert.Contains(Lf("""
            # HELP logminer_publish_lag_seconds publish lag of every acknowledged batch of changes: acknowledged minus the commit of its newest change
            # TYPE logminer_publish_lag_seconds histogram
            logminer_publish_lag_seconds_bucket{le="0.005"} 1
            logminer_publish_lag_seconds_bucket{le="0.01"} 1
            logminer_publish_lag_seconds_bucket{le="0.025"} 1
            logminer_publish_lag_seconds_bucket{le="0.05"} 1
            logminer_publish_lag_seconds_bucket{le="0.1"} 1
            logminer_publish_lag_seconds_bucket{le="0.25"} 2
            logminer_publish_lag_seconds_bucket{le="0.5"} 2
            logminer_publish_lag_seconds_bucket{le="1"} 2
            logminer_publish_lag_seconds_bucket{le="2.5"} 2
            logminer_publish_lag_seconds_bucket{le="5"} 2
            logminer_publish_lag_seconds_bucket{le="10"} 2
            logminer_publish_lag_seconds_bucket{le="30"} 2
            logminer_publish_lag_seconds_bucket{le="60"} 3
            logminer_publish_lag_seconds_bucket{le="300"} 3
            logminer_publish_lag_seconds_bucket{le="1800"} 3
            logminer_publish_lag_seconds_bucket{le="+Inf"} 3
            logminer_publish_lag_seconds_sum 45.2
            logminer_publish_lag_seconds_count 3

            """), metrics.Prometheus(), StringComparison.Ordinal);
    }

    /// <summary>Push off by setting (Signal:Push=false): no doorbell_pushing, which would stand at 0 and keep the polling alert firing. With push on, 0 says
    /// that it does not work.</summary>
    [Fact]
    public void Without_push_by_setting_there_is_no_doorbell_gauge()
    {
        var off = SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(0, 0, 0, false, null, 0, 0, 0, null, null));
        Assert.DoesNotContain(off, m => m.Name == "doorbell_pushing");
        var failing = SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(0, 0, 0, false, false, 0, 0, 0, null, null));
        Assert.Equal(0, Assert.Single(failing, m => m.Name == "doorbell_pushing").Value);
    }

    /// <summary>A database that published nothing yet: the time of the newest event is 0, as for heartbeats (it used to be 0001-01-01, -62135596800).</summary>
    [Fact]
    public void Nothing_published_yet_is_time_zero()
    {
        var status = new SourceStatus([new StreamStatus("tenant_c", StreamState.Idle)], []);
        var text = Render(Phase.Active, new FixedSource(status), new FixedSink(new SinkHealth("nats-jetstream", true)));
        Assert.Contains("\nlogminer_last_published_timestamp_seconds 0\n", text, StringComparison.Ordinal);
    }

    /// <summary>
    /// A source counts from zero in every run, and a stream that ends takes its numbers with it; the counters count for the life of the process. Between
    /// runs they stay, as do the times of the newest event and heartbeat.
    /// </summary>
    [Fact]
    public void Counters_count_for_the_life_of_the_process()
    {
        var (services, metrics) = NewMetrics();
        using var container = services;
        var beats = new HeartbeatStatus(TimeSpan.FromSeconds(60), 4, 1);
        var first = new FixedSource(new SourceStatus([new StreamStatus("tenant_a", StreamState.Idle, EventsPublished: 6, LastPublishedAt: T, LastHeartbeatAt: T)],
            [new("doorbell_flushes_total", MetricType.Counter, "pushed log flushes", 42)], beats, new StreamTotals(10, 1, 5, 1)));
        metrics.Phase = WorkerPhase.Active;
        metrics.Observe(first, new FixedSink(new SinkHealth("nats-jetstream", true)));
        var text = metrics.Prometheus();
        Assert.Equal((10.0, 1.0, 5.0, 1.0, 1.0, 42.0), Six(text));

        // the run ends: what it counted stays, also while no source runs; what only a run has to say is gone
        metrics.EndRun();
        metrics.Phase = WorkerPhase.Retrying;
        text = metrics.Prometheus();
        Assert.Equal((10.0, 1.0, 5.0, 1.0, 1.0, -1.0), Six(text));
        Assert.DoesNotContain("logminer_databases ", text, StringComparison.Ordinal);

        // the next run counts from zero; a stream that ends within it (no totals) does not take the count back
        var second = new FixedSource(new SourceStatus([new StreamStatus("tenant_a", StreamState.Idle, EventsPublished: 2), new StreamStatus("tenant_b", StreamState.Idle, EventsPublished: 1)],
            [new("doorbell_flushes_total", MetricType.Counter, "pushed log flushes", 5)], new HeartbeatStatus(TimeSpan.FromSeconds(60), 1, 0)));
        metrics.Observe(second, new FixedSink(new SinkHealth("nats-jetstream", true)));
        metrics.Phase = WorkerPhase.Active;
        Assert.Equal((13.0, 1.0, 5.0, 1.0, 1.0, 47.0), Six(metrics.Prometheus()));
        second.Status = second.Status with { Streams = [new StreamStatus("tenant_a", StreamState.Idle, EventsPublished: 2)] };
        text = metrics.Prometheus();
        Assert.Equal(13.0, MonitoringTests.Metric(text, "logminer_events_published_total"));
        // nothing published in this run yet: the newest event and heartbeat are still the first run's
        Assert.Equal(1796552100.25, MonitoringTests.Metric(text, "logminer_last_published_timestamp_seconds"));
        Assert.Equal(1796552100.25, MonitoringTests.Metric(text, "logminer_heartbeat_last_success_timestamp_seconds"));
    }

    /// <summary>Events, gaps, heartbeats, heartbeat failures, action failures, doorbell flushes (-1: not there).</summary>
    private static (double, double, double, double, double, double) Six(string text) =>
        (MonitoringTests.Metric(text, "logminer_events_published_total") ?? -1, MonitoringTests.Metric(text, "logminer_gaps_total") ?? -1, MonitoringTests.Metric(text, "logminer_heartbeats_total") ?? -1,
         MonitoringTests.Metric(text, "logminer_heartbeat_failures_total") ?? -1, MonitoringTests.Metric(text, "logminer_heartbeat_action_failures_total") ?? -1,
         MonitoringTests.Metric(text, "logminer_doorbell_flushes_total") ?? -1);

    /// <summary>Raw string literals take the file's line endings; /metrics has '\n'.</summary>
    private static string Lf(string text) => text.Replace("\r\n", "\n", StringComparison.Ordinal);

    private enum Phase { Starting, Standby, Active, Retrying, Stopped }

    /// <summary>The service's metrics in a container of their own (as a host has them).</summary>
    private static (ServiceProvider Services, LogMinerMetrics Metrics) NewMetrics()
    {
        var services = new ServiceCollection().AddMetrics().AddSingleton<LogMinerMetrics>().BuildServiceProvider();
        return (services, services.GetRequiredService<LogMinerMetrics>());
    }

    /// <summary>What /metrics says for this phase, source and sink (none: between two runs), and the source's numbers of no run.</summary>
    private static string Render(Phase phase, ISource? source, ISink? sink, IReadOnlyList<SourceMetric>? process = null)
    {
        var (services, metrics) = NewMetrics();
        using (services)
        {
            metrics.Phase = (WorkerPhase)(int)phase;
            if (process is not null) metrics.Serve(() => process);
            if (source is not null) metrics.Observe(source, sink!);
            return metrics.Prometheus();
        }
    }
}
