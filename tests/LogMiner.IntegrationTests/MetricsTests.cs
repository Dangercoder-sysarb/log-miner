using LogMiner.Hosting;
using LogMiner.Service;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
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

    private sealed class Lifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() { }
    }

    /// <summary>The source metrics of the SQL Server source, as it reports them.</summary>
    private static List<SourceMetric> SqlServerMetrics() =>
    [
        new("databases_not_opened", MetricType.Gauge, "included databases that cannot be opened and are not captured", 1, MetricPlace.Streams),
        new("databases_with_untracked_tables", MetricType.Gauge, "captured databases with tables that are not CDC-enabled", 1, MetricPlace.Streams),
        new("foreign_releases", MetricType.Gauge, "databases whose log somebody else releases", 0, MetricPlace.Publishing),
        new("release_blocked", MetricType.Gauge, "1 while no log is released because the destination does not have what it acknowledged", 0, MetricPlace.Publishing),
        new("doorbell_pushing", MetricType.Gauge, "1 while SQL Server pushes log flushes (0: polling, higher latency)", 1),
        new("doorbell_flushes_total", MetricType.Counter, "pushed log flushes", 42),
        new("doorbell_found_by_audit_total", MetricType.Counter, "log writes the audit found before the push", 3),
        new("early_reads_total", MetricType.Counter, "reads repeated because a pushed block was not on disk yet", 9),
    ];

    /// <summary>Three databases (one faulted, one that published nothing yet), heartbeats with failures, a healthy sink with messages in flight.</summary>
    private static SourceStatus Busy() => new(
        [
            new StreamStatus("tenant_a", StreamState.Running, EventsPublished: 7, LastPublishedAt: T, Gaps: 1, OpenTransactions: 2, HeartbeatsSent: 5, HeartbeatFailures: 1,
                LastHeartbeatAt: T.AddSeconds(1.25)),
            new StreamStatus("tenant_b", StreamState.Faulted, "IOException: boom", T.AddSeconds(30), EventsPublished: 3, LastPublishedAt: T.AddMinutes(-1), HeartbeatsSent: 2,
                LastHeartbeatAt: T.AddMinutes(-4), HeartbeatStale: true),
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
        # HELP logminer_databases_not_opened included databases that cannot be opened and are not captured
        # TYPE logminer_databases_not_opened gauge
        logminer_databases_not_opened 1
        # HELP logminer_databases_with_untracked_tables captured databases with tables that are not CDC-enabled
        # TYPE logminer_databases_with_untracked_tables gauge
        logminer_databases_with_untracked_tables 1
        # HELP logminer_events_published_total events acknowledged by the destination since this run began
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 10
        # HELP logminer_gaps_total gaps recorded since this run began (see logminer.dbo.gaps)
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
        # HELP logminer_heartbeats_total heartbeats the destination acknowledged since this run began (none of them is an event)
        # TYPE logminer_heartbeats_total counter
        logminer_heartbeats_total 7
        # HELP logminer_heartbeat_failures_total heartbeats that failed since this run began (the data is not affected)
        # TYPE logminer_heartbeat_failures_total counter
        logminer_heartbeat_failures_total 1
        # HELP logminer_heartbeat_last_success_timestamp_seconds when the newest heartbeat was acknowledged (0: none yet)
        # TYPE logminer_heartbeat_last_success_timestamp_seconds gauge
        logminer_heartbeat_last_success_timestamp_seconds 1796552101.5
        # HELP logminer_heartbeat_stale_databases databases without a heartbeat for three intervals: stuck, faulted or not caught up
        # TYPE logminer_heartbeat_stale_databases gauge
        logminer_heartbeat_stale_databases 1
        # HELP logminer_heartbeat_action_failures_total runs of the heartbeat action query that failed since this run began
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

        """;

    [Fact]
    public void Active_with_everything()
    {
        Assert.Equal(Lf(ActiveBusy), Render(Phase.Active, new FixedSource(Busy()), new FixedSink(new SinkHealth("nats-jetstream", true, 4))));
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
        # HELP logminer_events_published_total events acknowledged by the destination since this run began
        # TYPE logminer_events_published_total counter
        logminer_events_published_total 0
        # HELP logminer_gaps_total gaps recorded since this run began (see logminer.dbo.gaps)
        # TYPE logminer_gaps_total counter
        logminer_gaps_total 0
        # HELP logminer_open_transactions transactions read and not yet committed
        # TYPE logminer_open_transactions gauge
        logminer_open_transactions 0
        # HELP logminer_heartbeat_action_failures_total runs of the heartbeat action query that failed since this run began
        # TYPE logminer_heartbeat_action_failures_total counter
        logminer_heartbeat_action_failures_total 0
        # HELP logminer_sink_healthy 1 while the destination is connected
        # TYPE logminer_sink_healthy gauge
        logminer_sink_healthy 0
        # HELP logminer_sink_pending_messages messages sent and not acknowledged
        # TYPE logminer_sink_pending_messages gauge
        logminer_sink_pending_messages 0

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

        """;

    [Fact]
    public void Standby_waiting_for_the_lease()
    {
        Assert.Equal(Lf(Standby), Render(Phase.Standby, new FixedSource(new SourceStatus([], [])), new FixedSink(new SinkHealth("nats-jetstream", false))));
    }

    /// <summary>Raw string literals take the file's line endings; /metrics has '\n'.</summary>
    private static string Lf(string text) => text.Replace("\r\n", "\n", StringComparison.Ordinal);

    private enum Phase { Starting, Standby, Active, Retrying, Stopped }

    /// <summary>What CaptureWorker serves for this phase, source and sink.</summary>
    private static string Render(Phase phase, ISource source, ISink sink)
    {
        var worker = new CaptureWorker(Options.Create(new LogMinerSettings()), new ConfigurationBuilder().Build(), [], [], NullLoggerFactory.Instance, new Lifetime(),
            NullLogger<CaptureWorker>.Instance);
        var type = typeof(CaptureWorker);
        const System.Reflection.BindingFlags Private = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        var phaseField = type.GetField("_phase", Private)!;
        phaseField.SetValue(worker, Enum.ToObject(phaseField.FieldType, (int)phase));
        type.GetField("_source", Private)!.SetValue(worker, source);
        type.GetField("_sink", Private)!.SetValue(worker, sink);
        return (string)type.GetMethod("Metrics", Private)!.Invoke(worker, null)!;
    }
}
