using LogMiner.Hosting;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LogMiner.Service;

/// <summary>Hosts a source (SQL Server unless LogMiner:Source:Type says otherwise): builds the sink chain from configuration, runs the source into it,
/// starts over after whatever ends a run, and serves the probes, the metrics and the health line.</summary>
public sealed class CaptureWorker(IOptions<LogMinerSettings> settings, IConfiguration configuration, IEnumerable<ISourceProvider> sources, IEnumerable<ISinkProvider> providers,
                                  ILoggerFactory loggers, IHostApplicationLifetime lifetime, ILogger<CaptureWorker> log) : BackgroundService, ISourceHost
{
    private enum Phase { Starting, Standby, Active, Retrying, Stopped }
    private volatile string _why = "starting";
    private volatile Phase _phase = Phase.Starting;
    private long _ticked = System.Diagnostics.Stopwatch.GetTimestamp();

    /// <summary>Why the process should be started again, or null. (Whatever ends a run, the process itself starts the next one; this is for a run that
    /// neither works nor ends.)</summary>
    internal string? Stuck => _phase == Phase.Active && System.Diagnostics.Stopwatch.GetElapsedTime(Interlocked.Read(ref _ticked)) is var silent && silent > TimeSpan.FromMinutes(2)
        ? $"the run has not been heard of for {silent.TotalSeconds:F0} s" : null;

    /// <summary>Why it neither captures nor waits to take over, or null.</summary>
    internal string? NotReady => _phase is Phase.Active or Phase.Standby ? Stuck : $"{_phase}: {_why}";

    /// <summary>Prometheus text: the phase, the streams (SQL Server's databases), what was published, the sink; the source's own numbers each in its
    /// place.</summary>
    internal string Metrics()
    {
        var text = new System.Text.StringBuilder();
        void Metric(string name, string type, string help, double value)
        {
            text.Append("# HELP logminer_").Append(name).Append(' ').Append(help).Append('\n').Append("# TYPE logminer_").Append(name).Append(' ').Append(type).Append('\n');
            text.Append("logminer_").Append(name).Append(' ').Append(value.ToString(System.Globalization.CultureInfo.InvariantCulture)).Append('\n');
        }
        var (source, sink) = (_source, _sink);
        Metric("active", "gauge", "1 while this instance holds the lease and captures", _phase == Phase.Active ? 1 : 0);
        Metric("standby", "gauge", "1 while this instance waits for the lease", _phase == Phase.Standby ? 1 : 0);
        if (_phase != Phase.Active || source is null) return text.ToString();
        var status = source.Status;
        var streams = status.Streams;
        void Source(MetricPlace place)
        {
            foreach (var m in status.Metrics.Where(m => m.Place == place)) Metric(m.Name, m.Type == MetricType.Counter ? "counter" : "gauge", m.Help, m.Value);
        }
        Metric("databases", "gauge", "captured databases", streams.Count);
        Metric("databases_faulted", "gauge", "captured databases whose stream has failed and is tried again", streams.Count(s => s.State == StreamState.Faulted));
        Source(MetricPlace.Streams);
        Metric("events_published_total", "counter", "events acknowledged by the destination since this run began", streams.Sum(s => s.EventsPublished));
        Metric("gaps_total", "counter", "gaps recorded since this run began (see logminer.dbo.gaps)", streams.Sum(s => s.Gaps));
        Metric("open_transactions", "gauge", "transactions read and not yet committed", streams.Sum(s => s.OpenTransactions));
        Source(MetricPlace.Publishing);
        // with nothing published yet the time is 0001-01-01, as it always was; without a stream there is no time
        if (streams.Count > 0) Metric("last_published_timestamp_seconds", "gauge", "when the newest event was acknowledged", (streams.Max(s => s.LastPublishedAt) ?? default).ToUnixTimeMilliseconds() / 1000.0);
        if (status.Heartbeats is { } beats) // only when the source sends them: with heartbeats off, /metrics is what it was
        {
            if (beats.Interval > TimeSpan.Zero) // (zero: only the action query runs, with spooled acknowledgements)
            {
                Metric("heartbeats_total", "counter", "heartbeats the destination acknowledged since this run began (none of them is an event)", streams.Sum(s => s.HeartbeatsSent));
                Metric("heartbeat_failures_total", "counter", "heartbeats that failed since this run began (the data is not affected)", streams.Sum(s => s.HeartbeatFailures));
                Metric("heartbeat_last_success_timestamp_seconds", "gauge", "when the newest heartbeat was acknowledged (0: none yet)", (streams.Max(s => s.LastHeartbeatAt) is { } last ? last.ToUnixTimeMilliseconds() : 0) / 1000.0);
                Metric("heartbeat_stale_databases", "gauge", "databases without a heartbeat for three intervals: stuck, faulted or not caught up", streams.Count(s => s.HeartbeatStale));
            }
            Metric("heartbeat_action_failures_total", "counter", "runs of the heartbeat action query that failed since this run began", beats.ActionFailures);
        }
        if (sink is not null)
        {
            var h = sink.Health;
            Metric("sink_healthy", "gauge", "1 while the destination is connected", h.Healthy ? 1 : 0);
            Metric("sink_pending_messages", "gauge", "messages sent and not acknowledged", h.PendingMessages);
        }
        Source(MetricPlace.End);
        return text.ToString();
    }

    private ISource? _source;
    private ISink? _sink;

    /// <summary>The server restarted, the lease was lost, the destination was not there at boot, a part of the engine stopped: whatever ends a
    /// run, the next one starts from the durable state. Nobody else has to notice.</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        LogMinerSettings s;
        ISourceProvider source;
        ISinkProvider provider;
        SourceContext context;
        try
        {
            s = settings.Value;
            var sink = providers.FirstOrDefault(p => string.Equals(p.Type, s.Sink.Type, StringComparison.OrdinalIgnoreCase));
            var from = sources.FirstOrDefault(p => string.Equals(p.Type, s.Source.Type, StringComparison.OrdinalIgnoreCase));
            context = Context(s);
            if ((Problem(s, from, sink, context) ?? sink!.Problem(SinkSection(s))) is { } problem) throw new ArgumentException(problem);
            (source, provider) = (from!, sink!);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException) // InvalidOperationException: a value the binder cannot convert
        {
            log.LogCritical("configuration: {Problem}", ex.Message);
            Stop(2);
            return;
        }
        if (source.Describe(context) is { } origin) log.LogInformation("{Source}", origin);
        if (provider.Describe(SinkSection(s)) is { } destination) log.LogInformation("sink {Type}: {Destination}", provider.Type, destination);
        var delay = TimeSpan.FromSeconds(1);
        while (!stoppingToken.IsCancellationRequested)
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                if (!await RunAsync(s, source, provider, context, stoppingToken)) return;
            }
            catch (Exception) when (stoppingToken.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                (_phase, _why) = (Phase.Retrying, ex.Message);
                if (System.Diagnostics.Stopwatch.GetElapsedTime(started) > TimeSpan.FromMinutes(1)) delay = TimeSpan.FromSeconds(1);
                log.LogCritical(ex, "capture stopped ({Why}); starting over from the last saved position in {Delay} s (SQL Server keeps the log meanwhile)", ex.Message, delay.TotalSeconds);
            }
            if (!await TearDownAsync())
            {
                // something of the old run is still alive and might publish after the new one: only the end of the process ends that
                log.LogCritical("the previous run does not come to an end; stopping the process");
                Environment.Exit(5);
            }
            try { await Task.Delay(delay, stoppingToken); } catch (OperationCanceledException) { return; }
            delay = TimeSpan.FromSeconds(Math.Min(30, delay.TotalSeconds * 2));
        }
    }

    private void Stop(int exitCode)
    {
        (_phase, _why) = (Phase.Stopped, $"exit code {exitCode}");
        Environment.ExitCode = exitCode;
        lifetime.StopApplication();
    }

    /// <summary>What would lose events or never work, whatever the state of the world (the source checks its own settings).</summary>
    internal static string? Problem(LogMinerSettings s, ISourceProvider? source, ISinkProvider? sink, SourceContext context)
    {
        if (sink is null) return $"unknown sink type '{s.Sink.Type}'";
        if (source is null) return $"unknown source type '{s.Source.Type}'";
        if (source.Problem(context) is { } problem) return problem;
        if (s.Sink.Spool is { Enabled: true } spool && spool.MaxBytes < 2 * spool.SegmentBytes) return "Spool.MaxBytes must be at least twice Spool.SegmentBytes";
        if (s.HealthListenAddress is null) return $"HealthAddress '{s.HealthAddress}' is not an IP address (empty: every interface; 127.0.0.1: this host only)";
        return null;
    }

    /// <summary>The settings as they are now, for every run of the source (they are read once, as the service's own), and what the sink chain's
    /// acknowledgements mean.</summary>
    private SourceContext Context(LogMinerSettings s)
    {
        var settingsNow = new ConfigurationBuilder().AddInMemoryCollection(configuration.GetSection("LogMiner").AsEnumerable()).Build().GetSection("LogMiner");
        return new SourceContext
        {
            Settings = settingsNow,
            Section = settingsNow.GetSection("Source").GetSection(SectionName(s.Source.Type)),
            AcknowledgedLocally = s.Sink.Spool is { Enabled: true, AckOn: SpoolAck.Spooled },
            Loggers = loggers,
            Log = log,
        };
    }

    /// <summary>Until it is stopped (false: for good) or something fails (an exception).</summary>
    private async Task<bool> RunAsync(LogMinerSettings s, ISourceProvider source, ISinkProvider provider, SourceContext context, CancellationToken stoppingToken)
    {
        _sink = provider.Create(SinkSection(s));
        if (s.Sink.Spool.Enabled)
        {
            _sink = new SpoolSink(_sink, new SpoolOptions
            {
                Directory = s.Sink.Spool.Directory, AckOn = s.Sink.Spool.AckOn, MaxBytes = s.Sink.Spool.MaxBytes, SegmentBytes = s.Sink.Spool.SegmentBytes,
            });
        }
        else if (SpoolSink.HasUndelivered(s.Sink.Spool.Directory))
            throw new InvalidOperationException($"the spool in {s.Sink.Spool.Directory} holds messages that were never delivered, but it is disabled: enable it until it is empty (or delete it, if they are not needed)");
        _source = source.Create(context);
        // the source starts the sink once it may publish: a standby does not touch the destination
        if (await _source.StartAsync(_sink, this, stoppingToken) is { } exitCode)
        {
            Stop(exitCode);
            return false;
        }
        Interlocked.Exchange(ref _ticked, System.Diagnostics.Stopwatch.GetTimestamp());
        _phase = Phase.Active;
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        var lastHealth = DateTimeOffset.UtcNow;
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            Interlocked.Exchange(ref _ticked, System.Diagnostics.Stopwatch.GetTimestamp());
            await _source.CheckAsync(stoppingToken); // a part of it stopped, the lease is lost: an exception ends the run
            if (_sink.Health is { Failed: true } failed) throw new InvalidOperationException($"the sink failed: {failed.LastError}");
            if (DateTimeOffset.UtcNow - lastHealth >= TimeSpan.FromSeconds(Math.Max(1, s.HealthLogIntervalSeconds)))
            {
                lastHealth = DateTimeOffset.UtcNow;
                LogHealth();
            }
        }
        return false;
    }

    void ISourceHost.Standby() => _phase = Phase.Standby;

    void ISourceHost.Starting(string why) => (_phase, _why) = (Phase.Starting, why);

    /// <summary>Ends the run, in bounded time. False: a part of it is still there.</summary>
    private async Task<bool> TearDownAsync()
    {
        var (ended, sinkEnded) = (true, true);
        var (source, sink) = (_source, _sink);
        // the capture first (it saves what was acknowledged); if it waits for the destination, the end of that releases it
        var capture = source is null ? Task.CompletedTask : Task.Run(async () => await source.StopAsync());
        await EndsAsync(capture, TimeSpan.FromSeconds(10), "the capture engine", last: false);
        if (sink is not null) sinkEnded = await EndsAsync(Task.Run(async () => await sink.DisposeAsync()), TimeSpan.FromSeconds(10), "the sink", last: true);
        if (!capture.IsCompleted) ended = await EndsAsync(capture, TimeSpan.FromSeconds(5), "the capture engine", last: true);
        ended &= sinkEnded;
        // what the run holds besides, the lease last
        if (source is not null) ended &= await EndsAsync(Task.Run(async () => await source.DisposeAsync()), TimeSpan.FromSeconds(5), "the state store", last: true);
        (_source, _sink) = (null, null);
        return ended;
    }

    private async Task<bool> EndsAsync(Task task, TimeSpan within, string what, bool last)
    {
        try { await task.WaitAsync(within); }
        catch (TimeoutException)
        {
            if (last) log.LogError("{What} did not end within {Seconds} s", what, within.TotalSeconds);
            return false;
        }
        catch (Exception ex) { log.LogWarning(ex, "{What} ended with an error", what); }
        return true;
    }

    private void LogHealth()
    {
        if (_source is not { } source || _sink is not { } sink) return;
        var status = source.Status;
        var streams = status.Streams;
        var faulted = streams.Where(s => s.State == StreamState.Faulted).ToList();
        var h = sink.Health;
        if (h.LastError is not null && h.LastErrorAt > DateTimeOffset.UtcNow - TimeSpan.FromMinutes(5)) log.LogWarning("health: sink error at {At:O}: {Error}", h.LastErrorAt, h.LastError);
        log.LogInformation("health: {Dbs} databases, {Events} events, {Open} open txns, {Faulted} faulted; sink {Sink} healthy={Healthy} pending={Pending} oldest={Oldest}",
            streams.Count, streams.Sum(s => s.EventsPublished), streams.Sum(s => s.OpenTransactions), faulted.Count, h.Sink, h.Healthy, h.PendingMessages, h.OldestPendingAge);
        if (status.Heartbeats is { } beats) LogHeartbeats(streams, beats);
        source.LogHealth();
        foreach (var f in faulted.Take(5)) log.LogWarning("faulted: {Database}: {Fault} (retry at {Retry:O})", f.Name, f.Fault, f.RetryAt);
    }

    /// <summary>Only what is wrong: databases that went silent, heartbeats that failed lately, an action query that fails.</summary>
    private void LogHeartbeats(IReadOnlyList<StreamStatus> streams, HeartbeatStatus beats)
    {
        var recently = DateTimeOffset.UtcNow - TimeSpan.FromMinutes(5);
        var stale = streams.Where(s => s.HeartbeatStale).ToList();
        if (stale.Count > 0)
            log.LogWarning("health: {Count} database(s) have sent no heartbeat for {Seconds:F0} s (stuck, faulted or not caught up), e.g. {Db}", stale.Count, 3 * beats.Interval.TotalSeconds, stale[0].Name);
        if (streams.Where(s => s.HeartbeatErrorAt > recently).MaxBy(s => s.HeartbeatErrorAt) is { } failing)
            log.LogWarning("health: heartbeats failed {Failures} time(s) since the start, the newest of {Db} at {At:O}: {Error}", streams.Sum(s => s.HeartbeatFailures), failing.Name, failing.HeartbeatErrorAt, failing.HeartbeatError);
        if (beats.ActionErrorAt > recently)
            log.LogWarning("health: the heartbeat action query failed {Failures} of {Runs} time(s) since the start, the newest at {At:O}: {Error}", beats.ActionFailures, beats.ActionRuns, beats.ActionErrorAt, beats.ActionError);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        await TearDownAsync();
    }

    private IConfigurationSection SinkSection(LogMinerSettings s) => configuration.GetSection("LogMiner:Sink").GetSection(SectionName(s.Sink.Type));

    private static string SectionName(string type) => string.Concat(type.Split('-').Select(p => p.Length == 0 ? p : char.ToUpperInvariant(p[0]) + p[1..]));
}
