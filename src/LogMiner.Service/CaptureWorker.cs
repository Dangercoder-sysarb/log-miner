using LogMiner.Hosting;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LogMiner.Service;

/// <summary>Hosts a source (SQL Server unless LogMiner:Source:Type says otherwise): builds the sink chain from configuration, runs the source into it,
/// starts over after whatever ends a run, answers the probes, tells the metrics where the run is, and writes the health line.</summary>
public sealed class CaptureWorker(IOptions<LogMinerSettings> settings, IConfiguration configuration, IEnumerable<ISourceProvider> sources, IEnumerable<ISinkProvider> providers,
                                  ILoggerFactory loggers, IHostApplicationLifetime lifetime, LogMinerMetrics metrics, ILogger<CaptureWorker> log) : BackgroundService, ISourceHost
{
    private volatile string _why = "starting";
    private volatile WorkerPhase _phase = WorkerPhase.Starting;
    private long _ticked = System.Diagnostics.Stopwatch.GetTimestamp();

    /// <summary>Where the run is, for the probes and the metrics.</summary>
    private WorkerPhase Phase
    {
        get => _phase;
        set => metrics.Phase = _phase = value;
    }

    /// <summary>Why the process should be started again, or null. (Whatever ends a run, the process itself starts the next one; this is for a run that
    /// neither works nor ends.)</summary>
    internal string? Stuck => Phase == WorkerPhase.Active && System.Diagnostics.Stopwatch.GetElapsedTime(Interlocked.Read(ref _ticked)) is var silent && silent > TimeSpan.FromMinutes(2)
        ? $"the run has not been heard of for {silent.TotalSeconds:F0} s" : null;

    /// <summary>Why it neither captures nor waits to take over, or null.</summary>
    internal string? NotReady => Phase is WorkerPhase.Active or WorkerPhase.Standby ? Stuck : $"{Phase}: {_why}";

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
            if ((Problem(s, from, sink, context) ?? sink!.Problem(SinkSection(s)) ?? Telemetry.Problem(configuration)) is { } problem) throw new ArgumentException(problem);
            (source, provider) = (from!, sink!);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException) // InvalidOperationException: a value the binder cannot convert
        {
            log.LogCritical("configuration: {Problem}", ex.Message);
            Stop(2);
            return;
        }
        metrics.Serve(() => source.Metrics(context)); // in every phase, also between runs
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
                (Phase, _why) = (WorkerPhase.Retrying, ex.Message);
                metrics.RunFailed();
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
        (Phase, _why) = (WorkerPhase.Stopped, $"exit code {exitCode}");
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
                // what a run with AckOn=Spooled left is not stored behind the end of a destination that went back before the receipts were checked
                HoldAtStart = TimeSpan.FromMinutes(5),
            });
        }
        else if (SpoolSink.HasUndelivered(s.Sink.Spool.Directory))
            throw new InvalidOperationException($"the spool in {s.Sink.Spool.Directory} holds messages that were never delivered, but it is disabled: enable it until it is empty (or delete it, if they are not needed)");
        _source = source.Create(context);
        metrics.Observe(_source, _sink);
        // the source starts the sink once it may publish: a standby does not touch the destination
        if (await _source.StartAsync(_sink, this, stoppingToken) is { } exitCode)
        {
            Stop(exitCode);
            return false;
        }
        Interlocked.Exchange(ref _ticked, System.Diagnostics.Stopwatch.GetTimestamp());
        Phase = WorkerPhase.Active;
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

    void ISourceHost.Standby() => Phase = WorkerPhase.Standby;

    void ISourceHost.Starting(string why) => (Phase, _why) = (WorkerPhase.Starting, why);

    void ISourceHost.Published(TimeSpan lag) => metrics.Published(lag);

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
        metrics.EndRun(); // what the run counted stays counted; the next one starts from zero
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
            streams.Count, status.Totals?.EventsPublished ?? streams.Sum(s => s.EventsPublished), streams.Sum(s => s.OpenTransactions), faulted.Count, h.Sink, h.Healthy, h.PendingMessages, h.OldestPendingAge);
        if (status.Heartbeats is { } beats) LogHeartbeats(streams, beats, status.Totals);
        source.LogHealth();
        foreach (var f in faulted.Take(5)) log.LogWarning("faulted: {Database}: {Fault} (retry at {Retry:O})", f.Name, f.Fault, f.RetryAt);
    }

    /// <summary>Only what is wrong: databases that went silent, heartbeats that failed lately, an action query that fails.</summary>
    private void LogHeartbeats(IReadOnlyList<StreamStatus> streams, HeartbeatStatus beats, StreamTotals? totals)
    {
        var recently = DateTimeOffset.UtcNow - TimeSpan.FromMinutes(5);
        var stale = streams.Where(s => s.HeartbeatStale).ToList();
        if (stale.Count > 0)
            log.LogWarning("health: {Count} database(s) have sent no heartbeat for {Seconds:F0} s (stuck, faulted or not caught up), e.g. {Db}", stale.Count, 3 * beats.Interval.TotalSeconds, stale[0].Name);
        if (streams.Where(s => s.HeartbeatErrorAt > recently).MaxBy(s => s.HeartbeatErrorAt) is { } failing)
            log.LogWarning("health: heartbeats failed {Failures} time(s) since the start, the newest of {Db} at {At:O}: {Error}", totals?.HeartbeatFailures ?? streams.Sum(s => s.HeartbeatFailures), failing.Name, failing.HeartbeatErrorAt, failing.HeartbeatError);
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
