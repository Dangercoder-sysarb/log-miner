using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using LogMiner.Hosting;
using LogMiner.Service;
using LogMiner.Sinks;
using LogMiner.TestPlugins;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// A source and a sink of their own project (tests/LogMiner.TestPlugins, built against LogMiner.Abstractions alone), registered as Program.cs
/// registers the built-in ones and run by the service's host: the probes, /metrics and the health line show them. No SQL Server, no NATS.
/// </summary>
public sealed class PluginTests
{
    private static int FreePort()
    {
        using var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        return ((IPEndPoint)l.LocalEndpoint).Port;
    }

    /// <summary>What the host logs, as text.</summary>
    private sealed class Lines : ILoggerProvider
    {
        private readonly ConcurrentQueue<string> _lines = new();
        public bool Contain(string text) => _lines.Any(l => l.Contains(text, StringComparison.Ordinal));
        public override string ToString() => string.Join('\n', _lines);
        public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);
        public void Dispose() { }

        private sealed class Logger(Lines lines, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                lines._lines.Enqueue($"{logLevel} {category}: {formatter(state, exception)}");
        }
    }

    /// <summary>The service's host, configured for the synthetic source and the collecting sink.</summary>
    private static IHost Host(int port, Lines lines, params (string Key, string Value)[] more)
    {
        var builder = new HostApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Configuration.AddInMemoryCollection(new (string Key, string Value)[]
        {
            ("LogMiner:Source:Type", "synthetic"), ("LogMiner:Sink:Type", "collecting"), ("LogMiner:Sink:Collecting:Name", "seam"),
            ("LogMiner:HealthPort", port.ToString(System.Globalization.CultureInfo.InvariantCulture)), ("LogMiner:HealthLogIntervalSeconds", "1"),
            ("LogMiner:HealthAddress", "127.0.0.1"), // this host only: Windows' firewall asks about every test host that listens on every interface
        }.Concat(more).Select(kv => new KeyValuePair<string, string?>(kv.Key, kv.Value)));
        builder.Logging.SetMinimumLevel(LogLevel.Information);
        builder.Logging.AddProvider(lines);
        builder.Services.AddLogMiner(builder.Configuration);
        builder.Services.AddSingleton<ISourceProvider, SyntheticSourceProvider>();
        builder.Services.AddSingleton<ISinkProvider, CollectingSinkProvider>();
        return builder.Build();
    }

    private static async Task<(int Status, string Body)> GetAsync(int port, string path)
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        try { using var r = await http.GetAsync(new Uri($"http://127.0.0.1:{port}{path}")); return ((int)r.StatusCode, await r.Content.ReadAsStringAsync()); }
        catch (HttpRequestException ex) { return (0, ex.Message); }
    }

    private static async Task<string> UntilAsync(int port, string path, int status, string what, string says, Lines lines)
    {
        (int Status, string Body) got = (0, "");
        for (var i = 0; i < 300; i++)
        {
            got = await GetAsync(port, path);
            if (got.Status == status && got.Body.Contains(says, StringComparison.Ordinal)) return got.Body;
            await Task.Delay(50);
        }
        Assert.Fail($"{what}: {path} is {got.Status}: {got.Body}\nlog:\n{lines}");
        return "";
    }

    private static async Task UntilAsync(Func<bool> condition, string what, Lines lines)
    {
        for (var i = 0; i < 300 && !condition(); i++) await Task.Delay(50);
        Assert.True(condition(), $"{what}; log:\n{lines}");
    }

    [Fact]
    public async Task A_source_and_a_sink_of_their_own_project_run_in_the_host()
    {
        var (port, lines) = (FreePort(), new Lines());
        using var host = Host(port, lines, ("LogMiner:Source:Synthetic:Standby", "true"));
        var sources = host.Services.GetServices<ISourceProvider>().OfType<SyntheticSourceProvider>().Single();
        var sinks = host.Services.GetServices<ISinkProvider>().OfType<CollectingSinkProvider>().Single();
        await host.StartAsync();
        try
        {
            // the standby is ready, not active, and has not touched the destination
            var standby = await UntilAsync(port, "/metrics", 200, "standby", "logminer_standby 1\n", lines);
            Assert.Contains("logminer_active 0\n", standby, StringComparison.Ordinal);
            Assert.Equal(200, (await GetAsync(port, "/readyz")).Status);
            Assert.False(sinks.Current!.Started);
            sources.EndStandby();

            // active first: the counters are there in every phase, and the source may have published all before the host knows that it captures
            await UntilAsync(port, "/metrics", 200, "active", "logminer_active 1\n", lines);
            var metrics = await UntilAsync(port, "/metrics", 200, "active, everything published", "logminer_events_published_total 10\n", lines);
            foreach (var line in new[]
            {
                "logminer_active 1", "logminer_standby 0", "logminer_databases 2", "logminer_databases_faulted 0", "logminer_gaps_total 0", "logminer_open_transactions 0",
                "logminer_sink_healthy 1", "logminer_sink_pending_messages 0", "# TYPE logminer_synthetic_messages_planned gauge", "logminer_synthetic_messages_planned 10",
            })
                Assert.Contains(line + "\n", metrics, StringComparison.Ordinal);
            Assert.Matches(@"\nlogminer_last_published_timestamp_seconds 17\d{8}(\.\d+)?\n", metrics);
            Assert.Equal((200, "ok\n"), await GetAsync(port, "/readyz"));
            Assert.Equal((200, "ok\n"), await GetAsync(port, "/livez"));

            // what the sink got: every change of a stream in order, then its heartbeat; nothing before the source started it
            var sink = sinks.Current!;
            Assert.True(sink.Started);
            Assert.False(sink.SentBeforeStart);
            foreach (var stream in new[] { "s1", "s2" })
            {
                var of = sink.Messages.Where(m => m.Database == stream).ToList();
                Assert.Equal(Enumerable.Range(1, 5).Select(n => $"{stream}:{n}").Append($"{stream}:heartbeat:5"), of.Select(m => m.MessageId));
                Assert.All(of.SkipLast(1), m => Assert.Equal(SinkMessageKind.Change, m.Kind));
                Assert.Equal(SinkMessageKind.Heartbeat, of[^1].Kind);
                Assert.All(of.SkipLast(2).Zip(of.Skip(1).SkipLast(1)), p => Assert.True(p.First.Position < p.Second.Position));
            }

            // what the host says of them: where they read from and send to, the health line, and the source's own line
            await UntilAsync(() => lines.Contain("health: 2 databases, 10 events, 0 open txns, 0 faulted; sink collecting(seam) healthy=True pending=0"), "the health line", lines);
            await UntilAsync(() => lines.Contain("synthetic: 10 of 10 published"), "the source's health line", lines);
            Assert.True(lines.Contain("LogMiner.Service.CaptureWorker: synthetic: 2 stream(s) of 5 message(s)"), lines.ToString());
            Assert.True(lines.Contain("LogMiner.Service.CaptureWorker: sink collecting: in memory, as seam"), lines.ToString());
        }
        finally
        {
            await host.StopAsync();
        }
        // the end of the run: the source stopped, then released, the sink disposed
        Assert.Equal(1, sources.Runs);
        Assert.True(sources.Current!.Stopped);
        Assert.True(sources.Current.Disposed);
        Assert.True(sinks.Current!.Disposed);
    }

    /// <summary>A run of a source of another project that fails is started again, as the SQL Server source's is, and /readyz says why meanwhile.</summary>
    [Fact]
    public async Task A_run_that_fails_is_started_again()
    {
        var (port, lines) = (FreePort(), new Lines());
        using var host = Host(port, lines, ("LogMiner:Source:Synthetic:FailRuns", "3"));
        var sources = host.Services.GetServices<ISourceProvider>().OfType<SyntheticSourceProvider>().Single();
        await host.StartAsync();
        try
        {
            // three runs fail, the pauses after them 1, 2 and 4 s
            await UntilAsync(port, "/readyz", 503, "a run fails", "Retrying: synthetic run ", lines);
            await UntilAsync(port, "/metrics", 200, "the fourth run publishes", "logminer_events_published_total 10\n", lines);
            // each counted (a run the SQL Server source ends on purpose, LogWentBackException, comes to this same catch through CheckAsync)
            await UntilAsync(port, "/metrics", 200, "three failed runs counted", "logminer_runs_failed_total 3\n", lines);
            for (var run = 1; run <= 3; run++)
                Assert.True(lines.Contain($"capture stopped (synthetic run {run} fails, as configured); starting over"), lines.ToString());
            Assert.Equal(4, sources.Runs);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    /// <summary>A source that has to end the process says so with an exit code: the host stops, with that code, and starts no other run.</summary>
    [Fact]
    public async Task A_source_ends_the_process_with_an_exit_code()
    {
        var (port, lines) = (FreePort(), new Lines());
        var before = Environment.ExitCode; // the test process's own: given back below
        try
        {
            using var host = Host(port, lines, ("LogMiner:Source:Synthetic:ExitCode", "7"));
            var sources = host.Services.GetServices<ISourceProvider>().OfType<SyntheticSourceProvider>().Single();
            var sinks = host.Services.GetServices<ISinkProvider>().OfType<CollectingSinkProvider>().Single();
            await host.StartAsync();
            await host.WaitForShutdownAsync().WaitAsync(TimeSpan.FromSeconds(30)); // it stops by itself
            Assert.Equal(7, Environment.ExitCode);
            Assert.Equal(1, sources.Runs);
            Assert.True(sources.Current!.Disposed);
            Assert.False(sinks.Current!.Started);
            Assert.True(sinks.Current.Disposed);
            Assert.True(lines.Contain("synthetic: ending the process with exit code 7"), lines.ToString());
        }
        finally
        {
            Environment.ExitCode = before;
        }
    }

    /// <summary>With no stream (nothing to capture yet) /metrics is answered all the same.</summary>
    [Fact]
    public async Task Metrics_without_a_stream()
    {
        var (port, lines) = (FreePort(), new Lines());
        using var host = Host(port, lines, ("LogMiner:Source:Synthetic:Streams", "0"));
        await host.StartAsync();
        try
        {
            var metrics = await UntilAsync(port, "/metrics", 200, "active", "logminer_active 1\n", lines);
            Assert.Contains("logminer_databases 0\n", metrics, StringComparison.Ordinal);
            Assert.DoesNotContain("last_published", metrics, StringComparison.Ordinal);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
