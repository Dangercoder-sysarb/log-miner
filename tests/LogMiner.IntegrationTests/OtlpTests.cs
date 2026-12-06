using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using LogMiner.Hosting;
using LogMiner.Service;
using LogMiner.TestPlugins;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Metrics;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// Metrics over OTLP from the service's host (the synthetic source, no SQL Server, no NATS) to a receiver of OTLP/HTTP on this host: sent when an endpoint
/// is configured, with the standard variables; nothing listening and nothing sent when none is.
/// </summary>
public sealed class OtlpTests
{
    /// <summary>OTLP/HTTP as a collector takes it: every request is answered with an empty success (an empty ExportMetricsServiceResponse) and kept.</summary>
    private sealed class OtlpReceiver : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _accepting;

        public OtlpReceiver()
        {
            _listener.Start();
            _accepting = AcceptAsync();
        }

        public ConcurrentQueue<(string Method, string Path, string ContentType, byte[] Body)> Requests { get; } = new();
        public string Url => $"http://127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public bool Got(string path, params string[] texts) => Requests.Any(r => r.Method == "POST" && r.Path == path && texts.All(t => Contains(r.Body, t)));

        public static bool Contains(byte[] body, string text) => body.AsSpan().IndexOf(Encoding.UTF8.GetBytes(text)) >= 0;

        private async Task AcceptAsync()
        {
            try
            {
                while (true) _ = ServeAsync(await _listener.AcceptTcpClientAsync(_stop.Token));
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException) { }
        }

        /// <summary>HTTP/1.1 with keep-alive: a body by Content-Length or in chunks.</summary>
        private async Task ServeAsync(TcpClient client)
        {
            using (client)
            {
                var stream = client.GetStream();
                var pending = new MemoryStream();
                var chunk = new byte[64 * 1024];
                async Task<bool> More()
                {
                    var n = await stream.ReadAsync(chunk, _stop.Token);
                    if (n == 0) return false;
                    pending.Write(chunk, 0, n);
                    return true;
                }
                byte[] Take(int count)
                {
                    var all = pending.ToArray();
                    pending = new MemoryStream();
                    pending.Write(all, count, all.Length - count);
                    return all[..count];
                }
                int Find(string text) => pending.ToArray().AsSpan().IndexOf(Encoding.ASCII.GetBytes(text));
                try
                {
                    while (true)
                    {
                        int end;
                        while ((end = Find("\r\n\r\n")) < 0) if (!await More()) return;
                        var head = Encoding.ASCII.GetString(Take(end + 4)).Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
                        var line = head[0].Split(' ');
                        var headers = head.Skip(1).Select(h => h.Split(':', 2)).ToDictionary(h => h[0].Trim(), h => h[1].Trim(), StringComparer.OrdinalIgnoreCase);
                        var body = new MemoryStream();
                        if (headers.TryGetValue("Content-Length", out var length))
                        {
                            var count = int.Parse(length, System.Globalization.CultureInfo.InvariantCulture);
                            while (pending.Length < count) if (!await More()) return;
                            body.Write(Take(count));
                        }
                        else if (headers.TryGetValue("Transfer-Encoding", out var te) && te.Contains("chunked", StringComparison.OrdinalIgnoreCase))
                        {
                            while (true)
                            {
                                int eol;
                                while ((eol = Find("\r\n")) < 0) if (!await More()) return;
                                var size = Convert.ToInt32(Encoding.ASCII.GetString(Take(eol + 2)).Trim().Split(';')[0], 16);
                                while (pending.Length < size + 2) if (!await More()) return;
                                body.Write(Take(size));
                                Take(2);
                                if (size == 0) break;
                            }
                        }
                        Requests.Enqueue((line[0], line[1], headers.GetValueOrDefault("Content-Type", ""), body.ToArray()));
                        await stream.WriteAsync("HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\n\r\n"u8.ToArray(), _stop.Token);
                    }
                }
                catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException or ObjectDisposedException) { }
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            try { await _accepting; } catch (OperationCanceledException) { }
            _stop.Dispose();
        }
    }

    /// <summary>What the host logs.</summary>
    private sealed class Lines : ILoggerProvider
    {
        private readonly ConcurrentQueue<string> _lines = new();
        public bool Contain(string text) => _lines.Any(l => l.Contains(text, StringComparison.Ordinal));
        public override string ToString() => string.Join('\n', _lines);
        public ILogger CreateLogger(string categoryName) => new Logger(this);
        public void Dispose() { }

        private sealed class Logger(Lines lines) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                lines._lines.Enqueue($"{logLevel}: {formatter(state, exception)}");
        }
    }

    /// <summary>The service's host as Program.cs builds it, for the synthetic source and the collecting sink, with these settings; no probe port.</summary>
    private static IHost Host(Lines lines, params (string Key, string Value)[] settings)
    {
        var builder = new HostApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Configuration.AddInMemoryCollection(new (string Key, string Value)[] { ("LogMiner:Source:Type", "synthetic"), ("LogMiner:Sink:Type", "collecting") }
            .Concat(settings).Select(kv => new KeyValuePair<string, string?>(kv.Key, kv.Value)));
        builder.Logging.AddProvider(lines);
        builder.Services.AddLogMiner(builder.Configuration);
        builder.Services.AddSingleton<ISourceProvider, SyntheticSourceProvider>();
        builder.Services.AddSingleton<ISinkProvider, CollectingSinkProvider>();
        return builder.Build();
    }

    private static async Task UntilAsync(Func<bool> condition, string what, Func<string> tell)
    {
        for (var i = 0; i < 200 && !condition(); i++) await Task.Delay(50);
        Assert.True(condition(), $"{what}\n{tell()}");
    }

    private static string Tell(OtlpReceiver otlp, Lines lines) =>
        $"received: {string.Join(", ", otlp.Requests.Select(r => $"{r.Method} {r.Path} ({r.ContentType}, {r.Body.Length} bytes)"))}\nlog:\n{lines}";

    /// <summary>
    /// OTEL_EXPORTER_OTLP_ENDPOINT: the meter's instruments under their /metrics names and the runtime's go out as OTLP/HTTP protobuf to /v1/metrics, with
    /// the resource the service gives them: service.name logminer, the instance, logminer.server (ServerName).
    /// </summary>
    [Fact]
    public async Task Metrics_go_out_over_OTLP_when_an_endpoint_is_configured()
    {
        await using var otlp = new OtlpReceiver();
        var lines = new Lines();
        using var host = Host(lines, ("OTEL_EXPORTER_OTLP_ENDPOINT", otlp.Url), ("OTEL_METRIC_EXPORT_INTERVAL", "300"), ("LogMiner:ServerName", "sql42"));
        Assert.NotNull(host.Services.GetService<MeterProvider>());
        await host.StartAsync();
        try
        {
            await UntilAsync(() => otlp.Got("/v1/metrics", "logminer_events_published_total", "logminer_active", "logminer_runs_failed_total", "logminer_synthetic_messages_planned"),
                "the meter's instruments at /v1/metrics", () => Tell(otlp, lines));
            await UntilAsync(() => otlp.Got("/v1/metrics", "System.Runtime", "dotnet."), "the runtime's metrics", () => Tell(otlp, lines));
            var first = otlp.Requests.First(r => r.Path == "/v1/metrics");
            Assert.Equal("application/x-protobuf", first.ContentType);
            foreach (var text in new[] { "service.name", "logminer", "service.instance.id", Environment.MachineName, "logminer.server", "sql42", "LogMiner", LogMinerMetrics.Version })
                Assert.True(OtlpReceiver.Contains(first.Body, text), $"'{text}' is not in what was sent");
            Assert.All(otlp.Requests, r => Assert.Equal(("POST", "/v1/metrics"), (r.Method, r.Path))); // metrics only: no log, no trace
        }
        finally { await host.StopAsync(); }
    }

    /// <summary>Without an endpoint (OTEL_METRIC_EXPORT_INTERVAL alone is not one) there is no meter provider: nothing listens to the meter, and nothing
    /// is sent anywhere.</summary>
    [Fact]
    public async Task Nothing_listens_and_nothing_is_sent_without_an_endpoint()
    {
        await using var otlp = new OtlpReceiver();
        var lines = new Lines();
        using var host = Host(lines, ("OTEL_METRIC_EXPORT_INTERVAL", "300"), ("OTEL_SERVICE_NAME", "unused"));
        Assert.Null(host.Services.GetService<MeterProvider>());
        await host.StartAsync();
        try
        {
            await UntilAsync(() => lines.Contain("synthetic: run 1 publishes"), "the run publishes", () => lines.ToString());
            await Task.Delay(1500);
            Assert.False(host.Services.GetRequiredService<LogMinerMetrics>().PublishLagCollected); // no listener at all (no probe port either)
            Assert.Empty(otlp.Requests);
        }
        finally { await host.StopAsync(); }
    }

    /// <summary>OTEL_EXPORTER_OTLP_METRICS_ENDPOINT is used as it is given (no path added), OTEL_SERVICE_NAME names the service, OTEL_RESOURCE_ATTRIBUTES
    /// adds to the resource, and OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf is honoured.</summary>
    [Fact]
    public async Task The_standard_variables_are_honoured()
    {
        await using var otlp = new OtlpReceiver();
        var lines = new Lines();
        using var host = Host(lines, ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", otlp.Url + "/otlp/push"), ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
            ("OTEL_METRIC_EXPORT_INTERVAL", "300"), ("OTEL_SERVICE_NAME", "logminer-sql42"), ("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=lab,service.instance.id=pod-7"));
        await host.StartAsync();
        try
        {
            await UntilAsync(() => otlp.Got("/otlp/push", "logminer_active"), "metrics at the endpoint as given", () => Tell(otlp, lines));
            var body = otlp.Requests.First(r => r.Path == "/otlp/push").Body;
            foreach (var text in new[] { "logminer-sql42", "deployment.environment", "lab", "pod-7" }) Assert.True(OtlpReceiver.Contains(body, text), $"'{text}' is not in what was sent");
            Assert.False(OtlpReceiver.Contains(body, Environment.MachineName) && Environment.MachineName != "pod-7", "OTEL_RESOURCE_ATTRIBUTES' instance id did not win over the machine's name");
            Assert.All(otlp.Requests, r => Assert.Equal("/otlp/push", r.Path));
        }
        finally { await host.StopAsync(); }
    }

    /// <summary>A setting that can never work stops the service with exit code 2, and the log names it.</summary>
    [Theory]
    [InlineData("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json", "OTEL_EXPORTER_OTLP_PROTOCOL 'http/json' is not supported")]
    [InlineData("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "collector:4318", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT 'collector:4318' is not an http:// or https:// address")]
    public async Task A_wrong_OTLP_setting_is_exit_code_2(string key, string value, string says)
    {
        var before = Environment.ExitCode;
        try
        {
            var lines = new Lines();
            using var host = Host(lines, ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:9"), (key, value));
            await host.StartAsync();
            await host.WaitForShutdownAsync().WaitAsync(TimeSpan.FromSeconds(30));
            Assert.Equal(2, Environment.ExitCode);
            Assert.True(lines.Contain("configuration: " + says), lines.ToString());
        }
        finally { Environment.ExitCode = before; }
    }
}
