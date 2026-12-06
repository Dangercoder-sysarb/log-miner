using System.Diagnostics.Tracing;
using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;

namespace LogMiner.Service;

/// <summary>
/// Metrics over OTLP: the meter "LogMiner" (the instruments /metrics prints, under the same names) and the runtime's "System.Runtime", only when an
/// endpoint is configured. Without one nothing listens and nothing is sent. The standard variables apply, read through the configuration (environment
/// variables, or appsettings.json): <c>OTEL_EXPORTER_OTLP_ENDPOINT</c> (a base: <c>/v1/metrics</c> is added for http/protobuf) or
/// <c>OTEL_EXPORTER_OTLP_METRICS_ENDPOINT</c> (as given), <c>_PROTOCOL</c>, <c>_HEADERS</c>, <c>_TIMEOUT</c> of both, <c>OTEL_METRIC_EXPORT_INTERVAL</c>,
/// <c>OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE</c>, <c>OTEL_SERVICE_NAME</c> (logminer by default) and <c>OTEL_RESOURCE_ATTRIBUTES</c>. Logs and
/// traces are not exported.
/// </summary>
internal static class Telemetry
{
    private const string Endpoint = "OTEL_EXPORTER_OTLP_ENDPOINT", MetricsEndpoint = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT";
    private const string Protocol = "OTEL_EXPORTER_OTLP_PROTOCOL", MetricsProtocol = "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL";

    private static string? Setting(IConfiguration c, string key) => c[key] is { } v && !string.IsNullOrWhiteSpace(v) ? v.Trim() : null;

    /// <summary>OTLP is configured: an endpoint is set.</summary>
    public static bool Enabled(IConfiguration configuration) => Setting(configuration, Endpoint) is not null || Setting(configuration, MetricsEndpoint) is not null;

    /// <summary>The variable the metrics take their endpoint and their protocol from: the metrics' own when it is set (the generic one is then not used for
    /// metrics, and may be meant for other signals of the pod).</summary>
    private static (string Endpoint, string Protocol) Used(IConfiguration c) =>
        (Setting(c, MetricsEndpoint) is not null ? MetricsEndpoint : Endpoint, Setting(c, MetricsProtocol) is not null ? MetricsProtocol : Protocol);

    /// <summary>What would keep the export from ever working (the service then stops with exit code 2 and names the variable), or null. Only the variables
    /// the metrics use are checked.</summary>
    public static string? Problem(IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        if (!Enabled(configuration)) return null;
        var (endpoint, protocol) = Used(configuration);
        if (Setting(configuration, endpoint) is { } address && !(Uri.TryCreate(address, UriKind.Absolute, out var uri) && (uri.Scheme == Uri.UriSchemeHttp || uri.Scheme == Uri.UriSchemeHttps)))
            return $"{endpoint} '{address}' is not an http:// or https:// address";
        if (Setting(configuration, protocol) is { } value && value is not ("grpc" or "http/protobuf"))
            return $"{protocol} '{value}' is not supported: grpc or http/protobuf";
        return null;
    }

    /// <summary>The protocol the metrics are sent with: the specification's default, which Prometheus' OTLP receiver speaks (the .NET SDK's own is grpc).</summary>
    internal static OtlpExportProtocol ProtocolOf(IConfiguration c) => Setting(c, Used(c).Protocol) == "grpc" ? OtlpExportProtocol.Grpc : OtlpExportProtocol.HttpProtobuf;

    /// <summary>Where the metrics go, for the log: scheme, host, port and path only (a URL may carry a password or a token besides, and headers are secret).</summary>
    internal static string Destination(IConfiguration configuration)
    {
        var grpc = ProtocolOf(configuration) == OtlpExportProtocol.Grpc;
        if (Setting(configuration, MetricsEndpoint) is { } given && Uri.TryCreate(given, UriKind.Absolute, out var exact)) return Bare(exact, "");
        return Setting(configuration, Endpoint) is { } generic && Uri.TryCreate(generic, UriKind.Absolute, out var root) ? Bare(root, grpc ? "" : "v1/metrics") : "?";
        static string Bare(Uri u, string add) => $"{u.Scheme}://{u.Host}:{u.Port}{u.AbsolutePath.TrimEnd('/')}{(add.Length == 0 ? "" : "/" + add)}";
    }

    /// <summary>Registers the export when an endpoint is configured (nothing otherwise).</summary>
    /// <param name="services">The host's services.</param>
    /// <param name="configuration">The host's configuration (the OTEL_* variables are read from it).</param>
    /// <param name="server">The instance logminer captures (ServerName): the resource attribute <c>logminer.server</c>; null: none.</param>
    public static void Add(IServiceCollection services, IConfiguration configuration, string? server)
    {
        if (!Enabled(configuration)) return;
        services.AddOpenTelemetry()
            .ConfigureResource(resource =>
            {
                // the service's own first: OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES (the environment's detector, last) win over every one of them
                resource.Clear()
                    .AddService("logminer", serviceVersion: LogMinerMetrics.Version, autoGenerateServiceInstanceId: false, serviceInstanceId: Environment.MachineName)
                    .AddTelemetrySdk();
                if (server is not null) resource.AddAttributes([new("logminer.server", server)]);
                resource.AddEnvironmentVariableDetector();
            })
            .WithMetrics(metrics => metrics
                .AddMeter(LogMinerMetrics.MeterName, "System.Runtime")
                .AddOtlpExporter((exporter, _) =>
                {
                    exporter.Protocol = ProtocolOf(configuration);
                    // the metrics' own variables (the SDK reads them only for UseOtlpExporter, which would export the log as well); an endpoint set here is
                    // used as it is given, as the specification has it for these
                    if (Setting(configuration, MetricsEndpoint) is { } endpoint && Uri.TryCreate(endpoint, UriKind.Absolute, out var uri)) exporter.Endpoint = uri;
                    if (Setting(configuration, "OTEL_EXPORTER_OTLP_METRICS_HEADERS") is { } headers) exporter.Headers = headers;
                    if (int.TryParse(Setting(configuration, "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT"), CultureInfo.InvariantCulture, out var timeout)) exporter.TimeoutMilliseconds = timeout;
                }));
        services.AddHostedService(sp => new OtlpDiagnostics(sp.GetRequiredService<ILoggerFactory>().CreateLogger("LogMiner.Service.Telemetry"), configuration));
    }
}

/// <summary>
/// The OTLP exporter tells of an export that fails (a collector that is gone, a wrong path, a timeout) only through its EventSource, which nothing in the
/// host forwards: this writes its warnings and errors to the host's log, at most one line a minute (an export every interval to a collector that is
/// gone), and says once at the start where the metrics go.
/// </summary>
internal sealed class OtlpDiagnostics(ILogger log, IConfiguration configuration) : EventListener, IHostedService
{
    private const string ExporterSource = "OpenTelemetry-Exporter-OpenTelemetryProtocol";
    private static readonly TimeSpan Quiet = TimeSpan.FromMinutes(1);

    // field initializers run before the base constructor, which may already enable the source and let an event through (still read as possibly null)
    private readonly ILogger? _log = log;
    private readonly Lock _gate = new();
    private DateTimeOffset _logged = DateTimeOffset.MinValue;
    private int _unlogged;

    /// <summary>Called by the base constructor for the sources that exist then, and later for each new one.</summary>
    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource.Name == ExporterSource) EnableEvents(eventSource, EventLevel.Warning);
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (_log is not { } logger || eventData.Level > EventLevel.Warning) return;
        try
        {
            var payload = eventData.Payload?.ToArray() ?? [];
            string message;
            try { message = eventData.Message is { } format ? string.Format(CultureInfo.InvariantCulture, format, payload) : $"{eventData.EventName}: {string.Join(", ", payload)}"; }
            catch (FormatException) { message = $"{eventData.EventName}: {string.Join(", ", payload)}"; }
            // the first line: the payload carries the whole exception, stack trace and all
            message = message.Split('\n', 2)[0].TrimEnd('\r');
            if (message.Length > 500) message = message[..500];
            int more;
            lock (_gate)
            {
                var now = DateTimeOffset.UtcNow;
                if (now - _logged < Quiet) { _unlogged++; return; }
                (_logged, more, _unlogged) = (now, _unlogged, 0);
            }
            logger.LogWarning("the OTLP export failed ({More} more since the last report): {Message}", more, message);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException) { } // never in the exporter's way
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _log?.LogInformation("metrics over OTLP ({Protocol}) to {Endpoint}, every {Interval} ms", Telemetry.ProtocolOf(configuration) == OtlpExportProtocol.Grpc ? "grpc" : "http/protobuf",
            Telemetry.Destination(configuration), int.TryParse(configuration["OTEL_METRIC_EXPORT_INTERVAL"], CultureInfo.InvariantCulture, out var ms) ? ms : 60000);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
