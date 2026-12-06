using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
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

    /// <summary>What would keep the export from ever working (the service then stops with exit code 2 and names the variable), or null.</summary>
    public static string? Problem(IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        if (!Enabled(configuration)) return null;
        foreach (var key in new[] { Endpoint, MetricsEndpoint })
            if (Setting(configuration, key) is { } value && !(Uri.TryCreate(value, UriKind.Absolute, out var uri) && (uri.Scheme == Uri.UriSchemeHttp || uri.Scheme == Uri.UriSchemeHttps)))
                return $"{key} '{value}' is not an http:// or https:// address";
        foreach (var key in new[] { Protocol, MetricsProtocol })
            if (Setting(configuration, key) is { } value && value is not ("grpc" or "http/protobuf"))
                return $"{key} '{value}' is not supported: grpc or http/protobuf";
        return null;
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
                // the defaults first: OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES (the environment's detector) override them
                resource.Clear()
                    .AddService("logminer", serviceVersion: LogMinerMetrics.Version, autoGenerateServiceInstanceId: false, serviceInstanceId: Environment.MachineName)
                    .AddTelemetrySdk()
                    .AddEnvironmentVariableDetector();
                if (server is not null) resource.AddAttributes([new("logminer.server", server)]);
            })
            .WithMetrics(metrics => metrics
                .AddMeter(LogMinerMetrics.MeterName, "System.Runtime")
                .AddOtlpExporter((exporter, _) =>
                {
                    // the specification's default protocol, which Prometheus' OTLP receiver speaks (the .NET SDK's own default is grpc)
                    var protocol = Setting(configuration, MetricsProtocol) ?? Setting(configuration, Protocol);
                    exporter.Protocol = protocol == "grpc" ? OtlpExportProtocol.Grpc : OtlpExportProtocol.HttpProtobuf;
                    // the metrics' own variables (the SDK reads them only for UseOtlpExporter, which would export the log as well); an endpoint set here is
                    // used as it is given, as the specification has it for these
                    if (Setting(configuration, MetricsEndpoint) is { } endpoint && Uri.TryCreate(endpoint, UriKind.Absolute, out var uri)) exporter.Endpoint = uri;
                    if (Setting(configuration, "OTEL_EXPORTER_OTLP_METRICS_HEADERS") is { } headers) exporter.Headers = headers;
                    if (int.TryParse(Setting(configuration, "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT"), System.Globalization.CultureInfo.InvariantCulture, out var timeout)) exporter.TimeoutMilliseconds = timeout;
                }));
    }
}
