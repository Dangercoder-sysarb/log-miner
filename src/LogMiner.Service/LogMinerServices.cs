using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace LogMiner.Service;

public static class LogMinerServices
{
    /// <summary>
    /// The host: the worker that runs the source chosen by LogMiner:Source:Type into the sink chosen by LogMiner:Sink:Type, its metrics, and the probes.
    /// Sources and sinks are registered next to it, as ISourceProvider and ISinkProvider singletons (Program.cs registers the built-in ones).
    /// </summary>
    public static IServiceCollection AddLogMiner(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<LogMinerSettings>(configuration.GetSection("LogMiner"));
        services.AddMetrics();
        services.AddSingleton<LogMinerMetrics>();
        Telemetry.Add(services, configuration, ServerName(configuration));
        services.AddSingleton<CaptureWorker>();
        services.AddHostedService(s => s.GetRequiredService<CaptureWorker>());
        services.AddHostedService<HealthServer>();
        services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(30));
        return services;
    }

    /// <summary>The instance the SQL Server source captures, for the OTLP resource: LogMiner:ServerName, or its default on Windows (the machine's name).</summary>
    private static string? ServerName(IConfiguration configuration) =>
        configuration["LogMiner:ServerName"] is { } name && !string.IsNullOrWhiteSpace(name) ? name.Trim()
        : OperatingSystem.IsWindows() && string.Equals(configuration["LogMiner:Source:Type"] ?? "sqlserver", "sqlserver", StringComparison.OrdinalIgnoreCase) ? Environment.MachineName
        : null;
}
