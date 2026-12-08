using LogMiner.Sinks;

namespace LogMiner.Service;

/// <summary>
/// The service's own settings in the configuration section "LogMiner": which source and sink, the spool, probes and the health line. The source's
/// settings are in the same section: the SQL Server source's at its top (LogMiner.SqlServer.SqlServerSourceSettings), any other's under
/// LogMiner:Source:{Type}.
/// </summary>
public sealed class LogMinerSettings
{
    public SourceSettings Source { get; set; } = new();
    public SinkSettings Sink { get; set; } = new();
    public int HealthLogIntervalSeconds { get; set; } = 30;
    /// <summary>Port for probes and metrics over HTTP (/livez, /readyz, /metrics), e.g. in a pod; 0: none.</summary>
    public int HealthPort { get; set; }
    /// <summary>Address the probe port listens on: empty, every interface (what a pod needs: the kubelet and Prometheus come from outside); an IP
    /// address, that one only (127.0.0.1: this host alone, which Windows' firewall does not ask about).</summary>
    public string HealthAddress { get; set; } = "";

    /// <summary>Where the probe port listens: every interface (IPv6 with IPv4 mapped, where the system has it), or the address set; null when it is not
    /// an address.</summary>
    internal System.Net.IPAddress? HealthListenAddress =>
        string.IsNullOrWhiteSpace(HealthAddress) ? (System.Net.Sockets.Socket.OSSupportsIPv6 ? System.Net.IPAddress.IPv6Any : System.Net.IPAddress.Any)
        : System.Net.IPAddress.TryParse(HealthAddress.Trim(), out var address) ? address : null;
}

public sealed class SourceSettings
{
    /// <summary>Registered source provider type: "sqlserver", or one added by a plugin.</summary>
    public string Type { get; set; } = "sqlserver";
}

public sealed class SinkSettings
{
    /// <summary>Registered sink provider type: "nats-jetstream", "file", "null", or one added by a plugin.</summary>
    public string Type { get; set; } = "nats-jetstream";
    public SpoolSettings Spool { get; set; } = new();
}

public sealed class SpoolSettings
{
    public bool Enabled { get; set; }
    public string Directory { get; set; } = Path.Combine(AppContext.BaseDirectory, "state", "spool");
    /// <summary>Delivered: the SQL log is released only behind remote acknowledgements (required with State=SqlServer).
    /// Spooled: released behind the local fsync - only with State=File on the same durable volume.</summary>
    public SpoolAck AckOn { get; set; } = SpoolAck.Delivered;
    public long MaxBytes { get; set; } = 20L * 1024 * 1024 * 1024;
    public long SegmentBytes { get; set; } = 64L * 1024 * 1024;
}
