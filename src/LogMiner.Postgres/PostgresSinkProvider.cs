using LogMiner.Hosting;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;

namespace LogMiner.Postgres;

/// <summary>
/// <c>LogMiner:Sink:Type</c> <c>postgres</c>, configured in <c>LogMiner:Sink:Postgres</c> (<see cref="PostgresSinkOptions"/>; docs/postgres.md). Its
/// checks before the start read the settings only: a standby calls them too, and must not touch the destination. The service's configuration gives it
/// the miner's name (<c>LogMiner:ServerName</c>), which owns the schema unless <c>LogMiner:Sink:Postgres:Owner</c> says otherwise.
/// </summary>
public sealed class PostgresSinkProvider(IConfiguration configuration) : ISinkProvider
{
    public string Type => "postgres";

    public ISink Create(IConfigurationSection section) => new PostgresSink(Options(section));

    public string? Problem(IConfigurationSection section)
    {
        try { _ = Options(section); return null; }
        catch (ArgumentException ex) { return ex.Message; }
    }

    public string? Describe(IConfigurationSection section) => Options(section).Describe();

    private PostgresSinkOptions Options(IConfigurationSection section)
    {
        ArgumentNullException.ThrowIfNull(section);
        return PostgresSinkOptions.Read(key => section[key], ServerName());
    }

    /// <summary>The miner's name as the SQL Server source reads it (on Windows the machine's name when it is not set).</summary>
    private string? ServerName() =>
        configuration["LogMiner:ServerName"] is { } name && !string.IsNullOrWhiteSpace(name) ? name : OperatingSystem.IsWindows() ? Environment.MachineName : null;
}
