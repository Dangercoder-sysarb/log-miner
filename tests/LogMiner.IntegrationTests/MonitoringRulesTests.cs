using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.RegularExpressions;
using LogMiner.Hosting;
using LogMiner.Service;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The alert rules (infra/monitoring) against what the service reports: the PrometheusRule of the kustomize component has the same groups, every metric
/// a rule names is one of the meter's, and promtool (LOGMINER_PROMTOOL; otherwise these pass trivially) checks the rules, runs their unit tests and lints
/// /metrics. No SQL Server, no NATS.
/// </summary>
public sealed partial class MonitoringRulesTests
{
    private static readonly string Root = FindRoot();

    private static string FindRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (File.Exists(Path.Combine(dir.FullName, "LogMiner.slnx"))) return dir.FullName;
        throw new InvalidOperationException("the repository is not above " + AppContext.BaseDirectory);
    }

    private static string Rules => Path.Combine(Root, "infra", "monitoring", "prometheus-rules.yaml");

    private static string Read(string path) => File.ReadAllText(path).Replace("\r\n", "\n", StringComparison.Ordinal);

    /// <summary>The PrometheusRule is the rules file's groups under spec, word for word (gen: indent them by two spaces).</summary>
    [Fact]
    public void The_PrometheusRule_has_the_rules_files_groups()
    {
        var plain = Read(Rules);
        var groups = plain[(plain.IndexOf("\ngroups:\n", StringComparison.Ordinal) + 1)..];
        var rule = Read(Path.Combine(Root, "infra", "k8s", "components", "monitoring", "prometheusrule.yaml"));
        var spec = rule[(rule.IndexOf("\nspec:\n", StringComparison.Ordinal) + "\nspec:\n".Length)..];
        Assert.Equal(groups, string.Join('\n', spec.Split('\n').Select(l => l.StartsWith("  ", StringComparison.Ordinal) ? l[2..] : l)));
        Assert.Contains("kind: PrometheusRule", rule, StringComparison.Ordinal);
    }

    [GeneratedRegex(@"\blogminer_[a-z0-9_]+")]
    private static partial Regex MetricName();

    /// <summary>Every metric a rule names is an instrument of the meter (a histogram's by its series), so that no alert waits for a name that never comes.</summary>
    [Fact]
    public void Every_metric_the_rules_name_is_reported()
    {
        var names = Instruments();
        var named = MetricName().Matches(Read(Rules)).Select(m => m.Value).Where(n => n != "logminer_server").Distinct().ToList(); // logminer_server: a label
        Assert.NotEmpty(named);
        Assert.All(named, n => Assert.True(names.Contains(n) || names.Contains(Regex.Replace(n, "_(bucket|sum|count)$", "")), $"{n} is not reported"));
    }

    /// <summary>The names of every instrument the service has once a source has said everything it can.</summary>
    private static HashSet<string> Instruments()
    {
        using var services = new ServiceCollection().AddMetrics().AddSingleton<LogMinerMetrics>().BuildServiceProvider();
        var metrics = services.GetRequiredService<LogMinerMetrics>();
        var log = new LogHoldSample(DateTimeOffset.UtcNow, 1, LogHolds.Reasons.ToDictionary(r => r, _ => 0), 0, null, 0, null, 0, "db", 1, null, TimeSpan.Zero);
        var status = new SourceStatus([new StreamStatus("db", StreamState.Idle)],
            SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(0, 0, 0, false, true, 0, 0, 0, TimeSpan.Zero, DateTimeOffset.UtcNow, TimeSpan.Zero)), new HeartbeatStatus(TimeSpan.FromSeconds(60)));
        metrics.Serve(() => SqlServerSource.LogMetrics(log));
        metrics.Phase = WorkerPhase.Active;
        metrics.Observe(new Reporting(status), new Sink());
        _ = metrics.Prometheus();
        var names = new HashSet<string>(StringComparer.Ordinal);
        using var listener = new MeterListener { InstrumentPublished = (i, _) => { if (ReferenceEquals(i.Meter, metrics.Meter)) lock (names) names.Add(i.Name); } };
        listener.Start();
        return names;
    }

    private sealed class Reporting(SourceStatus status) : ISource
    {
        public SourceStatus Status => status;
        public Task<int?> StartAsync(ISink sink, ISourceHost host, CancellationToken ct) => Task.FromResult<int?>(null);
        public Task CheckAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync() => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class Sink : ISink
    {
        public string Name => "sink";
        public SinkHealth Health => new(Name, true);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => ValueTask.FromResult(Task.CompletedTask);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static string? Promtool => Environment.GetEnvironmentVariable("LOGMINER_PROMTOOL") is { Length: > 0 } p && File.Exists(p) ? p : null;

    private static (int Exit, string Output) Run(string promtool, string arguments, string workingDirectory, string? input = null)
    {
        var info = new ProcessStartInfo(promtool, arguments)
        {
            WorkingDirectory = workingDirectory, UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = input is not null, CreateNoWindow = true,
        };
        using var p = Process.Start(info)!;
        if (input is not null) { p.StandardInput.Write(input); p.StandardInput.Close(); }
        var output = p.StandardOutput.ReadToEndAsync();
        var error = p.StandardError.ReadToEndAsync();
        p.WaitForExit();
        return (p.ExitCode, output.Result + error.Result);
    }

    /// <summary>promtool check rules, and the rules' unit tests (prometheus-rules.test.yaml: which alerts fire when, with what labels and text).</summary>
    [Fact]
    public void Promtool_checks_the_rules_and_runs_their_tests()
    {
        if (Promtool is not { } promtool) return;
        var dir = Path.GetDirectoryName(Rules)!;
        var (exit, output) = Run(promtool, "check rules prometheus-rules.yaml", dir);
        Assert.True(exit == 0, output);
        (exit, output) = Run(promtool, "test rules prometheus-rules.test.yaml", dir);
        Assert.True(exit == 0, output);
    }

    /// <summary>promtool's lint of /metrics as the service serves it with everything there is to say (names, units, help, types).</summary>
    [Fact]
    public void Promtool_lints_the_metrics()
    {
        if (Promtool is not { } promtool) return;
        using var services = new ServiceCollection().AddMetrics().AddSingleton<LogMinerMetrics>().BuildServiceProvider();
        var metrics = services.GetRequiredService<LogMinerMetrics>();
        var log = new LogHoldSample(DateTimeOffset.UtcNow, 2, LogHolds.Reasons.ToDictionary(r => r, _ => 1), 10, "a", 8, "b", 0.5, "b", 3600, "a", TimeSpan.FromMinutes(3));
        var status = new SourceStatus([new StreamStatus("a", StreamState.Running, EventsPublished: 3, LastPublishedAt: DateTimeOffset.UtcNow, PublishLag: TimeSpan.FromSeconds(1), PublishLagAt: DateTimeOffset.UtcNow)],
            SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(1, 1, 1, true, false, 5, 6, 7, TimeSpan.FromSeconds(9), DateTimeOffset.UtcNow, TimeSpan.FromSeconds(2), NotCompared: 1)), new HeartbeatStatus(TimeSpan.FromSeconds(60), 3, 1));
        metrics.Serve(() => SqlServerSource.LogMetrics(log));
        metrics.Phase = WorkerPhase.Active;
        metrics.Observe(new Reporting(status), new Sink());
        _ = metrics.Prometheus(); // listening from now on
        metrics.Published(TimeSpan.FromMilliseconds(30));
        var text = metrics.Prometheus();
        Assert.Contains("logminer_publish_lag_seconds_bucket", text, StringComparison.Ordinal);
        var (exit, output) = Run(promtool, "check metrics", Root, text);
        Assert.True(exit == 0 && output.Trim().Length == 0, output);
    }
}
