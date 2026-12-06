using System.Globalization;
using Xunit;
using Xunit.Abstractions;

namespace LogMiner.IntegrationTests;

/// <summary>What the real service's /metrics and health line say about the engine and the log, against the lab server.</summary>
public sealed class MonitoringTests(ITestOutputHelper output)
{
    private static async Task<(int Status, string Body)> GetAsync(int port, string path)
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(10) };
        try { using var r = await http.GetAsync(new Uri($"http://127.0.0.1:{port}{path}")); return ((int)r.StatusCode, await r.Content.ReadAsStringAsync()); }
        catch (HttpRequestException ex) { return (0, ex.Message); }
    }

    /// <summary>The value of a metric without labels (or with exactly these), or null when /metrics does not have it.</summary>
    internal static double? Metric(string metrics, string name, string labels = "") =>
        metrics.Split('\n').FirstOrDefault(l => l.StartsWith(name + labels + " ", StringComparison.Ordinal)) is { } line
            ? double.Parse(line[(name.Length + labels.Length + 1)..], CultureInfo.InvariantCulture) : null;

    /// <summary>Until /metrics says what <paramref name="holds"/> asks for, keeping the service running meanwhile.</summary>
    private static async Task<string> UntilMetricsAsync(ServiceRig rig, int port, Func<string, bool> holds, string what, int seconds = 60)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var body = "";
        while (sw.Elapsed < TimeSpan.FromSeconds(seconds))
        {
            rig.KeepRunning();
            if (await GetAsync(port, "/metrics") is (200, var b))
            {
                body = b;
                if (holds(body)) return body;
            }
            await Task.Delay(250);
        }
        Assert.Fail($"{what}: not in /metrics after {seconds} s\n{body}\n{rig.Tail()}");
        return body;
    }

    /// <summary>
    /// A database reverted to a snapshot while the service runs: a new recovery fork, so its saved position is of another incarnation, and the engine
    /// records the gap itself (before the database's new stream begins). /metrics and the health line count it like every other gap.
    /// </summary>
    [Fact]
    public async Task A_gap_the_engine_records_itself_is_counted()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "gc");
        var snapshot = $"lm_it_gcsnap_{rig.Tag}";
        var port = ServiceRig.FreePort();
        try
        {
            await rig.CreateStateAsync();
            var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
            rig.StartNats();
            rig.StartService(("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"));
            await Scenario.InsertAsync(a, 1);
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, 1), "the first row");
            var data = (string)(await ThrowawayLab.ScalarAsync("SELECT name FROM sys.database_files WHERE type = 0", a))!;
            var path = (string)(await ThrowawayLab.ScalarAsync("SELECT CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath'))"))!;
            await TestServer.ExecAsync($"CREATE DATABASE [{snapshot}] ON (NAME = N'{data}', FILENAME = N'{path}{snapshot}.ss') AS SNAPSHOT OF [{a}];");
            await Scenario.InsertAsync(a, 2);
            await rig.UntilStoredAsync(m => Scenario.Has(m, a, 2), "the change after the snapshot");
            await WholeServerRestoreTests.CaughtUpAsync(rig, a);
            await TestServer.ExecAsync($"ALTER DATABASE [{a}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; RESTORE DATABASE [{a}] FROM DATABASE_SNAPSHOT = N'{snapshot}'; ALTER DATABASE [{a}] SET MULTI_USER; DROP DATABASE [{snapshot}];");
            var sw = System.Diagnostics.Stopwatch.StartNew();
            List<string> gaps;
            while ((gaps = await rig.GapsAsync(a)).Count == 0)
            {
                Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60), $"no gap recorded for the reverted database\n{rig.Tail()}");
                rig.KeepRunning();
                await Task.Delay(250);
            }
            output.WriteLine($"recorded: {string.Join(" | ", gaps)}");
            var metrics = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_gaps_total") >= gaps.Count, $"logminer_gaps_total counts the {gaps.Count} recorded gap(s)", 15);
            output.WriteLine($"logminer_gaps_total {Metric(metrics, "logminer_gaps_total")}");
            for (var i = 0; i < 40 && !rig.Output.Contains("gap(s) detected since start", StringComparison.Ordinal); i++) await Task.Delay(250);
            Assert.Contains("gap(s) detected since start", rig.Output, StringComparison.Ordinal);
        }
        finally
        {
            await TestServer.ExecAsync($"IF DB_ID(N'{snapshot}') IS NOT NULL DROP DATABASE [{snapshot}];"); // a snapshot cannot be set to single user
        }
    }
}
