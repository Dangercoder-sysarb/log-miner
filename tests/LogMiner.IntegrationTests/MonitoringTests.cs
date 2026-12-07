using System.Globalization;
using Microsoft.Data.SqlClient;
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

    /// <summary>The sum of a metric's values over its label sets (null: it has none).</summary>
    internal static double? Sum(string metrics, string name)
    {
        var values = metrics.Split('\n').Where(l => l.StartsWith(name + "{", StringComparison.Ordinal) || l.StartsWith(name + " ", StringComparison.Ordinal))
            .Select(l => double.Parse(l[(l.LastIndexOf(' ') + 1)..], CultureInfo.InvariantCulture)).ToList();
        return values.Count == 0 ? null : values.Sum();
    }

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

    private const double Megabyte = 1024 * 1024;

    /// <summary>
    /// Log held by REPLICATION, in size and for how long, on the active instance and on a standby whose active instance is stuck (here: gone, and its lease
    /// held by the test): nobody reads, so the log of a database in SIMPLE recovery keeps everything since its oldest unreleased transaction, and the standby,
    /// sampling the same DMV, says so. Once it takes over and releases, the log is held no more. The FULL database's last log backup has an age that a log
    /// backup resets.
    /// </summary>
    [Fact]
    public async Task Log_held_by_replication_shows_in_size_and_age_also_on_a_standby()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "lh");
        var (port, other) = (ServiceRig.FreePort(), ServiceRig.FreePort());
        await rig.CreateStateAsync();
        var simple = await rig.CreateDatabaseAsync(Scenario.Ddl + " CREATE TABLE dbo.wide (id int NOT NULL PRIMARY KEY, pad char(4000) NOT NULL);", "t", "tick", "wide");
        await TestServer.ExecAsync($"ALTER DATABASE [{simple}] SET RECOVERY SIMPLE;");
        var full = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick"); // FULL, a full backup, never a log backup
        rig.StartNats();
        (string, string)[] probes = [("HealthAddress", "127.0.0.1"), ("HoldCheckIntervalSeconds", "1"), ("MaxHeldLogMb", "1")];
        rig.StartService([("HealthPort", port.ToString(CultureInfo.InvariantCulture)), .. probes]);
        string Reason(string reason) => $"{{reason=\"{reason}\"}}";

        // the active instance: both databases' logs by what they wait on, the age of the FULL one's last log backup (as old as the database), the release lag
        var active = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_active") == 1 && Sum(m, "logminer_log_wait_databases") == 2 && Metric(m, "logminer_release_lag_max_seconds") is not null,
            "the log of both databases in the active instance's /metrics");
        for (var i = 1; i <= 20; i++) await Scenario.InsertAsync(simple, i);
        await rig.UntilStoredAsync(m => Scenario.Has(m, simple, 20), "the rows");
        active = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_publish_lag_max_seconds") is not null && m.Contains("logminer_publish_lag_seconds_count ", StringComparison.Ordinal), "the publish lag");
        // the FULL database's last backup (its full backup when it was made: that counts, measured) gets older
        active = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_log_backup_age_max_seconds") >= 5, "the last log backup gets older");
        var backupAge = Metric(active, "logminer_log_backup_age_max_seconds");
        output.WriteLine($"active: {Reasons(active)}; last log backup {backupAge} s ago; release lag {Metric(active, "logminer_release_lag_max_seconds")} s; publish lag {Metric(active, "logminer_publish_lag_max_seconds")} s, " +
                         $"{Metric(active, "logminer_publish_lag_seconds_count")} batches, sum {Metric(active, "logminer_publish_lag_seconds_sum")} s; lease acquired {Metric(active, "logminer_lease_acquired_timestamp_seconds")}");
        Assert.InRange(backupAge ?? -1, 0, 3600);
        Assert.InRange(Metric(active, "logminer_release_lag_max_seconds") ?? -1, 0, 30);
        Assert.InRange(Metric(active, "logminer_publish_lag_max_seconds") ?? -1, 0, 60);
        Assert.NotNull(Metric(active, "logminer_lease_acquired_timestamp_seconds"));
        await TestServer.ExecAsync($"BACKUP LOG [{full}] TO DISK = 'NUL';");
        active = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_log_backup_age_max_seconds") < 3, "a log backup makes the age young again");
        output.WriteLine($"after a log backup of {full}: {Metric(active, "logminer_log_backup_age_max_seconds")} s");

        // stuck: the active instance is gone and its lease held. The standby says what the log looks like
        rig.StopService();
        await using var lease = new SqlConnection(TestServer.ConnectionString(rig.State) + ";Pooling=false");
        await lease.OpenAsync();
        await using (var take = new SqlCommand("DECLARE @r int; EXEC @r = sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 15000; SELECT @r;", lease))
        {
            take.Parameters.AddWithValue("@res", $"logminer:{rig.ServerName}");
            Assert.True(Convert.ToInt32(await take.ExecuteScalarAsync(), CultureInfo.InvariantCulture) >= 0, "the test could not take the lease");
        }
        rig.StartStandby(("HealthPort", other.ToString(CultureInfo.InvariantCulture)));
        var standby = await UntilMetricsAsync(rig, other, m => Metric(m, "logminer_standby") == 1 && Sum(m, "logminer_log_wait_databases") == 2, "the standby samples the log");
        Assert.Null(Metric(standby, "logminer_release_lag_max_seconds")); // nothing of an engine
        Assert.Null(Metric(standby, "logminer_databases"));
        // nobody reads: captured changes (2 MB of row images in 25 transactions) hold the log by REPLICATION
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await TestServer.ExecAsync("DECLARE @i int = 0, @j int; WHILE @i < 500 BEGIN BEGIN TRAN; SET @j = 0; WHILE @j < 20 BEGIN INSERT dbo.wide (id, pad) VALUES (@i + @j, 'x'); SET @j += 1; END; COMMIT; SET @i += 20; END; " +
                                   "INSERT dbo.t (id, v, n) VALUES (1599, N'after', 1599);", simple);
        standby = await UntilMetricsAsync(rig, other, m => Metric(m, "logminer_log_replication_held_max_bytes") > Megabyte && Metric(m, "logminer_log_held_over_limit_max_seconds") >= 5,
            "more than MaxHeldLogMb held by REPLICATION, for 5 s and more, in the standby's /metrics", 90);
        output.WriteLine($"standby, {sw.Elapsed.TotalSeconds:F0} s after the writes: {Reasons(standby)}; REPLICATION holds {Metric(standby, "logminer_log_replication_held_bytes") / Megabyte:F1} MB, " +
                         $"the most {Metric(standby, "logminer_log_replication_held_max_bytes") / Megabyte:F1} MB, over the limit for {Metric(standby, "logminer_log_held_over_limit_max_seconds")} s; " +
                         $"the fullest log {Metric(standby, "logminer_log_used_max_ratio"):P0}");
        Assert.True(Metric(standby, "logminer_log_wait_databases", Reason("replication")) >= 1, Reasons(standby));
        // and names the database in its own log: the active instance, whose health line names it otherwise, is not there to
        var named = $"over 1 MB for the longest: {simple}";
        string StandbyLog() { lock (rig.StandbyOutput) return rig.StandbyOutput.ToString(); }
        for (var i = 0; i < 40 && !StandbyLog().Contains(named, StringComparison.Ordinal); i++) await Task.Delay(250);
        Assert.True(StandbyLog().Contains(named, StringComparison.Ordinal), $"'{named}' is not in the standby's log\n{StandbyLog()[Math.Max(0, StandbyLog().Length - 4000)..]}");
        output.WriteLine(StandbyLog().Split('\n').Last(l => l.Contains(named, StringComparison.Ordinal)).Trim());

        // the lease is free: the standby takes over, publishes and releases, and a checkpoint truncates what was held
        await lease.CloseAsync();
        await UntilMetricsAsync(rig, other, m => Metric(m, "logminer_active") == 1, "the standby takes over");
        await rig.UntilStoredAsync(m => Scenario.Has(m, simple, 1599), "the rows written while nobody read", 120);
        sw.Restart();
        for (var i = 0; i < 120; i++)
        {
            // the bookmarks move on, what lies behind them is released, and a checkpoint (a log backup) truncates it. (Without a captured change a quiet
            // database kept 3 MB here for the minute this was tried, when only the position saved before a catch-up was made releasable: the log began
            // before the bookmark's VLF, so the hold check did not release it either. The test below is that case)
            await TestServer.ExecAsync("INSERT dbo.tick DEFAULT VALUES; CHECKPOINT;", simple);
            await TestServer.ExecAsync($"INSERT dbo.tick DEFAULT VALUES; BACKUP LOG [{full}] TO DISK = 'NUL';", full);
            var now = (await GetAsync(other, "/metrics")).Body;
            if (Metric(now, "logminer_log_held_over_limit_max_seconds") == 0 && Metric(now, "logminer_log_replication_held_max_bytes") < Megabyte)
            {
                output.WriteLine($"released and truncated {sw.Elapsed.TotalSeconds:F1} s after the takeover: {Reasons(now)}; REPLICATION holds {Metric(now, "logminer_log_replication_held_max_bytes") / Megabyte:F2} MB at most");
                return;
            }
            await Task.Delay(500);
        }
        Assert.Fail($"the log is still held after the takeover\n{(await GetAsync(other, "/metrics")).Body}\n{rig.StandbyOutput}");
    }

    /// <summary>
    /// One instance whose destination is not there: every run fails as it starts and starts over, with pauses of 1, 2, 4, 8, 16 and 30 s. The log of the
    /// databases is in /metrics all the time (every attempt samples it as it starts; the provider serves it between runs too), when it may grow most.
    /// </summary>
    [Fact]
    public async Task The_log_is_reported_while_the_run_starts_over()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "lr");
        var port = ServiceRig.FreePort();
        await rig.CreateStateAsync();
        await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        rig.StartService(("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"), ("HoldCheckIntervalSeconds", "1")); // no NATS
        await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_runs_failed_total") >= 1, "a run fails");
        var (polls, retrying, missing) = (0, 0, new List<string>());
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (sw.Elapsed < TimeSpan.FromSeconds(45)) // past the 16 s and into the 30 s pause
        {
            var ready = await GetAsync(port, "/readyz");
            var metrics = (await GetAsync(port, "/metrics")).Body;
            polls++;
            if (ready.Body.StartsWith("Retrying", StringComparison.Ordinal)) retrying++;
            if (Sum(metrics, "logminer_log_wait_databases") != 1) missing.Add($"{sw.Elapsed.TotalSeconds:F1} s ({ready.Body.Trim()}): {Sum(metrics, "logminer_log_wait_databases")}");
            await Task.Delay(500);
        }
        var final = (await GetAsync(port, "/metrics")).Body;
        output.WriteLine($"{polls} polls, {retrying} of them while Retrying; {Metric(final, "logminer_runs_failed_total")} runs failed; the log missing in {missing.Count}: {string.Join("; ", missing)}");
        Assert.True(retrying > polls / 2, $"the run was not retrying most of the time ({retrying} of {polls})");
        Assert.Empty(missing);
        Assert.Equal(0, Metric(final, "logminer_active"));
    }

    /// <summary>
    /// Push switched off by setting (Signal:Push=false: no ALTER ANY EVENT SESSION granted, or polling on purpose): the instance never pushes, so a gauge of 0
    /// would only keep LogMinerDoorbellPolling firing for as long as it runs. It is not reported then; with push on, 0 still says that push does not work.
    /// </summary>
    [Fact]
    public async Task Without_push_by_setting_the_doorbell_gauge_is_not_reported()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "dp");
        var port = ServiceRig.FreePort();
        await rig.CreateStateAsync();
        var db = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        rig.StartNats();
        rig.StartService(("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"), ("Signal__Push", "false"));
        await Scenario.InsertAsync(db, 1);
        await rig.UntilStoredAsync(m => Scenario.Has(m, db, 1), "the first row");
        var metrics = await UntilMetricsAsync(rig, port, m => Metric(m, "logminer_active") == 1 && Metric(m, "logminer_databases") == 1, "the active instance");
        output.WriteLine($"doorbell lines: {string.Join(" | ", metrics.Split('\n').Where(l => l.StartsWith("logminer_doorbell", StringComparison.Ordinal)))}");
        Assert.Null(Metric(metrics, "logminer_doorbell_pushing"));
    }

    private static string Reasons(string metrics) => string.Join(", ", new[] { "replication", "log_backup", "active_transaction", "other", "nothing" }
        .Select(r => $"{r} {Metric(metrics, "logminer_log_wait_databases", $"{{reason=\"{r}\"}}")}"));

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
            for (var i = 0; i < 40 && !rig.Output.Contains("gap(s) recorded in this run", StringComparison.Ordinal); i++) await Task.Delay(250);
            Assert.Contains("gap(s) recorded in this run", rig.Output, StringComparison.Ordinal);
        }
        finally
        {
            await TestServer.ExecAsync($"IF DB_ID(N'{snapshot}') IS NOT NULL DROP DATABASE [{snapshot}];"); // a snapshot cannot be set to single user
        }
    }
    /// <summary>
    /// A position beyond the end of the database's log, as a position kept elsewhere is after a whole-server restore (the state database did not go back
    /// with the server): the next run compares before anything is sent, finds that the database went back without a new incarnation, records a Broken gap
    /// and goes on as a new generation of its stream. /metrics and the health line count that gap like every other (the metrics review fixed this for the
    /// engine's own gaps; the reconciliation's came with the merge). Here the position is put beyond the end by hand while the service is stopped: what
    /// WholeServerRestoreTests does with a copy of the server's disks, without Docker.
    /// </summary>
    [Fact]
    public async Task A_gap_of_a_server_that_went_back_is_counted()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "gw");
        var port = ServiceRig.FreePort();
        await rig.CreateStateAsync();
        var a = await rig.CreateDatabaseAsync(Scenario.Ddl, "t", "tick");
        rig.StartNats();
        rig.StartService(("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"));
        await Scenario.InsertAsync(a, 1);
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 1), "the first row");
        await WholeServerRestoreTests.CaughtUpAsync(rig, a);
        rig.StopService();
        var before = (await rig.GapsAsync(a)).Count; // recorded by the first process (its counter is gone with it)
        var (_, end, _, _, _) = await ThrowawayLab.LogAsync(a);
        var beyond = Convert.ToHexString(new Lsn(end.Vlf + 1000, 16, 1).ToBinary());
        await TestServer.ExecAsync($"UPDATE dbo.checkpoints SET restart_lsn = 0x{beyond}, commit_lsn = 0x{beyond}, held = 0 WHERE server_name = N'{rig.ServerName}' AND database_name = N'{a}';", rig.State);
        rig.StartService(("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"));
        var sw = System.Diagnostics.Stopwatch.StartNew();
        List<string> gaps;
        while (!(gaps = await rig.GapsAsync(a)).Any(g => g.Contains("put back to an earlier state", StringComparison.Ordinal)))
        {
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60), $"no gap recorded for the database whose position is beyond its log\n{rig.Tail()}");
            rig.KeepRunning();
            await Task.Delay(250);
        }
        // every gap this process recorded is counted, the reconciliation's among them: the counter comes to what the table has (reading from where the log
        // begins records gaps of its own, the tables captured from some point on: a counter that is short of the reconciliation's gap is short for good)
        double? counted = null;
        sw.Restart();
        while (true)
        {
            gaps = await rig.GapsAsync(a);
            if (await GetAsync(port, "/metrics") is (200, var body) && (counted = Metric(body, "logminer_gaps_total")) == gaps.Count - before) break;
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(20), $"logminer_gaps_total is {counted}, but this process recorded {gaps.Count - before} gap(s): {string.Join(" | ", gaps.Skip(before))}\n{rig.Tail()}");
            rig.KeepRunning();
            await Task.Delay(250);
        }
        output.WriteLine($"recorded: {string.Join(" | ", gaps)}");
        output.WriteLine($"logminer_gaps_total {counted}");
        // the new generation goes on: a change after it arrives
        await Scenario.InsertAsync(a, 2);
        await rig.UntilStoredAsync(m => Scenario.Has(m, a, 2), "the change after the new generation began");
        for (var i = 0; i < 40 && !rig.Output.Contains("gap(s) recorded in this run", StringComparison.Ordinal); i++) await Task.Delay(250);
        Assert.Contains("gap(s) recorded in this run", rig.Output, StringComparison.Ordinal);
    }

    /// <summary>
    /// A database that goes quiet after a catch-up saved in one checkpoint (a restart here; a takeover is the same): what the catch-up read is released
    /// without a new transaction, up to the transaction before the newest; the newest (the bookmark) holds less than MaxHeldLogMb here (the hold check
    /// releases it when it holds more and the log begins in its VLF). SIMPLE recovery, so that a checkpoint truncates what is released; 4 MB of rows in 50
    /// transactions written while the service was stopped, checkpoints 3 s apart (the catch-up was saved in one or two: before, the held log fell once, from
    /// 9.2 to 6.6 MB, as a second checkpoint made the first releasable). Before, only the position saved before the restart was made releasable: the
    /// catch-up's log was held by REPLICATION until the database's next captured change, and the hold check did not release the bookmark, since the log
    /// began before its VLF (measured: 9.2 MB held, still 6.6 MB 90 s after the catch-up; after: 0.4 MB 12 s after it).
    /// </summary>
    [Fact]
    public async Task The_log_of_a_database_that_went_quiet_after_a_catch_up_is_released_without_a_new_transaction()
    {
        await using var rig = new ServiceRig(ThrowawayLab.RequireNats(), "lq");
        var port = ServiceRig.FreePort();
        await rig.CreateStateAsync();
        var db = await rig.CreateDatabaseAsync(Scenario.Ddl + " CREATE TABLE dbo.wide (id int NOT NULL PRIMARY KEY, pad char(4000) NOT NULL);", "t", "tick", "wide");
        await TestServer.ExecAsync($"ALTER DATABASE [{db}] SET RECOVERY SIMPLE;");
        rig.StartNats();
        (string, string)[] settings = [("HealthPort", port.ToString(CultureInfo.InvariantCulture)), ("HealthAddress", "127.0.0.1"), ("HoldCheckIntervalSeconds", "1"), ("MaxHeldLogMb", "1"),
                                       ("CheckpointIntervalMs", "3000")];
        rig.StartService(settings);
        await Scenario.InsertAsync(db, 1);
        await rig.UntilStoredAsync(m => Scenario.Has(m, db, 1), "the first row");
        await WholeServerRestoreTests.CaughtUpAsync(rig, db);
        rig.StopService();
        // while nobody reads: 50 transactions of 20 rows of 4 KB, then one captured change; then quiet
        await TestServer.ExecAsync("DECLARE @i int = 0, @j int; WHILE @i < 1000 BEGIN BEGIN TRAN; SET @j = 0; WHILE @j < 20 BEGIN INSERT dbo.wide (id, pad) VALUES (@i + @j, 'x'); SET @j += 1; END; COMMIT; SET @i += 20; END; " +
                                   "INSERT dbo.t (id, v, n) VALUES (2, N'last', 2); CHECKPOINT;", db);
        var written = await ThrowawayLab.LogAsync(db);
        output.WriteLine($"written while stopped: {written.ActiveMb:F1} MB active, waits on {written.Wait}");
        rig.StartService(settings);
        await rig.UntilStoredAsync(m => Scenario.Has(m, db, 2), "the rows written while nobody read", 120);
        await WholeServerRestoreTests.CaughtUpAsync(rig, db);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var seen = new List<string>();
        var (lastWait, lastMb) = ("", -1.0);
        while (sw.Elapsed < TimeSpan.FromSeconds(90))
        {
            rig.KeepRunning();
            await TestServer.ExecAsync("CHECKPOINT;", db); // no captured change: only what SIMPLE recovery does with the log
            var log = await ThrowawayLab.LogAsync(db);
            var metrics = (await GetAsync(port, "/metrics")).Body;
            var line = $"{sw.Elapsed.TotalSeconds:F0} s: {log.Wait}, {log.ActiveMb:F1} MB active; REPLICATION holds {Metric(metrics, "logminer_log_replication_held_max_bytes") / Megabyte:F2} MB";
            if (log.Wait != lastWait || Math.Abs(log.ActiveMb - lastMb) >= 0.5) { seen.Add(line); (lastWait, lastMb) = (log.Wait, log.ActiveMb); }
            if (log.Wait != "REPLICATION" || log.ActiveMb < 1)
            {
                output.WriteLine(string.Join("\n", seen));
                output.WriteLine($"released without a new transaction {sw.Elapsed.TotalSeconds:F1} s after the catch-up: {log.Wait}, {log.ActiveMb:F2} MB active");
                return;
            }
            await Task.Delay(500);
        }
        Assert.Fail($"the log is still held by REPLICATION 90 s after the catch-up, with no new transaction:\n{string.Join("\n", seen)}\n{rig.Tail()}");
    }
}
