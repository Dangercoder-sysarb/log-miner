using System.Collections.Concurrent;
using System.Diagnostics;
using LogMiner.Capture;
using LogMiner.Hosting;
using LogMiner.Sinks;
using LogMiner.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Xunit;

namespace LogMiner.IntegrationTests;

/// <summary>
/// The check for availability groups and failover cluster instances (docs/design.md): at the start of every run and every few minutes while it lasts, never in
/// the way of it. Without a server: each line once per process, the gauge of the last check, a check that throws, does not answer, or is cut short by the process
/// stopping, and a run's checks: asked again with the databases of the moment, tried again sooner after a failure, which is said once. On the lab: a server
/// without availability groups says nothing and counts 0, a run whose check fails (a forced error, a statement that does not come back) captures as before, and
/// an included database that is not online is checked, with the run's own gauge.
/// </summary>
public sealed class AvailabilityGroupTests : IAsyncLifetime
{
    private readonly string _tag = Guid.NewGuid().ToString("N")[..8];
    private readonly List<string> _databases = [];

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var db in _databases) await TestServer.DropDatabaseAsync(db);
    }

    /// <summary>What was logged, by level.</summary>
    private sealed class Lines : ILoggerProvider, ILogger
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Text)> _lines = new();
        public bool Throw { get; init; }
        public IReadOnlyList<(LogLevel Level, string Text)> All => [.. _lines];
        public IReadOnlyList<(LogLevel Level, string Text)> About(string text) => [.. _lines.Where(l => l.Text.Contains(text, StringComparison.OrdinalIgnoreCase))];
        public override string ToString() => string.Join('\n', _lines.Select(l => $"{l.Level}: {l.Text}"));
        public ILogger CreateLogger(string categoryName) => this;
        public void Dispose() { }
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (Throw) throw new InvalidOperationException("the logger is broken");
            _lines.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    private static AvailabilityAnswer InGroup(params string[] databases) => new(true, false, databases, false);

    /// <summary>Two runs of one process against an instance whose groups hold a captured database: its error once, the count at every check.</summary>
    [Fact]
    public async Task Each_line_is_written_once_per_process_and_the_gauge_is_the_last_checks()
    {
        var answer = InGroup("tenant_1", "other");
        var check = new AvailabilityGroupCheck((_, _) => Task.FromResult(answer), TimeSpan.FromSeconds(5));
        Assert.Null(check.InAvailabilityGroup); // nothing asked yet: not known
        var lines = new Lines();
        await check.RunAsync(["tenant_1", "tenant_2"], "logminer", lines, CancellationToken.None);
        var error = Assert.Single(lines.All);
        Assert.Equal(LogLevel.Error, error.Level);
        Assert.StartsWith("tenant_1 is IN AN AVAILABILITY GROUP", error.Text, StringComparison.Ordinal);
        Assert.Equal(1, check.InAvailabilityGroup);
        answer = InGroup("tenant_1", "tenant_2");
        await check.RunAsync(["tenant_1", "tenant_2"], "logminer", lines, CancellationToken.None);
        Assert.Equal(2, lines.All.Count); // tenant_2's, not tenant_1's again
        Assert.StartsWith("tenant_2 is IN AN AVAILABILITY GROUP", lines.All[1].Text, StringComparison.Ordinal);
        Assert.Equal(2, check.InAvailabilityGroup);
    }

    /// <summary>A check that throws (a permission, a connection) is a warning every time, and the gauge is not known until a check answers again: a count from
    /// before would say more than is known.</summary>
    [Fact]
    public async Task A_check_that_throws_is_a_warning_every_time_and_the_gauge_is_not_known()
    {
        var fail = false;
        var check = new AvailabilityGroupCheck((_, _) => fail ? throw new InvalidOperationException("forced") : Task.FromResult(InGroup("tenant_1")), TimeSpan.FromSeconds(5));
        var lines = new Lines();
        await check.RunAsync(["tenant_1"], null, lines, CancellationToken.None);
        Assert.Equal(1, check.InAvailabilityGroup);
        fail = true;
        await check.RunAsync(["tenant_1"], null, lines, CancellationToken.None);
        await check.RunAsync(["tenant_1"], null, lines, CancellationToken.None);
        var warnings = lines.About("could not check for availability groups");
        Assert.Equal(2, warnings.Count);
        Assert.All(warnings, w => Assert.Equal(LogLevel.Warning, w.Level));
        Assert.StartsWith("could not check for availability groups: forced.", warnings[0].Text, StringComparison.Ordinal);
        Assert.Null(check.InAvailabilityGroup);
        // a task that faults is the same as a delegate that throws
        var faulted = new AvailabilityGroupCheck((_, _) => Task.FromException<AvailabilityAnswer>(new TimeoutException("SqlClient's own")), TimeSpan.FromSeconds(5));
        await faulted.RunAsync(["tenant_1"], null, lines, CancellationToken.None);
        Assert.Contains(lines.About("could not check"), w => w.Text.Contains("SqlClient's own", StringComparison.Ordinal));
    }

    /// <summary>
    /// A run asks again: tenant_2 comes online (it is captured from then on) and is in a group, tenant_3 joins a group during the run. Each is reported at the
    /// next check, which asks with the databases of that moment, and each check's count goes to the run's gauge; the run ending ends its checks. Found by a
    /// review: asked once at the start of a run, neither was reported in that run.
    /// </summary>
    [Fact]
    public async Task A_run_asks_again_with_the_databases_of_the_moment()
    {
        var (answer, databases) = (InGroup("tenant_1", "tenant_2"), new[] { "tenant_1", "tenant_3" });
        var asked = 0;
        var check = new AvailabilityGroupCheck((_, _) => { Interlocked.Increment(ref asked); return Task.FromResult(Volatile.Read(ref answer)); }, TimeSpan.FromSeconds(5),
            interval: TimeSpan.FromMilliseconds(100), retry: TimeSpan.FromMilliseconds(100));
        var lines = new Lines();
        var counts = new ConcurrentQueue<int?>();
        using var stop = new CancellationTokenSource();
        var watching = check.WatchAsync(() => Volatile.Read(ref databases), null, lines, counts.Enqueue, stop.Token, CancellationToken.None);
        await UntilAsync(() => counts.Contains(1), "the first check", lines);
        Assert.Equal(["tenant_1"], lines.All.Select(l => l.Text.Split(' ')[0]));
        Volatile.Write(ref databases, ["tenant_1", "tenant_2", "tenant_3"]); // tenant_2 came online
        await UntilAsync(() => counts.Contains(2), "tenant_2 counted", lines);
        Volatile.Write(ref answer, InGroup("tenant_1", "tenant_2", "tenant_3")); // tenant_3 joined a group
        await UntilAsync(() => counts.Contains(3), "tenant_3 counted", lines);
        Assert.Equal(["tenant_1", "tenant_2", "tenant_3"], lines.All.Select(l => l.Text.Split(' ')[0]));
        Assert.All(lines.All, l => Assert.Equal(LogLevel.Error, l.Level));
        await stop.CancelAsync();
        await watching.WaitAsync(TimeSpan.FromSeconds(10));
        var after = Volatile.Read(ref asked);
        await Task.Delay(300);
        Assert.Equal(after, Volatile.Read(ref asked)); // nothing asked after the run ended
    }

    /// <summary>A run's check that fails is tried again after the retry, not the interval, and is a warning once until a check answers; the run's gauge is not
    /// known meanwhile. A failure after an answer is said again.</summary>
    [Fact]
    public async Task A_run_s_check_that_fails_is_tried_again_soon_and_said_once_until_one_answers()
    {
        var asked = 0;
        var check = new AvailabilityGroupCheck((_, _) => Interlocked.Increment(ref asked) is 4 ? Task.FromResult(InGroup("tenant_1")) : throw new InvalidOperationException("forced"),
            TimeSpan.FromSeconds(5), interval: TimeSpan.FromMilliseconds(500), retry: TimeSpan.FromMilliseconds(20));
        var lines = new Lines();
        var counts = new ConcurrentQueue<int?>();
        using var stop = new CancellationTokenSource();
        var watching = check.WatchAsync(() => ["tenant_1"], null, lines, counts.Enqueue, stop.Token, CancellationToken.None);
        await UntilAsync(() => counts.Count >= 5, "five checks", lines);
        await stop.CancelAsync();
        await watching.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(new int?[] { null, null, null, 1, null }, counts.Take(5));
        var warnings = lines.About("could not check for availability groups: forced.");
        Assert.True(warnings.Count == 2, lines.ToString()); // once for the first three, once after the answer
        Assert.Equal(LogLevel.Error, lines.About("tenant_1 is IN AN AVAILABILITY GROUP").Single().Level);
    }

    /// <summary>A check that never comes back, not even when it is told to stop (as a client library may not, within its own timeouts), is given up after the
    /// check's timeout: the task that waits for it ends, and says so.</summary>
    [Fact]
    public async Task A_check_that_does_not_answer_is_given_up_after_its_timeout()
    {
        var never = new TaskCompletionSource<AvailabilityAnswer>();
        var told = new TaskCompletionSource();
        var check = new AvailabilityGroupCheck((_, ct) => { ct.Register(() => told.TrySetResult()); return never.Task; }, TimeSpan.FromMilliseconds(500));
        var lines = new Lines();
        var sw = Stopwatch.StartNew();
        await check.RunAsync(["tenant_1"], "logminer", lines, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(30));
        Assert.InRange(sw.Elapsed, TimeSpan.FromMilliseconds(400), TimeSpan.FromSeconds(10));
        Assert.True(told.Task.IsCompleted, "the check was not told to stop");
        Assert.StartsWith("could not check for availability groups: no answer within 0.5 s", Assert.Single(lines.All).Text, StringComparison.Ordinal);
        Assert.Null(check.InAvailabilityGroup);
        never.SetException(new InvalidOperationException("late")); // what it ends with later is observed by the check, nobody else
    }

    /// <summary>The process stops while the check waits: it ends and says nothing (no warning for what was cut short on purpose), and the gauge stays as it was.
    /// A broken logger does not reach the caller either.</summary>
    [Fact]
    public async Task A_check_the_process_stops_says_nothing_and_nothing_reaches_the_run()
    {
        var answers = 0;
        var check = new AvailabilityGroupCheck(async (_, ct) =>
        {
            if (Interlocked.Increment(ref answers) == 1) return InGroup("tenant_1");
            await Task.Delay(Timeout.Infinite, ct);
            return InGroup();
        }, TimeSpan.FromSeconds(30));
        var lines = new Lines();
        await check.RunAsync(["tenant_1"], null, lines, CancellationToken.None);
        Assert.Single(lines.All);
        using var stopping = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await check.RunAsync(["tenant_1"], null, lines, stopping.Token).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Single(lines.All);
        Assert.Equal(1, check.InAvailabilityGroup);
        var broken = new AvailabilityGroupCheck((_, _) => Task.FromResult(InGroup("tenant_9")), TimeSpan.FromSeconds(5));
        await broken.RunAsync(["tenant_9"], null, new Lines { Throw = true }, CancellationToken.None); // does not throw
        var throwing = new AvailabilityGroupCheck((_, _) => throw new InvalidOperationException("forced"), TimeSpan.FromSeconds(5));
        await throwing.RunAsync(["tenant_9"], null, new Lines { Throw = true }, CancellationToken.None);
    }

    /// <summary>The lab is a single instance, availability groups off: SQL Server's answer, and the real check over it, say nothing and count 0, also with a
    /// state database that is there and one that is not.</summary>
    [Fact]
    public async Task A_server_without_availability_groups_gives_0_and_no_line()
    {
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY);", "t");
        _databases.Add(db);
        var answer = await AvailabilityGroupCheck.AskAsync(TestServer.ConnectionString(), db, AvailabilityGroupCheck.DefaultTimeout, CancellationToken.None);
        Assert.False(answer.HadrEnabled, "the lab has availability groups enabled: this test is about a server without them");
        Assert.False(answer.Clustered);
        Assert.Empty(answer.InGroup);
        Assert.False(answer.StateInGroup);
        Assert.False((await AvailabilityGroupCheck.AskAsync(TestServer.ConnectionString(), "lm_no_such_database_" + _tag, AvailabilityGroupCheck.DefaultTimeout, CancellationToken.None)).StateInGroup);
        var check = AvailabilityGroupCheck.ForServer(TestServer.ConnectionString(db)); // from whatever database the connection names: the statement is master's
        var lines = new Lines();
        await check.RunAsync([db], "master", lines, CancellationToken.None);
        Assert.True(lines.All.Count == 0, lines.ToString());
        Assert.Equal(0, check.InAvailabilityGroup);
    }

    /// <summary>Once per process holds because the provider gives every run of the process the same check (each run is a new source); another process
    /// (another provider) has its own.</summary>
    [Fact]
    public void Every_run_of_a_process_has_the_same_check()
    {
        var section = new ConfigurationBuilder()
            .AddInMemoryCollection([new("LogMiner:ServerName", "ag"), new("LogMiner:ConnectionString", "Data Source=127.0.0.1,1;Initial Catalog=master;Encrypt=false")]).Build().GetSection("LogMiner");
        var context = new SourceContext
        {
            Settings = section, Section = section.GetSection("Source:Sqlserver"), Loggers = Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
            Log = Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance,
        };
        var provider = new SqlServerSourceProvider();
        var (first, second) = ((SqlServerSource)provider.Create(context), (SqlServerSource)provider.Create(context)); // nothing connects before a start
        Assert.NotSame(first, second);
        Assert.Same(first.Availability, second.Availability);
        Assert.NotSame(first.Availability, ((SqlServerSource)new SqlServerSourceProvider().Create(context)).Availability);
    }

    /// <summary>The gauge is there once a check has answered, 0 included; not before, and not after a check that did not answer.</summary>
    [Fact]
    public void The_gauge_is_there_only_with_a_count()
    {
        static SourceMetric? Gauge(int? inGroup) => SqlServerSource.EngineMetrics(new SqlServerSource.EngineNumbers(0, 0, 0, false, true, 0, 0, 0, null, null, InAvailabilityGroup: inGroup))
            .SingleOrDefault(m => m.Name == "databases_in_availability_group");
        Assert.Null(Gauge(null));
        var zero = Gauge(0);
        Assert.NotNull(zero);
        Assert.Equal(0, zero.Value);
        Assert.Equal(MetricType.Gauge, zero.Type);
        Assert.Equal(MetricPlace.Streams, zero.Place);
        Assert.Equal("{database}", zero.Unit);
        Assert.Equal(3.0, Gauge(3)?.Value);
    }

    private sealed class Host : ISourceHost
    {
        public void Standby() { }
        public void Starting(string why) { }
    }

    /// <summary>A run of the SQL Server source as the service has it (state database, lease, engine), with this check (and <paramref name="also"/> included),
    /// publishing to a memory sink, or to <paramref name="destination"/>.</summary>
    private static async Task<(SqlServerSource Source, MemorySink Sink)> StartAsync(string server, string db, string state, AvailabilityGroupCheck check, Lines lines, TimeSpan within,
                                                                                    ISink? destination = null, params string[] also)
    {
        var s = new SqlServerSourceSettings
        {
            ServerName = server, Databases = [db, .. also], SelfTest = SelfTestMode.Off, StartPosition = StartPosition.Earliest, CheckpointIntervalMs = 200, ReleaseIntervalMs = 500,
            HoldCheckIntervalSeconds = 5,
        };
        s.State.Database = state;
        s.Signal.Push = false;
        var section = new ConfigurationBuilder().Build().GetSection("LogMiner");
        using var loggers = LoggerFactory.Create(b => b.AddProvider(lines));
        var source = new SqlServerSource(s, TestServer.ConnectionString(), new SourceContext { Settings = section, Section = section, Loggers = loggers, Log = lines }, null, check);
        var sink = new MemorySink();
        var sw = Stopwatch.StartNew();
        Assert.Null(await source.StartAsync(destination ?? sink, new Host(), CancellationToken.None));
        Assert.True(sw.Elapsed < within, $"the start took {sw.Elapsed.TotalSeconds:F1} s\n{lines}");
        return (source, sink);
    }

    private static int Changes(MemorySink sink) => sink.Snapshot().Count(m => m.Kind == SinkMessageKind.Change);

    private static double? Gauge(SqlServerSource source) => source.Status.Metrics.SingleOrDefault(m => m.Name == "databases_in_availability_group")?.Value;

    /// <summary>
    /// An included database that is not online when the run begins (here OFFLINE; after SQL Server starts again, or a failover, RECOVERING) is not captured yet,
    /// and is checked all the same: its error at the run's start, and it counts. Found by a review: the check asked about captured databases and those that
    /// could not be opened only, so a database still recovering was captured minutes later and never reported in that run. Not one whose CDC is not enabled,
    /// also OFFLINE and in a group: logminer never captures it (found by the review of that: it was reported and counted as one of logminer's). Then a second
    /// run of the process, whose check does not answer: its gauge is its own, not known, never the first run's count.
    /// </summary>
    [Fact]
    public async Task An_included_database_that_is_not_online_is_checked_and_each_run_has_its_own_gauge()
    {
        var state = $"lm_it_agstate_{_tag}";
        var plain = $"lm_it_agoff_{_tag}"; // no CDC
        await TestServer.ExecAsync($"CREATE DATABASE [{state}]; CREATE DATABASE [{plain}];");
        _databases.Add(state);
        _databases.Add(plain);
        var offline = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
        _databases.Add(offline);
        await TestServer.ExecAsync($"ALTER DATABASE [{offline}] SET OFFLINE WITH ROLLBACK IMMEDIATE; ALTER DATABASE [{plain}] SET OFFLINE WITH ROLLBACK IMMEDIATE;");
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
        _databases.Add(db);
        var answers = 0;
        var check = new AvailabilityGroupCheck(async (_, ct) =>
        {
            if (Interlocked.Increment(ref answers) == 1) return InGroup(offline, plain);
            await Task.Delay(Timeout.Infinite, ct);
            return InGroup();
        }, TimeSpan.FromSeconds(3));
        try
        {
            var lines = new Lines();
            var (source, _) = await StartAsync($"ag-{_tag}-off", db, state, check, lines, TimeSpan.FromSeconds(60), null, offline, plain);
            try
            {
                await UntilAsync(() => lines.About("IN AN AVAILABILITY GROUP").Count > 0, "no error for the database that is not online", lines);
                await UntilAsync(() => Gauge(source) is not null, "no gauge", lines); // reported once the check has said everything
                Assert.StartsWith($"{offline} is IN AN AVAILABILITY GROUP", Assert.Single(lines.About("IN AN AVAILABILITY GROUP")).Text, StringComparison.Ordinal);
                Assert.Equal(1.0, Gauge(source));
            }
            finally
            {
                await source.StopAsync();
                await source.DisposeAsync();
            }
            var (second, _) = await StartAsync($"ag-{_tag}-off", db, state, check, lines, TimeSpan.FromSeconds(60), null, offline, plain);
            try
            {
                Assert.Null(Gauge(second)); // its check has not answered
                await UntilAsync(() => lines.About("could not check").Count > 0, "no warning of the second run's check", lines);
                Assert.Null(Gauge(second));
            }
            finally
            {
                await second.StopAsync();
                await second.DisposeAsync();
            }
        }
        finally { await TestServer.ExecAsync($"ALTER DATABASE [{offline}] SET ONLINE; ALTER DATABASE [{plain}] SET ONLINE;"); }
    }

    /// <summary>A destination that says how it keeps messages (<see cref="ISink.UnsupportedRetention"/>), and otherwise is a memory sink.</summary>
    private sealed class Removing(string? unsupported) : ISink
    {
        private readonly MemorySink _inner = new();
        public string Name => "removing";
        public SinkHealth Health => _inner.Health;
        public string? UnsupportedRetention => unsupported;
        public Task StartAsync(CancellationToken ct) => _inner.StartAsync(ct);
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct) => _inner.SendAsync(messages, ct);
        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }

    /// <summary>
    /// A destination that removes messages by itself (a JetStream stream with interest or work-queue retention or a limit per subject, which is not supported:
    /// <see cref="ISink.UnsupportedRetention"/>) is an error at the run's start and in every health line; one that keeps messages by its limits, nothing. Found
    /// by a review: such a stream was accepted without a word. (With the harness of this class: a run of the source as the service has it.)
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_destination_that_removes_messages_by_itself_is_an_error_at_the_start_and_in_every_health_line(bool removes)
    {
        var state = $"lm_it_agstate_{_tag}";
        await TestServer.ExecAsync($"CREATE DATABASE [{state}];");
        _databases.Add(state);
        var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
        _databases.Add(db);
        const string Says = "the stream T removes messages by itself (a limit of 10 message(s) per subject), which logminer does not support";
        var lines = new Lines();
        var (source, _) = await StartAsync($"rm-{_tag}", db, state, new AvailabilityGroupCheck((_, _) => Task.FromResult(InGroup()), TimeSpan.FromSeconds(3)), lines,
            TimeSpan.FromSeconds(60), new Removing(removes ? Says : null));
        try
        {
            var atStart = lines.About("removes messages by itself");
            source.LogHealth();
            source.LogHealth();
            var all = lines.About("removes messages by itself");
            if (!removes)
            {
                Assert.Empty(all);
                return;
            }
            Assert.Equal([(LogLevel.Error, "removing: " + Says)], atStart);
            Assert.Equal([(LogLevel.Error, "removing: " + Says), (LogLevel.Error, "health: removing: " + Says), (LogLevel.Error, "health: removing: " + Says)], all);
        }
        finally
        {
            await source.StopAsync();
            await source.DisposeAsync();
        }
    }

    private static async Task ArrivedAsync(MemorySink sink, int count, Lines lines)
    {
        var sw = Stopwatch.StartNew();
        while (Changes(sink) < count && sw.Elapsed < TimeSpan.FromSeconds(60)) await Task.Delay(100);
        Assert.True(Changes(sink) == count, $"{Changes(sink)} changes arrived, not {count}\n{lines}");
    }

    private static async Task UntilAsync(Func<bool> holds, string what, Lines lines)
    {
        var sw = Stopwatch.StartNew();
        while (!holds() && sw.Elapsed < TimeSpan.FromSeconds(30)) await Task.Delay(50);
        Assert.True(holds(), $"{what}\n{lines}");
    }

    /// <summary>
    /// A run whose check fails captures as before: the server refuses the check's statement (a forced error), then a statement that does not come back within
    /// the check's timeout. Each is one warning; the run publishes what is inserted before and after it, is healthy at every look, and reports no gauge (not
    /// known). Each run with a database and a server name of its own (no position from the run before).
    /// </summary>
    [Fact]
    public async Task A_check_that_fails_leaves_the_run_going()
    {
        var state = $"lm_it_agstate_{_tag}";
        await TestServer.ExecAsync($"CREATE DATABASE [{state}];");
        _databases.Add(state);
        async Task<AvailabilityAnswer> Refused(string statement, CancellationToken ct)
        {
            await using var conn = new SqlConnection(TestServer.ConnectionString());
            await conn.OpenAsync(ct);
            await using var cmd = new SqlCommand(statement, conn) { CommandTimeout = 60 };
            await cmd.ExecuteNonQueryAsync(ct);
            throw new InvalidOperationException("the statement came back");
        }
        var runs = new[]
        {
            (Check: new AvailabilityGroupCheck((_, ct) => Refused("THROW 50000, N'refused for the test', 1;", ct), TimeSpan.FromSeconds(10)), Says: "refused for the test", Hangs: false),
            (Check: new AvailabilityGroupCheck((_, ct) => Refused("WAITFOR DELAY '00:00:30';", ct), TimeSpan.FromSeconds(3)), Says: "no answer within 3 s", Hangs: true),
        };
        var n = 0;
        foreach (var (check, says, hangs) in runs)
        {
            var db = await TestServer.CreateDatabaseAsync("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, v int NULL);", "t");
            _databases.Add(db);
            var lines = new Lines();
            await TestServer.ExecAsync("INSERT dbo.t VALUES (1, 1);", db);
            var (source, sink) = await StartAsync($"ag-{_tag}-{++n}", db, state, check, lines, within: TimeSpan.FromSeconds(60));
            // the start did not wait for a check that hangs: it gives up only 3 s after it began, which is after the engine had started
            if (hangs) Assert.True(lines.About("could not check").Count == 0, $"the start waited for the check\n{lines}");
            try
            {
                await ArrivedAsync(sink, 1, lines); // whatever the check is doing
                await UntilAsync(() => lines.About("could not check for availability groups").Count > 0, "no warning of the check", lines);
                var warning = Assert.Single(lines.About("could not check for availability groups"));
                Assert.Equal(LogLevel.Warning, warning.Level);
                Assert.Contains(says, warning.Text, StringComparison.Ordinal);
                await source.CheckAsync(CancellationToken.None); // the run is healthy: nothing ended it
                await TestServer.ExecAsync("INSERT dbo.t VALUES (2, 2);", db);
                await ArrivedAsync(sink, 2, lines);
                await source.CheckAsync(CancellationToken.None);
                Assert.DoesNotContain(source.Status.Metrics, m => m.Name == "databases_in_availability_group");
                Assert.Contains(source.Status.Metrics, m => m.Name == "databases_not_compared"); // the engine's numbers are there
            }
            finally
            {
                await source.StopAsync();
                await source.DisposeAsync();
            }
        }
    }
}
