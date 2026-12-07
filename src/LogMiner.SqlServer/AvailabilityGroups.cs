using LogMiner.Capture;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace LogMiner.SqlServer;

/// <summary>
/// Whether the instance is a failover cluster instance and whether a captured database (or the state database) is in an availability group, asked once at the
/// start of every run (<see cref="AvailabilityCheck"/> decides what the answer means). One per process: a database's line is written once per process, not per
/// run, and the gauge is the last check's. Never in the way of a run: a task of its own after the take-over, one statement of master on a connection of its own,
/// a timeout of its own over the whole of it, and whatever goes wrong is one warning. It touches nothing of the capture.
/// </summary>
public sealed class AvailabilityGroupCheck
{
    /// <summary>The whole check, connection included.</summary>
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(10);

    private readonly Func<string?, CancellationToken, Task<AvailabilityAnswer>> _ask;
    private readonly TimeSpan _timeout;
    private readonly HashSet<string> _said = new(StringComparer.Ordinal);
    private readonly Lock _gate = new();
    private int _inGroup = -1; // the last check's count; -1: no check answered, or the last one did not

    /// <param name="ask">Asks SQL Server (the state database's name, or null); <see cref="ForServer"/> is the real one.</param>
    /// <param name="timeout">How long the whole check may take.</param>
    public AvailabilityGroupCheck(Func<string?, CancellationToken, Task<AvailabilityAnswer>> ask, TimeSpan timeout)
    {
        ArgumentNullException.ThrowIfNull(ask);
        if (timeout <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(timeout), "the timeout must be positive");
        (_ask, _timeout) = (ask, timeout);
    }

    /// <summary>The check of the instance behind <paramref name="connectionString"/>.</summary>
    public static AvailabilityGroupCheck ForServer(string connectionString, TimeSpan? timeout = null)
    {
        var limit = timeout ?? DefaultTimeout;
        return new((state, ct) => AskAsync(connectionString, state, limit, ct), limit);
    }

    /// <summary>Captured databases in an availability group at the last check; null: no check has answered in this process, or the last one did not.</summary>
    public int? InAvailabilityGroup => Volatile.Read(ref _inGroup) is var n and >= 0 ? n : null;

    /// <summary>
    /// SERVERPROPERTY needs no permission, and sys.databases shows every database to whoever may see it (public may, by default; logminer finds the databases
    /// it captures there, too). Not pooled: the session ends with the check. A NULL property (not applicable) counts as 0.
    /// </summary>
    public static async Task<AvailabilityAnswer> AskAsync(string connectionString, string? stateDatabase, TimeSpan timeout, CancellationToken ct)
    {
        var seconds = Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));
        var cs = new SqlConnectionStringBuilder(connectionString) { InitialCatalog = "master", Pooling = false, ConnectTimeout = seconds }.ConnectionString;
        await using var conn = new SqlConnection(cs);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("""
            SELECT ISNULL(CONVERT(int, SERVERPROPERTY('IsHadrEnabled')), 0), ISNULL(CONVERT(int, SERVERPROPERTY('IsClustered')), 0);
            SELECT d.name, CONVERT(bit, CASE WHEN @state IS NOT NULL AND d.database_id = DB_ID(@state) THEN 1 ELSE 0 END) FROM sys.databases d WHERE d.replica_id IS NOT NULL;
            """, conn) { CommandTimeout = seconds };
        cmd.Parameters.Add(new SqlParameter("@state", System.Data.SqlDbType.NVarChar, 128) { Value = (object?)stateDatabase ?? DBNull.Value });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        var (hadr, clustered) = (r.GetInt32(0) == 1, r.GetInt32(1) == 1);
        await r.NextResultAsync(ct);
        var inGroup = new List<string>();
        var stateInGroup = false;
        while (await r.ReadAsync(ct))
        {
            inGroup.Add(r.GetString(0));
            stateInGroup |= r.GetBoolean(1);
        }
        return new(hadr, clustered, inGroup, stateInGroup);
    }

    /// <summary>
    /// Asks, logs what the answer means, and keeps the count for the gauge. Never throws, and returns once the timeout has passed even if the client library does
    /// not give up by then (its connect timeout is whole seconds; a cancelled command may not end at once). <paramref name="ct"/>: the process stops, and a check
    /// that it cancels says nothing.
    /// </summary>
    /// <param name="captured">The databases the run captures, and those it should and cannot open now.</param>
    /// <param name="stateDatabase">The state database (null: positions are kept in a file).</param>
    /// <param name="log">Where the lines go.</param>
    /// <param name="ct">The process stops.</param>
    public async Task RunAsync(IReadOnlyCollection<string> captured, string? stateDatabase, ILogger log, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(log);
        try
        {
            AvailabilityVerdict verdict;
            using (var limit = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                limit.CancelAfter(_timeout);
                Task<AvailabilityAnswer>? asking = null;
                try
                {
                    asking = _ask(stateDatabase, limit.Token);
                    var answer = await asking.WaitAsync(_timeout, ct);
                    IReadOnlySet<string> said;
                    lock (_gate) said = _said.ToHashSet(StringComparer.Ordinal);
                    verdict = AvailabilityCheck.Decide(answer, captured, stateDatabase, said);
                }
                catch (Exception) when (ct.IsCancellationRequested) { return; }
                catch (Exception) when (limit.IsCancellationRequested || asking is { IsCompleted: false })
                {
                    // given up on by the timeout (whatever a cancelled command throws then); a timeout the client library reports by itself before is its own message
                    verdict = AvailabilityCheck.CouldNotCheck(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"no answer within {_timeout.TotalSeconds:0.#} s"));
                }
                catch (Exception ex) { verdict = AvailabilityCheck.CouldNotCheck(ex.Message); }
                finally
                {
                    if (asking is { IsCompleted: false })
                    {
                        // given up on: it is told to stop, and what it ends with is observed, not left to the finalizer
                        await limit.CancelAsync();
                        _ = asking.ContinueWith(static t => _ = t.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
                    }
                }
            }
            var lines = new List<AvailabilityLine>();
            lock (_gate)
            {
                Volatile.Write(ref _inGroup, verdict.CapturedInGroup ?? -1);
                foreach (var line in verdict.Lines)
                    if (line.Key is null || _said.Add(line.Key)) lines.Add(line); // two runs' checks at once (a run that failed within the timeout) say it once
            }
            foreach (var line in lines)
                log.Log(line.Level switch { NoticeLevel.Error => LogLevel.Error, NoticeLevel.Warning => LogLevel.Warning, _ => LogLevel.Information }, "{Availability}", line.Text);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            // a logger that throws: nothing of this may reach the run
            try { log.LogWarning("could not check for availability groups: {Error}", ex.Message); }
            catch (Exception e) when (e is not OutOfMemoryException) { }
        }
        catch (Exception) when (ct.IsCancellationRequested) { }
    }
}
