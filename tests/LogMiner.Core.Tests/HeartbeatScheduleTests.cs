using LogMiner.Capture;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>Which databases the engine reads for their heartbeats at a tick of its housekeeping (CaptureEngine, every 250 ms).</summary>
public class HeartbeatScheduleTests
{
    /// <summary>
    /// Databases that are all due at once (at a start, or after an outage in which every heartbeat failed in the same second) are read spread over the
    /// interval, as the sweep spreads its reads: no more per tick than twice the number that reaches every database once per interval, and every one
    /// within half an interval, well before it counts as stale (three intervals). Found by a review: all of them were queued in the same tick.
    /// </summary>
    [Theory]
    [InlineData(1200, 60_000)]
    [InlineData(10, 60_000)]
    [InlineData(2, 300)]
    public void Due_heartbeats_are_spread_over_the_interval(int databases, int intervalMs)
    {
        var settings = new CaptureSettings { HeartbeatInterval = TimeSpan.FromMilliseconds(intervalMs) };
        var tick = TimeSpan.FromMilliseconds(250);
        var captures = Enumerable.Range(1, databases).Select(i => new DatabaseCapture(i, $"db{i}", "inc", null, StartPosition.Earliest)).ToList();
        var schedule = new HeartbeatSchedule();
        var most = Math.Floor(2.0 * databases * tick.TotalMilliseconds / Math.Max(tick.TotalMilliseconds, intervalMs)) + 1;
        var reached = new HashSet<int>();
        var ticks = 0;
        for (; reached.Count < databases && ticks < 100_000; ticks++)
        {
            var due = schedule.Due(captures, settings, tick);
            Assert.True(due.Count <= most, $"{due.Count} databases at one tick ({most} at most)");
            reached.UnionWith(due.Select(c => c.DatabaseId));
        }
        Assert.True(ticks * tick.TotalMilliseconds <= Math.Max(intervalMs / 2.0, tick.TotalMilliseconds) + tick.TotalMilliseconds,
            $"every database was reached after {ticks} ticks of {tick.TotalMilliseconds} ms; the interval is {intervalMs} ms");
        Assert.Empty(new HeartbeatSchedule().Due(captures, new CaptureSettings(), tick)); // heartbeats off
    }
}
