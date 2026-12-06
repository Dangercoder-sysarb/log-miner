namespace LogMiner.Capture;

/// <summary>
/// Which databases to read for their heartbeats at a tick of the engine's housekeeping: those whose heartbeat is due (<see cref="DatabaseCapture.HeartbeatDue"/>),
/// round the databases, but no more per tick than twice the number that reaches every database once per interval. A quiet database is read when its
/// heartbeat is due, not only at the sweep, and all of them at once would park real changes behind a queue of no-op reads, as the sweep would (measured
/// there: an all-at-once sweep of 1,200 databases pushed p99 latency from ~130 ms to ~420 ms). Spread once, they stay spread: each is due an interval
/// after its last try. Twice the rate: every database is reached within half an interval of being due, well inside the three intervals after which it
/// counts as stale.
/// </summary>
public sealed class HeartbeatSchedule
{
    private int _next;
    private double _budget;

    /// <param name="captures">The databases, in an order that stays the same from tick to tick.</param>
    /// <param name="settings">Their settings (the interval).</param>
    /// <param name="tick">How often this is asked.</param>
    public List<DatabaseCapture> Due(IReadOnlyList<DatabaseCapture> captures, CaptureSettings settings, TimeSpan tick)
    {
        ArgumentNullException.ThrowIfNull(captures);
        ArgumentNullException.ThrowIfNull(settings);
        var due = new List<DatabaseCapture>();
        if (settings.HeartbeatInterval <= TimeSpan.Zero || captures.Count == 0) return due;
        var perTick = 2.0 * captures.Count * tick.TotalMilliseconds / Math.Max(tick.TotalMilliseconds, settings.HeartbeatInterval.TotalMilliseconds);
        _budget = Math.Min(_budget + perTick, perTick + 1); // what a quiet tick leaves does not pile up into a burst
        for (var n = 0; n < captures.Count && _budget >= 1; n++)
        {
            var c = captures[_next = (_next + 1) % captures.Count];
            if (!c.HeartbeatDue(settings)) continue;
            due.Add(c);
            _budget--;
        }
        return due;
    }
}
