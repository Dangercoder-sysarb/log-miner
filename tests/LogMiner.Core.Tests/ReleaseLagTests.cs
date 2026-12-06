using LogMiner.Capture;
using LogMiner.Pipeline;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// A database's release lag: how long log that is acknowledged, durable and behind the bookmark has waited to be released. It is measured from when the
/// oldest of it became releasable, and never comes out shorter than that, also when far more waits than is remembered one by one.
/// </summary>
public class ReleaseLagTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 6, 12, 0, 0, TimeSpan.Zero);

    private static Lsn Commit(int n) => new(1, (uint)n, 2);

    private static Checkpoint Durable(int n) => new("db", "inc", new Lsn(1, (uint)n, 1), Commit(n), new Lsn(1, (uint)n, 1), T0, Held: true);

    private static DatabaseCapture Capture() => new(5, "db", "inc", null, StartPosition.Earliest);

    [Fact]
    public void From_when_the_oldest_became_releasable_until_it_is_released()
    {
        var c = Capture();
        c.MarkDurable(Durable(1), T0);
        Assert.Null(c.ReleaseLag(T0.AddSeconds(5))); // the newest is the bookmark: nothing may be released yet
        c.MarkDurable(Durable(2), T0.AddSeconds(1)); // 1 is releasable now
        Assert.Equal(TimeSpan.FromSeconds(10), c.ReleaseLag(T0.AddSeconds(11)));
        c.MarkDurable(Durable(3), T0.AddSeconds(2));
        Assert.Equal(TimeSpan.FromSeconds(10), c.ReleaseLag(T0.AddSeconds(11))); // the oldest counts
        c.ReleasedThrough = Commit(1);
        Assert.Equal(TimeSpan.FromSeconds(9), c.ReleaseLag(T0.AddSeconds(11)));
        c.ReleasedThrough = Commit(2);
        Assert.Null(c.ReleaseLag(T0.AddSeconds(11)));
        c.Supersede();
        c.MarkDurable(Durable(4), T0.AddSeconds(3));
        Assert.Null(c.ReleaseLag(T0.AddSeconds(20))); // a capture that is over says nothing
    }

    /// <summary>Releasing withheld for longer than the positions it remembers one by one: the first is never forgotten, and what is left after a partial
    /// release is never younger than it is.</summary>
    [Fact]
    public void A_block_longer_than_what_is_remembered()
    {
        var c = Capture();
        const int Positions = 4 * DatabaseCapture.MaxUnreleased;
        for (var n = 1; n <= Positions; n++) c.MarkDurable(Durable(n), T0.AddSeconds(n)); // n - 1 became releasable at T0 + n
        var now = T0.AddSeconds(Positions + 100);
        Assert.Equal(now - T0.AddSeconds(2), c.ReleaseLag(now)); // since 1 became releasable

        var released = Positions / 2;
        c.ReleasedThrough = Commit(released);
        var truth = now - T0.AddSeconds(released + 2); // released + 1 became releasable at T0 + released + 2
        Assert.True(c.ReleaseLag(now) >= truth, $"{c.ReleaseLag(now)} is shorter than the wait of the oldest that is left, {truth}");
        c.ReleasedThrough = Commit(Positions - 1);
        Assert.Null(c.ReleaseLag(now));
    }
}
