namespace LogMiner.Tests;

/// <summary>
/// Waiting for a task with a time limit. Task.WhenAny(task, Task.Delay(limit)) leaves the delay's timer running after the task has ended (CA2027,
/// from .NET 11 on): here the delay is cancelled as soon as either has ended.
/// </summary>
internal static class Waits
{
    /// <summary>Whether the task ends, in whatever state, within the limit. It is not awaited here: what it ended with is the caller's to look at.</summary>
    public static async Task<bool> EndsWithinAsync(Task task, TimeSpan limit)
    {
        using var timer = new CancellationTokenSource();
        var first = await Task.WhenAny(task, Task.Delay(limit, timer.Token));
        await timer.CancelAsync();
        return first == task;
    }
}
