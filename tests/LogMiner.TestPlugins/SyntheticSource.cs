using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using LogMiner.Hosting;
using LogMiner.Sinks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace LogMiner.TestPlugins;

/// <summary>
/// The smallest source: <c>LogMiner:Source:Synthetic</c> <c>Streams</c> streams (2) of <c>Messages</c> changes each (5), then one heartbeat per
/// stream. <c>Standby</c>: it waits as the standby until <see cref="EndStandby"/>; <c>FailRuns</c>: that many runs fail before one starts;
/// <c>ExitCode</c>: the first run ends the process with it instead of starting.
/// </summary>
public sealed class SyntheticSourceProvider : ISourceProvider
{
    private readonly TaskCompletionSource _standby = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _runs;

    public string Type => "synthetic";
    public int Runs => Volatile.Read(ref _runs);
    /// <summary>The source of the newest run.</summary>
    public SyntheticSource? Current { get; private set; }

    /// <summary>Lets a source that waits as the standby go on.</summary>
    public void EndStandby() => _standby.TrySetResult();

    public string? Problem(SourceContext context) =>
        Read(context) is { Streams: < 0 } or { Messages: < 0 } ? "LogMiner:Source:Synthetic: Streams and Messages must not be negative" : null;

    public string? Describe(SourceContext context) => Read(context) is var o ? $"synthetic: {o.Streams} stream(s) of {o.Messages} message(s)" : null;

    public ISource Create(SourceContext context) => Current = new SyntheticSource(Read(context), Interlocked.Increment(ref _runs), _standby.Task, context.Log);

    /// <summary>Its own section (<see cref="SourceContext.Section"/>), read with the abstractions alone.</summary>
    private static SyntheticOptions Read(SourceContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        int Int(string key, int otherwise) => int.TryParse(context.Section[key], NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : otherwise;
        return new SyntheticOptions(Int("Streams", 2), Int("Messages", 5), string.Equals(context.Section["Standby"], "true", StringComparison.OrdinalIgnoreCase), Int("FailRuns", 0), Int("ExitCode", 0));
    }
}

public sealed record SyntheticOptions(int Streams, int Messages, bool Standby, int FailRuns, int ExitCode);

/// <summary>
/// One run: every stream publishes its changes with one unacknowledged call at a time (the ISink rule per key), positions are 8-byte big-endian
/// counters, and a heartbeat ends each stream without being counted as an event.
/// </summary>
public sealed class SyntheticSource(SyntheticOptions options, int run, Task standbyEnds, ILogger log) : ISource
{
    private readonly ConcurrentDictionary<string, (long Events, DateTimeOffset? Last)> _published = new(StringComparer.Ordinal);
    private CancellationTokenSource? _stop;
    private Task? _publishing;

    public bool Stopped { get; private set; }
    public bool Disposed { get; private set; }

    public async Task<int?> StartAsync(ISink sink, ISourceHost host, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(sink);
        ArgumentNullException.ThrowIfNull(host);
        if (options.Standby)
        {
            host.Standby();
            await standbyEnds.WaitAsync(ct);
        }
        host.Starting("synthetic, starting");
        if (run <= options.FailRuns) throw new InvalidOperationException($"synthetic run {run} fails, as configured");
        if (options.ExitCode != 0)
        {
            log.LogCritical("synthetic: ending the process with exit code {Code}, as configured", options.ExitCode);
            return options.ExitCode;
        }
        await sink.StartAsync(ct); // once it may publish, never as the standby
        _stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var streams = Enumerable.Range(1, options.Streams).Select(i => "s" + i.ToString(CultureInfo.InvariantCulture)).ToArray();
        foreach (var s in streams) _published[s] = (0, null);
        _publishing = Task.WhenAll(streams.Select(s => PublishAsync(sink, s, _stop.Token)));
        log.LogInformation("synthetic: run {Run} publishes {Count} stream(s)", run, streams.Length);
        return null;
    }

    private async Task PublishAsync(ISink sink, string stream, CancellationToken ct)
    {
        for (var n = 1L; n <= options.Messages; n++)
        {
            var position = new byte[8];
            BinaryPrimitives.WriteInt64BigEndian(position, n);
            var change = new SinkMessage
            {
                Database = stream, Stream = stream + "#1", Position = StreamPosition.FromBytes(position), Destination = "synthetic." + stream, Key = stream,
                MessageId = string.Create(CultureInfo.InvariantCulture, $"{stream}:{n}"), Payload = Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{{\"n\":{n}}}")),
                ContentType = "application/json",
            };
            await await sink.SendAsync([change], ct); // the next only once this one is acknowledged
            _published.AddOrUpdate(stream, (1, DateTimeOffset.UtcNow), (_, p) => (p.Events + 1, DateTimeOffset.UtcNow));
        }
        await await sink.SendAsync([new SinkMessage
        {
            Database = stream, Stream = stream + "#1", Kind = SinkMessageKind.Heartbeat, Destination = "synthetic." + stream + ".heartbeat", Key = stream + "/_heartbeat", // a key no change has (ISink)
            MessageId = string.Create(CultureInfo.InvariantCulture, $"{stream}:heartbeat:{options.Messages}"), Payload = Array.Empty<byte>(),
        }], ct);
    }

    /// <summary>A stream that failed ends the run.</summary>
    public Task CheckAsync(CancellationToken ct) => _publishing is { IsFaulted: true } failed ? failed : Task.CompletedTask;

    public async Task StopAsync()
    {
        Stopped = true;
        if (_stop is not null) await _stop.CancelAsync();
        try { if (_publishing is not null) await _publishing; }
        catch (OperationCanceledException) { }
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        _stop?.Dispose();
        return ValueTask.CompletedTask;
    }

    public SourceStatus Status => new(
        _published.OrderBy(p => p.Key, StringComparer.Ordinal)
            .Select(p => new StreamStatus(p.Key, p.Value.Events == options.Messages ? StreamState.Idle : StreamState.Running, EventsPublished: p.Value.Events, LastPublishedAt: p.Value.Last))
            .ToArray(),
        [new SourceMetric("synthetic_messages_planned", MetricType.Gauge, "changes the synthetic source publishes in a run", (double)options.Streams * options.Messages)]);

    public void LogHealth() => log.LogInformation("synthetic: {Published} of {Planned} published", _published.Values.Sum(p => p.Events), (long)options.Streams * options.Messages);
}
