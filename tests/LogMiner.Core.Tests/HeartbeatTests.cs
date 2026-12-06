using System.Text;
using LogMiner.Sinks;
using Xunit;

namespace LogMiner.Core.Tests;

/// <summary>
/// Heartbeats as a consumer gets them (a format of its own, as literals), the subjects they may have, and the spool: it never holds one, and a heartbeat
/// the destination refuses holds up nothing. What they claim is the pipeline model's (CapturePipelineProperties).
/// </summary>
public class HeartbeatTests
{
    private static readonly EventEncoder Encoder = new(new EncoderOptions { ServerName = FormatGoldenTests.Server });

    private static SinkMessage Beat(string database = "tenant_0042", long sentAt = 1796551200250) =>
        Encoder.EncodeHeartbeat(database, FormatGoldenTests.Incarnation, new Lsn(0x3D, 0x5A0, 0x3), new DateTimeOffset(2026, 12, 6, 10, 15, 0, 125, TimeSpan.Zero),
            new Lsn(0x3D, 0x558, 0x46), TimeSpan.FromSeconds(60), sentAt);

    [Fact]
    public void A_heartbeat_is_as_documented()
    {
        var m = Beat();
        Assert.Equal(SinkMessageKind.Heartbeat, m.Kind);
        // a key of its own: no change of the database has it, whatever PartitionKey is (a heartbeat that fails fails no change)
        Assert.Equal(("tenant_0042", (string?)null, false, "cdc.sql01.tenant_0042._heartbeat", "tenant_0042/_heartbeat", "application/json"),
            (m.Database, m.Stream, m.Position.HasValue, m.Destination, m.Key, m.ContentType));
        Assert.Equal("sql01:tenant_0042:942A93C48466:hb:1796551200250", m.MessageId);
        Assert.Equal([new("lm-db", "tenant_0042"), new KeyValuePair<string, string>("lm-op", "h")], m.Headers);
        Assert.Equal("""{"op":"h","key":null,"before":null,"after":null,"source":{"server":"sql01","db":"tenant_0042","incarnation":"942A93C48466","lsn":"0000003D:000005A0:0003"},"heartbeat":{"read_at":"2026-12-06T10:15:00.125Z","last_commit_lsn":"0000003D:00000558:0046","interval_ms":60000},"ts_ms":1796551200250}""",
            Encoding.UTF8.GetString(m.Payload.Span));

        // nothing acknowledged yet; names escaped in the id as in every other, sanitised in the subject, percent-encoded in the header
        var odd = Encoder.EncodeHeartbeat("tenant:ä %\n", FormatGoldenTests.Incarnation, new Lsn(1, 2, 3), DateTimeOffset.UnixEpoch, default, TimeSpan.FromMilliseconds(1500), 7);
        Assert.Equal("sql01:tenant%3A%C3%A4%20%25%0A:942A93C48466:hb:7", odd.MessageId);
        Assert.Equal("cdc.sql01.tenant_____._heartbeat", odd.Destination);
        Assert.Equal("tenant:ä %25%0A", odd.Headers[0].Value);
        Assert.Contains("\"heartbeat\":{\"read_at\":\"1970-01-01T00:00:00.000Z\",\"last_commit_lsn\":null,\"interval_ms\":1500},\"ts_ms\":7}", Encoding.UTF8.GetString(odd.Payload.Span), StringComparison.Ordinal);

        // one id per beat: the destination's de-duplication never drops one
        Assert.NotEqual(Beat(sentAt: 1).MessageId, Beat(sentAt: 2).MessageId);
        Assert.NotEqual(Beat("a").MessageId, Beat("b").MessageId);
    }

    /// <summary>The pump does not wait for a heartbeat, so it must not share an order with the changes: a sink that fails what follows a failed message
    /// of its key would fail them.</summary>
    [Theory]
    [InlineData(PartitionKeyMode.Database)]
    [InlineData(PartitionKeyMode.Table)]
    [InlineData(PartitionKeyMode.RowKey)]
    public void A_heartbeat_has_a_key_no_change_has(PartitionKeyMode mode)
    {
        var e = new EventEncoder(new EncoderOptions { ServerName = "s", PartitionKey = mode });
        foreach (var (db, schema, table) in new[] { ("tenant_0042", "dbo", "t"), ("tenant_0042", "dbo", "_heartbeat"), ("t.x", "dbo", "_heartbeat") })
        {
            var layout = new LogMiner.Schema.TableLayout(5, db, 1, schema, table, 1, LogMiner.Schema.DataCompression.None, []);
            var change = e.Encode(new LogMiner.Events.ChangeEvent { Table = layout, Op = LogMiner.Events.ChangeOp.Create, Lsn = new Lsn(1, 1, 1), CommitLsn = new Lsn(1, 1, 1), Sequence = 0 });
            Assert.NotEqual(change.Key, e.EncodeHeartbeat(db, "", new Lsn(1, 1, 1), DateTimeOffset.UnixEpoch, default, TimeSpan.FromSeconds(1), 1).Key);
        }
    }

    [Fact]
    public void A_template_of_its_own()
    {
        var e = new EventEncoder(new EncoderOptions { ServerName = "s", HeartbeatDestinationTemplate = "hb.{db}.{server}" });
        Assert.Equal("hb.d_b.s", e.EncodeHeartbeat("d.b", "", new Lsn(1, 1, 1), DateTimeOffset.UnixEpoch, default, TimeSpan.FromSeconds(1), 1).Destination);
    }

    [Theory]
    [InlineData("cdc.{server}.{db}._heartbeat", "cdc.{server}.{db}.{schema}.{table}", null)]
    [InlineData("hb.{server}.{db}", "cdc.{server}.{db}.{table}", null)]
    [InlineData("cdc.{server}-{db}", "cdc.{server}.{db}.{schema}.{table}", null)]
    [InlineData("cdc.{server}.{db}._heartbeat", "cdc.{server}.{db}.{table}", "as many parts")] // a table "_heartbeat" would have its subject
    [InlineData("hb.{server}.{db}._heartbeat.x", "cdc.{server}.{db}.{schema}.{table}", "as many parts")]
    [InlineData("cdc.{server}._heartbeat", "cdc.{server}.{db}.{schema}.{table}", "no {db}")]
    [InlineData("cdc.{server}.{db}.{table}", "cdc.{server}.{db}.{schema}.{op}.{table}", "may only contain")]
    [InlineData("cdc.{server}.{db}.*", "cdc.{server}.{db}.{schema}.{table}", "may only contain")]
    [InlineData("cdc.{server}.{db}.>", "cdc.{server}.{db}.{schema}.{table}", "may only contain")]
    [InlineData("cdc..{db}", "cdc.{server}.{db}.{schema}.{table}", "empty part")]
    [InlineData("", "cdc.{server}.{db}.{schema}.{table}", "empty part")]
    public void A_heartbeat_never_has_a_tables_subject(string template, string routing, string? problem)
    {
        var why = EventEncoder.HeartbeatTemplateProblem(template, routing);
        if (problem is null) Assert.Null(why);
        else Assert.Contains(problem, why, StringComparison.Ordinal);
    }

    /// <summary>A destination that refuses heartbeats, as a JetStream stream does whose subjects do not capture theirs.</summary>
    private sealed class RefusesHeartbeats : ISink
    {
        private readonly Lock _gate = new();
        public List<SinkMessage> Got { get; } = [];
        public string Name => "refuses-heartbeats";
        public SinkHealth Health => new(Name, true);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
        {
            lock (_gate) Got.AddRange(messages.Where(m => m.Kind == SinkMessageKind.Change));
            return ValueTask.FromResult(messages.Any(m => m.Kind == SinkMessageKind.Heartbeat) ? Task.FromException(new IOException("no stream captures the subject")) : Task.CompletedTask);
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static SinkMessage Change(int n) => new() { Database = "db", Destination = "cdc.s.db.dbo.t", Key = "db", MessageId = $"m{n}", Payload = Encoding.UTF8.GetBytes($"{{\"n\":{n}}}") };

    private static async Task<SpoolSink> SpoolAsync(ISink inner, SpoolAck ack, string dir)
    {
        var spool = new SpoolSink(inner, new SpoolOptions { Directory = dir, AckOn = ack });
        await spool.StartAsync(CancellationToken.None);
        return spool;
    }

    private static async Task SendAsync(ISink sink, params SinkMessage[] messages) => await (await sink.SendAsync(messages, CancellationToken.None)).WaitAsync(TimeSpan.FromSeconds(20));

    /// <summary>AckOn=Delivered: what came before was acknowledged because the destination has it; the heartbeat goes to it directly, behind that, and
    /// never into the spool. One that the destination refuses holds up nothing behind it.</summary>
    [Fact]
    public async Task With_delivered_acknowledgements_a_heartbeat_passes_the_spool()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-hb-" + Guid.NewGuid().ToString("N"));
        try
        {
            var inner = new MemorySink();
            await using (var spool = await SpoolAsync(inner, SpoolAck.Delivered, dir))
            {
                await SendAsync(spool, Change(1), Change(2));
                var spooled = spool.LastSeq;
                await SendAsync(spool, Beat("db"));
                Assert.Equal(spooled, spool.LastSeq);
                await SendAsync(spool, Change(3));
                Assert.Equal(["m1", "m2", Beat("db").MessageId, "m3"], inner.Snapshot().Select(m => m.MessageId));
                await Assert.ThrowsAsync<ArgumentException>(() => SendAsync(spool, Change(4), Beat("db")));
            }
            var refusing = new RefusesHeartbeats();
            Directory.Delete(dir, recursive: true);
            await using (var spool = await SpoolAsync(refusing, SpoolAck.Delivered, dir))
            {
                await SendAsync(spool, Change(1));
                await Assert.ThrowsAsync<IOException>(() => SendAsync(spool, Beat("db")));
                await SendAsync(spool, Change(2), Change(3));
                Assert.Equal(["m1", "m2", "m3"], refusing.Got.Select(m => m.MessageId));
                Assert.True(spool.Health.Healthy);
            }
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { } }
    }

    /// <summary>A destination that is down for changes until it is opened, and answers heartbeats at once.</summary>
    private sealed class HeldDestination : ISink
    {
        private readonly Lock _gate = new();
        private readonly List<string> _arrived = [];
        private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void Open() => _open.TrySetResult();
        public List<string> Arrived { get { lock (_gate) return [.. _arrived]; } }
        public string Name => "held";
        public SinkHealth Health => new(Name, true);
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public ValueTask<Task> SendAsync(IReadOnlyList<SinkMessage> messages, CancellationToken ct)
        {
            if (messages.Any(m => m.Kind == SinkMessageKind.Heartbeat)) { Add(messages); return ValueTask.FromResult(Task.CompletedTask); }
            return ValueTask.FromResult(DeliverAsync(messages));
        }
        private async Task DeliverAsync(IReadOnlyList<SinkMessage> messages) { await _open.Task; Add(messages); }
        private void Add(IReadOnlyList<SinkMessage> messages) { lock (_gate) _arrived.AddRange(messages.Select(m => m.MessageId)); }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>
    /// AckOn changed from Spooled to Delivered while the spool still holds records it acknowledged because they were on its disk (their sources moved on
    /// behind them): until those are delivered it takes no heartbeat, which would reach the destination ahead of them. Found by a review: it went to the
    /// destination at once.
    /// </summary>
    [Fact]
    public async Task After_spooled_acknowledgements_a_heartbeat_waits_for_what_they_left()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-hb-" + Guid.NewGuid().ToString("N"));
        try
        {
            var down = new HeldDestination();
            await using (var spool = await SpoolAsync(down, SpoolAck.Spooled, dir))
                await SendAsync(spool, Change(1), Change(2), Change(3)); // acknowledged: on this disk
            Assert.Empty(down.Arrived);
            var slow = new HeldDestination();
            await using (var spool = await SpoolAsync(slow, SpoolAck.Delivered, dir))
            {
                var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => SendAsync(spool, Beat("db")));
                Assert.Contains("still holds 3 record(s)", refused.Message, StringComparison.Ordinal);
                Assert.Empty(slow.Arrived);
                slow.Open();
                for (var i = 0; i < 500 && spool.DeliveredSeq < 3; i++) await Task.Delay(10);
                await SendAsync(spool, Beat("db"));
                Assert.Equal(["m1", "m2", "m3", Beat("db").MessageId], slow.Arrived);
            }
            // started again, still with Delivered: nothing of that run is left, so heartbeats pass at once
            var next = new MemorySink();
            await using (var spool = await SpoolAsync(next, SpoolAck.Delivered, dir)) await SendAsync(spool, Beat("db"));
            Assert.Equal([Beat("db").MessageId], next.Snapshot().Select(m => m.MessageId));
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { } }
    }

    /// <summary>AckOn=Spooled: an acknowledgement means "on this disk", so a heartbeat would claim more than the destination has. The spool refuses it.</summary>
    [Fact]
    public async Task With_spooled_acknowledgements_a_heartbeat_is_refused()
    {
        var dir = Path.Combine(Path.GetTempPath(), "lm-hb-" + Guid.NewGuid().ToString("N"));
        try
        {
            var inner = new MemorySink();
            await using var spool = await SpoolAsync(inner, SpoolAck.Spooled, dir);
            await SendAsync(spool, Change(1));
            var spooled = spool.LastSeq;
            var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => SendAsync(spool, Beat("db")));
            Assert.Contains("AckOn=Spooled", refused.Message, StringComparison.Ordinal);
            Assert.Equal(spooled, spool.LastSeq);
            await SendAsync(spool, Change(2));
            for (var i = 0; i < 200 && inner.Count < 2; i++) await Task.Delay(10);
            Assert.Equal(["m1", "m2"], inner.Snapshot().Select(m => m.MessageId));
        }
        finally { try { Directory.Delete(dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { } }
    }
}
