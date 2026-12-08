using System.Diagnostics;
using System.Globalization;
using System.Text;
using LogMiner.Nats;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace LogMiner.Verify;

/// <summary>
/// logminer-verify: reads a JetStream stream from its first message with an ordered, ephemeral consumer (the only thing it creates on the
/// server; it acknowledges nothing and publishes nothing) and says whether the stream matches its tables.
/// Exit code 0: no difference; 1: differences (or messages that cannot be read); 2: usage, or the stream cannot be read; 3 (--strict only): no
/// difference, but a table is not verified.
/// </summary>
internal static class Program
{
    private const string Usage = """
        logminer-verify --stream <name> [--url nats://127.0.0.1:4222] [--subject cdc.>] [--creds <file>] [--follow] [--json] [--strict]
                        [--examples 5] [--replay-window 100000] [--emptied-keys 1000000] [--emptied-keys-total 10000000]
                        [--clustered-keys <schema.table,...|*>] [--ignore-load-rows]

          Reads the stream from its first message and compares it with its tables: every change against the row the stream had (chain), and
          every historical load, row by row, against the state the stream has built.
          The connection is the service's: the environment variables LogMiner__Sink__NatsJetStream__* (Url, Stream, User, Password, Token,
          NKeySeedFile, CredentialsFile, TlsMode, TlsCaFile, TlsCertFile, TlsKeyFile, TlsInsecureSkipVerify); --stream, --url and --creds
          take precedence. In a pod: kubectl exec <pod> -- dotnet /app/verify/logminer-verify.dll
          --follow            keep running; report differences as they come; Ctrl+C prints the report and exits with 0
          --json              the report as JSON on standard output
          --strict            exit code 3 when there is no difference but a table is not verified (no complete load to compare with, no
                              key, or not fully checked)
          --examples          examples kept per table and kind of difference
          --replay-window     message ids of load rows remembered per database to pass over repeats (0: none)
          --emptied-keys      keys the stream emptied before a load of a table ended that are remembered per table (37 bytes each); a
                              table that empties more keeps those and is not fully checked until a load of it ends, and is never reported
                              as verified. A table whose last load is older than the stream keeps them for the whole run
          --emptied-keys-total  the same for all tables together (10,000,000: about 370 MB); past it the table that would remember one more
                              is not fully checked, as above
          --clustered-keys    tables whose primary key (or unique key) is the clustered index, in any database, or * for all: there a lost
                              change between an insert and the next change of its row in one transaction is told at once. Do not list a
                              heap or a table clustered on other columns (a MERGE there gives a false difference)
          --ignore-load-rows  do not compare the number of rows a load announces with the rows that arrived
          exit code: 0 no difference, 1 differences, 2 usage or connection
        """;

    private static async Task<int> Main(string[] args)
    {
        string subject = "cdc.>";
        string? stream = null;
        var given = new Dictionary<string, string>(StringComparer.Ordinal);
        NatsConnectionOptions connection;
        bool follow = false, json = false, strict = false, loadRows = true;
        int examples = 5, window = 100_000, emptied = new VerifierOptions().EmptiedKeys;
        var emptiedTotal = new VerifierOptions().EmptiedKeysTotal;
        string[] clustered = [];
        try
        {
            for (var i = 0; i < args.Length; i++)
            {
                string Value() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"{args[i]} needs a value");
                switch (args[i])
                {
                    case "--url": given["Url"] = Value(); break;
                    case "--stream": stream = Value(); break;
                    case "--subject": subject = Value(); break;
                    case "--creds": given["CredentialsFile"] = Value(); break;
                    case "--follow": follow = true; break;
                    case "--json": json = true; break;
                    case "--strict": strict = true; break;
                    case "--ignore-load-rows": loadRows = false; break;
                    case "--examples": examples = int.Parse(Value(), CultureInfo.InvariantCulture); break;
                    case "--replay-window": window = int.Parse(Value(), CultureInfo.InvariantCulture); break;
                    case "--emptied-keys": emptied = int.Parse(Value(), CultureInfo.InvariantCulture) is >= 0 and var n ? n : throw new ArgumentException("--emptied-keys is 0 or more"); break;
                    case "--clustered-keys": clustered = Value().Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries); break;
                    case "--emptied-keys-total": emptiedTotal = long.Parse(Value(), CultureInfo.InvariantCulture) is >= 0 and var m ? m : throw new ArgumentException("--emptied-keys-total is 0 or more"); break;
                    case "--help" or "-h" or "-?": Console.Out.WriteLine(Usage); return 0;
                    default: throw new ArgumentException($"unknown argument {args[i]}");
                }
            }
            stream ??= Environment.GetEnvironmentVariable(NatsConnectionOptions.EnvironmentPrefix + "Stream") is { Length: > 0 } fromEnvironment ? fromEnvironment
                : throw new ArgumentException($"--stream is required (or {NatsConnectionOptions.EnvironmentPrefix}Stream)");
            // --creds replaces whatever way to log in the environment has (a pod's user and password)
            string[] logins = ["User", "Password", "Token", "NKeySeedFile"];
            connection = NatsConnectionOptions.Read(key => given.TryGetValue(key, out var value) ? value
                : given.ContainsKey("CredentialsFile") && logins.Contains(key) ? null
                : Environment.GetEnvironmentVariable(NatsConnectionOptions.EnvironmentPrefix + key));
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException)
        {
            Console.Error.WriteLine(ex.Message);
            Console.Error.WriteLine(Usage);
            return 2;
        }

        using var stop = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); };
        var verifier = new StreamVerifier(new VerifierOptions { Examples = examples, ReplayWindow = window, CheckLoadRows = loadRows, EmptiedKeys = emptied, EmptiedKeysTotal = emptiedTotal, ClusteredKeys = clustered });
        // while following, a difference is said when it is found; the report comes at the end. A note (a table no longer fully checked) is said at once
        if (follow) verifier.OnDifference = d => Console.Error.WriteLine($"DIFFERENT {d}");
        verifier.OnNote = n => Console.Error.WriteLine(n);
        var notes = new List<string>();
        var facts = new StreamFacts();
        try
        {
            await ReadAsync(verifier, connection, stream, subject, follow, notes, facts, stop.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            if (!follow) { Console.Error.WriteLine("interrupted before the end of the stream: nothing is said about it"); return 2; }
        }
        catch (Exception ex) when (ex is NatsException or TimeoutException or IOException or System.Net.Sockets.SocketException or OperationCanceledException)
        {
            Console.Error.WriteLine($"cannot read stream {stream} at {connection.Describe()}: {ex.GetType().Name}: {ex.Message}");
            return 2;
        }

        var report = verifier.Report();
        if (facts.Deleted > 0)
        {
            // A roll-up of heartbeats leaves a hole where each one it replaced was, and the server keeps no subject of what it removed: on a stream that allows
            // roll-ups and holds heartbeats the holes cannot be told from deleted changes. A change that is missing is what the comparisons find.
            notes.Add(facts.Rollups && report.Heartbeats > 0
                ? string.Create(CultureInfo.InvariantCulture, $"{facts.Deleted} message(s) inside the stream are not there any more: it allows roll-ups and keeps only the newest heartbeat of each database, and what a roll-up replaced cannot be told from a deleted change (the server keeps no subject of either); a change that is missing shows below, in the comparisons")
                : string.Create(CultureInfo.InvariantCulture, $"{facts.Deleted} message(s) inside the stream are gone (deleted, or removed by a limit per subject)"));
        }
        if (json) Console.Out.WriteLine(report.ToJson());
        else
        {
            foreach (var n in notes) Console.Out.WriteLine(n);
            Console.Out.Write(report.ToText());
            Console.Out.WriteLine(!report.Clean ? "RESULT: DIFFERENT - the stream does not match its tables"
                : report.Tables.Count == 0 ? "RESULT: nothing to verify"
                : report.Count(Verdict.NotVerifiedYet) + report.Count(Verdict.CannotBeVerified) > 0 ? "RESULT: no difference; not every table is verified (see above)"
                : "RESULT: verified - every table was compared with a historical load and nothing differs");
        }
        if (follow) return 0;
        return !report.Clean ? 1 : strict && report.Count(Verdict.NotVerifiedYet) + report.Count(Verdict.CannotBeVerified) > 0 ? 3 : 0;
    }

    /// <summary>What the stream's state says before it is read: messages inside it that are not there, and whether it allows roll-ups.</summary>
    private sealed class StreamFacts
    {
        public long Deleted;
        public bool Rollups;
    }

    private static async Task ReadAsync(StreamVerifier verifier, NatsConnectionOptions connection, string streamName, string subject, bool follow, List<string> notes, StreamFacts facts, CancellationToken ct)
    {
        var nats = new NatsConnection(connection.ApplyTo(NatsOpts.Default with
        {
            Name = $"logminer-verify@{Environment.MachineName}",
            HeaderEncoding = Encoding.UTF8,
            // one reader that is never faster than the server: wait, never drop
            SubPendingChannelFullMode = System.Threading.Channels.BoundedChannelFullMode.Wait,
        }));
        await using (nats.ConfigureAwait(false))
        {
            await nats.ConnectAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
            var js = new NatsJSContext(nats);
            var stream = await js.GetStreamAsync(streamName, cancellationToken: ct).ConfigureAwait(false);
            var state = stream.Info.State;
            notes.Add(string.Create(CultureInfo.InvariantCulture, $"stream {streamName} at {connection.Servers}: {state.Messages} message(s), sequence {state.FirstSeq} to {state.LastSeq}, the first of {state.FirstTs}; subject {subject}"));
            if (state.FirstSeq > 1) notes.Add(string.Create(CultureInfo.InvariantCulture, $"the stream no longer holds its first {state.FirstSeq - 1} message(s) (limits or a purge): a table is verified from its first complete load that is still in the stream"));
            // what this says depends on whether heartbeats are among what is read: said after the read
            (facts.Deleted, facts.Rollups) = (state.NumDeleted, stream.Info.Config.AllowRollupHdrs && !stream.Info.Config.DenyPurge);
            foreach (var n in notes) Console.Error.WriteLine(n);

            var consumer = await js.CreateOrderedConsumerAsync(streamName, new NatsJSOrderedConsumerOpts { FilterSubjects = [subject], DeliverPolicy = ConsumerConfigDeliverPolicy.All }, ct).ConfigureAwait(false);
            var clock = Stopwatch.StartNew();
            var said = TimeSpan.Zero;
            ulong pending = 0;
            var empty = 0;
            while (true)
            {
                // what is there now, without waiting: an empty answer is the end of the stream as the server sees it
                var got = 0;
                await foreach (var m in consumer.FetchNoWaitAsync<NatsMemoryOwner<byte>>(new NatsJSFetchOpts { MaxMsgs = 4096 }, cancellationToken: ct).ConfigureAwait(false))
                {
                    using var data = m.Data;
                    got++;
                    string? id = null;
                    if (m.Headers is { } headers && headers.TryGetValue("Nats-Msg-Id", out var ids) && ids.Count > 0) id = ids[0];
                    verifier.Add(m.Subject, data.Span, id, m.Metadata?.Sequence.Stream ?? 0, m.Metadata?.Timestamp ?? default);
                    pending = m.Metadata?.NumPending ?? 0;
                }
                if (clock.Elapsed - said > TimeSpan.FromSeconds(10))
                {
                    said = clock.Elapsed;
                    Console.Error.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{verifier.Messages} messages read, {verifier.Differences} difference(s) so far"));
                }
                if (got > 0) { empty = 0; continue; }
                // the server said more was to come and then gave nothing: asked again, and never taken for the end ("verified" over a part)
                if (pending > 0 && ++empty <= 20) { await Task.Delay(250, ct).ConfigureAwait(false); continue; }
                if (pending > 0) throw new TimeoutException(string.Create(CultureInfo.InvariantCulture, $"the server holds {pending} more message(s) behind sequence {verifier.Report().LastSequence} and does not deliver them"));
                if (!follow) return;
                await Task.Delay(250, ct).ConfigureAwait(false);
            }
        }
    }
}
