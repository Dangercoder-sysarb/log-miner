# Adding a sink or a source

The service runs one source into one sink chain. Both plug in: a project of its own that references
[`src/LogMiner.Abstractions`](../src/LogMiner.Abstractions) (namespace `LogMiner.Hosting`; it brings `LogMiner.Core`, where `ISink`, `SinkMessage`
and `StreamPosition` are), and one line in [`src/LogMiner.Service/Program.cs`](../src/LogMiner.Service/Program.cs) with a `ProjectReference` in
`LogMiner.Service.csproj`. Nothing in `LogMiner.Core`, `LogMiner.SqlServer` or the rest of the service changes.

[`tests/LogMiner.TestPlugins`](../tests/LogMiner.TestPlugins) is the smallest example of both, built against the abstractions alone: a synthetic
source and a sink that collects in memory. `PluginTests` runs them in the service's own host and checks what the probes, `/metrics` and the health
line say. The real ones are the examples to read for anything harder.

```
LogMiner:Source:Type                                LogMiner:Sink:Type
ISourceProvider ──Create──▶ ISource ──SendAsync──▶ [SpoolSink] ──▶ ISink ◀──Create── ISinkProvider
                              │ reads its log, keeps its positions,      (the chain: built by the host, started by the source,
                              │ lets go of its log behind them            disposed by the host at the end of the run)
                              └─ Status, LogHealth ──▶ CaptureWorker: /livez, /readyz, /metrics, the health line
```

## How a run goes

1. **Once, at the start**, the host picks the providers by `LogMiner:Source:Type` (default `sqlserver`) and `LogMiner:Sink:Type` (default
   `nats-jetstream`) and asks both for `Problem`. A problem ends the process with exit code 2 and the log names it (`configuration: ...`). Then it
   logs both `Describe` lines.
2. **Every run** builds the sink chain (the provider's sink, with the spool in front when `LogMiner:Sink:Spool:Enabled`), creates a new source and
   calls `StartAsync`. The source prepares (its state, its lease, its checks), tells the host while it waits as the standby (`ISourceHost.Standby`)
   and when it may start (`ISourceHost.Starting`), starts the sink once it may publish, and returns once it captures. From then on the host calls
   `CheckAsync` every 2 s; the same loop tells `/livez` that the run is alive, so a check that hangs for 2 minutes is reported as stuck.
3. **Whatever ends a run** (an exception from `StartAsync` or `CheckAsync`, a sink whose health says `Failed`, the end of the process), the host
   calls `StopAsync` (10 s), disposes the sink (10 s; a stop that waits for the destination ends with it), waits 5 s more for the stop, and calls
   `DisposeAsync` (5 s). If a part does not end, neither does the process: exit code 5, because something of the old run could publish after the
   new one. Otherwise the next run starts after 1 s, doubling up to 30 s, from the durable state.
4. A source that has to end the process for good returns an exit code from `StartAsync` after logging why (the SQL Server source returns 4 when
   the self-test fails). 2, 4 and 5 are the host's meanings; use others for new reasons.

Settings are read once: a source is given the section `LogMiner` as it was at the start (`SourceContext.Settings`) and its own part,
`LogMiner:Source:{Type}` with the type in Pascal case (`my-source` is `LogMiner:Source:MySource`). A sink is given `LogMiner:Sink:{Type}`, named
the same way, when each run creates it. In a pod they are environment variables (`LogMiner__Source__MySource__Url`).

## A sink

Implement `ISink` (in `LogMiner.Core/Sinks`) and an `ISinkProvider`. What the pipeline relies on is in `ISink`'s documentation; in short:

- **Order per key.** A caller keeps at most one unacknowledged `SendAsync` per key, because a failure found inside a sink cannot stop a later call
  the caller has already made. Within a call, store a key's messages in order, and after one fails store no later message of that key from the
  same call. Different keys may go in parallel.
- **An acknowledgement means durable.** The task `SendAsync` returns completes only when every message is durably accepted (a JetStream PubAck, Kafka
  `acks=all`, an HTTP 2xx after the commit), and faults if any is not. The source saves its positions and lets go of its log only behind
  acknowledgements; SQL Server keeps a change for `ReleaseIntervalMs` after that. A destination that acknowledges what is only in memory can lose it
  with its host's power, and then only receipts (below) notice.
- **At least once, with deterministic ids.** A replay carries the same `MessageId`. Hand it to the destination's de-duplication (JetStream's
  `Nats-Msg-Id`, an HTTP `Idempotency-Key`, a primary key and `ON CONFLICT DO NOTHING` in a table).
- **No retry that reorders.** The simplest correct sink does not retry: it faults the acknowledgement, and the source (or the spool) sends again
  in order.
- **Receipts, audit, verify** (optional, and what makes a destination's loss visible). `ReceiptOf(stream)` is a token for the newest message the
  destination acknowledged of a stream; it is saved with the stream's position. At every start the source shows the destination its receipts
  (`VerifyAsync`): one it no longer has means it lost what it acknowledged, and the stream goes back to its safe position, which SQL Server still
  holds (further, when the destination's newest change says that it lost more: below), and publishes it again; another destination is a recorded gap.
  A destination that removes messages by itself, and so cannot tell one it removed from one it lost, answers `NotChecked`: the stream goes on from its
  position and is reported `NOT COMPARED`; `UnsupportedRetention` then says so in a sentence, which the source logs at every start and in every health
  line (`JetStreamSink`: a stream with interest or work-queue retention or a limit per subject).
  Before the source lets go of its log for good, it asks `AuditAsync` whether the destination still holds what it acknowledged; while it does not, the
  log of those streams is not released (`THE LOG OF <n> DATABASE(S) IS NOT RELEASED`). A sink without them is trusted. `JetStreamSink` has all three
  (stream, its creation time, sequence and message id).
- **What it holds of a stream** (optional: `NewestChangesAsync`). For given streams, each with a `StreamQuery` (where its changes go, as a pattern
  with the parts that vary as `*`; the stream's identity as its changes carry it, `SinkMessage.Stream`; what the ids of its messages begin with; the
  receipt stored with its position; and the position as a bound, `StoredAt`), a `StreamHolding`: the newest *change* of that identity the destination holds, as it holds it (message id,
  headers, payload, and the position if it keeps one; never a heartbeat, never a row or marker of a load), and `Later`, a message of the same
  database but another identity that it stored after everything of this one (the source made a new identity of the database from a durable
  position; a state from before that came back). Left out: it cannot tell (the default, and the answer when it would be ambiguous). `Failure`: it
  cannot be asked now (slow, a permission missing); the source does not start the stream until it can be. **Newest** is the newest change of the
  identity it holds (the highest position), at least among those it stored after the position was saved: a destination that stores messages in the
  order they were sent and drops one it already holds has it last; one that stores a change sent again after newer ones (JetStream after its duplicate
  window) reads back from its last message with `NewestChangeScan`, which says where nothing further back can have been stored after the position was
  saved (the receipt's sequence while the destination stands by it, otherwise the first change at or below `StoredAt`); what it holds after it went back
  must be a prefix of what it had stored (a tail lost, nothing in the middle);
  with more than one key per database (`PartitionKey` `Table` or `RowKey`) a destination with a lane per key may store a later commit before an earlier
  one, and the source records a gap when such a destination went back further than the safe position. Before anything is sent, the source compares the
  answer with its own history: a source that went back without saying so (a whole-server restore, design.md) and a destination that went back further
  than the safe position are found that way. Without it a whole-server restore is noticed only from the log (a position beyond its end, or not of it),
  each start logs every database it could not compare, and a destination that lost what it acknowledged is taken back to the safe position with a gap.
  `JetStreamSink` reads the newest message on the database's subjects (one request), and further back past loads, other identities and changes sent
  again through a consumer; `PostgresSink` keeps the newest change of each stream in `streams`, with its row, replaced only by a higher position.
  A sink that wraps another (a spool, a recorder, a test double around a real sink) forwards it: the interface has a default, so the build does not
  notice one that does not, and the wrapped destination would then say nothing (`SpoolSink` forwards it and adds what an earlier run with
  `AckOn=Spooled` left on its disk). Asked with `StreamQuery.Lost` (the destination does not have what it acknowledged, and the source asks how far
  back it went), a wrapper that holds what the destination is to store yet answers with the destination's own holding: what it holds itself is not a
  prefix of what the destination stored (`SpoolSink` drops it, and answers "cannot tell" for a database whose records it handed over before it was
  asked: they may be stored behind the destination's new end). A destination ignores the flag. A sink that cannot answer keeps the default: `FileSink`, and `CollectingSink` of `tests/LogMiner.TestPlugins`,
  which shows that a sink with only the required members works (its databases are logged as not compared, and counted in
  `logminer_databases_not_compared`).
- **Heartbeats.** A message of kind `Heartbeat` says a stream is alive and carries no data. It comes alone in its call, on a key of its own that no
  change has (SQL Server's: `<db>/_heartbeat`); the source does not wait for its acknowledgement before it sends changes again, and keeps at most
  one heartbeat of a stream unacknowledged. Let it fail alone: one that is refused or gets no answer must never fail or hold up a change
  (`JetStreamSink` fails an unanswered heartbeat at its deadline and keeps the connection). Never count it as a message of its stream: not as the
  newest acknowledged one (receipt, audit, the check of a new connection), not as an event; its acknowledgement never moves a position. It may be
  stored apart from the data (another subject or table) and only the newest of a destination kept (`JetStreamSink` sends a roll-up where the stream
  allows them), so its `Destination` is never one that data goes to. After `StartAsync`, `HeartbeatRetention` says, for the log, when the
  destination keeps every one instead (null: it keeps the newest, or cannot tell). `SpoolSink` passes heartbeats to its sink directly with
  `AckOn=Delivered` and refuses them with `AckOn=Spooled`.
- **One sink per run.** The provider creates a new one for every run. The source calls `StartAsync` once it may publish (a standby never does); the
  host disposes it when the run ends. `Health.Failed` (it will not recover by itself) ends the run.
- **The spool** stores messages as records whose position is SQL Server's (14 bytes): a message with a position of another length is refused with
  a message that says so. Without the spool any length works.
- `Problem` checks the section before anything starts (exit code 2 with its message); `Describe` is the log line, never with a secret.
  `MaxPayloadBytes` makes larger events come with their largest values marked as unavailable. A provider registered by its type gets the service's
  configuration if its constructor asks for `IConfiguration` (the Postgres sink's does, for the miner's name, `LogMiner:ServerName`).

Examples: `FileSink` and `FileSinkProvider` (append, fsync, acknowledge), `JetStreamSink` and `NatsJetStreamSinkProvider` (a lane per key, nothing
sent late, receipts and audit), `PostgresSink` and `PostgresSinkProvider` in [`src/LogMiner.Postgres`](../src/LogMiner.Postgres) (a sink of its own
project: a transaction per call, receipts in a table of the destination; [postgres.md](postgres.md)), `NullSinkProvider`, and `CollectingSink` in the
test plug-ins.

## A source

Implement `ISource` and an `ISourceProvider` (both in `LogMiner.Abstractions`). A source owns everything about its log:

- **Reading, and the messages.** It turns what it reads into `SinkMessage`s: `Database` names the stream (SQL Server: the database), `Stream` is
  the ordered stream in which positions compare (SQL Server: the database and its incarnation), `Position` is a `StreamPosition`, bytes that
  compare in the stream's order (SQL Server: `SqlServerPosition`, the commit LSN and the sequence, big endian), `Key` the order the sink keeps,
  and a deterministic `MessageId`. It keeps the sink's rules: one unacknowledged call per key, and after a failure it goes back to its durable
  position and sends again in order, never past what was not acknowledged.
- **Positions.** It saves a stream's position only behind acknowledgements, durably, and never moves a durable position back. It resumes from
  it after any failure.
- **Letting go of its log** (SQL Server: `sp_repldone`) only behind acknowledged *and* durable positions, and after the sink's audit, because that
  is the point of no return. When `SourceContext.AcknowledgedLocally` (a spool that acknowledges on its own fsync) it may do so only if its
  positions are on that same disk; otherwise `Problem` refuses, as the SQL Server source refuses `State=SqlServer` with `Spool.AckOn=Spooled`.
- **Gaps.** When the log no longer has what follows a position (somebody else released it, the database was restored), it records the gap
  durably, where operators look, before the stream moves on, and reports it loudly. Never skip silently.
- **A lease** when two instances may run: only the holder saves positions and publishes, and every save checks that it still holds it.
- **What the host shows.** `Status` lists the streams (name, state, fault, events published, last published time, gaps, open transactions, and its
  heartbeats: sent, failed, the last one, the last error, stale) and the source's own numbers (`SourceMetric`, each printed in a place of `/metrics`
  it chooses). A source whose streams can end within a run (SQL Server: a database dropped, renamed or restored) gives the run's totals as well
  (`SourceStatus.Totals`: events, gaps, heartbeats, also of streams no longer listed and gaps it recorded outside a stream); the host's counters read
  them instead of the sums of the streams listed, which would go back. A source metric may have a unit (UCUM, for OTLP) and labels (a small fixed set,
  never one value per stream); a counter counts from zero in every run, and the host adds the runs that ended. The source's metrics are served in the
  standby too: what it says while it waits. A source that knows when a change was committed reports the
  newest batch's publish lag per stream (`StreamStatus.PublishLag`) and every batch's to `ISourceHost.Published` (the host's histogram; free while nobody
  collects it). Numbers that belong to no run (the SQL Server source: the log of the databases) come from the provider (`ISourceProvider.Metrics`), served
  in every phase, also between two runs. All of it goes out as `/metrics` and, when configured, over OTLP: [monitoring.md](monitoring.md). A source that sends heartbeats says so with `SourceStatus.Heartbeats` (their interval, and runs and failures of an action that makes
  every stream change); the host then prints the `logminer_heartbeat*` metrics and logs what is wrong with them. Only then: without heartbeats,
  `/metrics` is what it was. `LogHealth` logs what operators should know at every
  health interval. Lines operators know from the service (where it reads from, the lease, the self-test) go to `SourceContext.Log`, the host's log.
  `/metrics` and the health line call streams databases, for every source.

What it can take from the repository: the sinks and the spool, the host (runs, retries, probes, metrics, the health line), `StreamPosition`, and
`ISink`'s receipts, audit and newest changes for its own checks. The capture state machine (`DatabaseCapture`), `Checkpoint` and
`CheckpointCoordinator`, the JSON envelope (`ChangeEventJson`, `EventEncoder`) and the consumer contract in [nats.md](nats.md) are SQL Server's: an LSN triple with a
held-back bookmark, `sp_repldone`, and `commit_lsn` in every message. Another source writes its own, documents what a consumer gets, and keeps its
message ids deterministic.

Examples: `SqlServerSource` and `SqlServerSourceProvider` in [`src/LogMiner.SqlServer.Hosting`](../src/LogMiner.SqlServer.Hosting) (state store
and lease, self-test, doorbell, capture engine; its settings are at the top of `LogMiner`, where they were before sources plugged in), and
`SyntheticSource` in the test plug-ins (the smallest: a standby, a failing run, heartbeats, its own metric).

## Registering

```csharp
// src/LogMiner.Service/Program.cs, next to the built-in ones
builder.Services.AddSingleton<ISourceProvider, MySourceProvider>();
builder.Services.AddSingleton<ISinkProvider, MySinkProvider>();
```

and in `src/LogMiner.Service/LogMiner.Service.csproj` a `<ProjectReference>` to the project. Then `LogMiner__Source__Type=my-source` (or
`LogMiner__Sink__Type=my-sink`) selects it. A type that is not registered stops the service with exit code 2 (`unknown source type '...'`).

## What is tested, and what is not

- *Tested*: a source and a sink of another project, built against `LogMiner.Abstractions` alone, run in the service's host: the standby is ready and
  does not touch the destination, the run publishes in order and its heartbeats are not counted, a failing run is started again, an exit code
  ends the process, and the probes,
  `/metrics` and the health line show it (`PluginTests`). The SQL Server source through the same seam passes the service's tests (`ServiceTests`,
  `ContainerSettingsTests`), and its `/metrics` and log lines were compared with those of the version before the seam: the same apart from the
  times and counts that move.
- *Tested*: a real sink of its own project, the Postgres sink, plugged in by one line in `Program.cs` and a project reference, nothing else in the
  service, `LogMiner.Core` or `LogMiner.SqlServer` changed: the real service delivers to it (`PostgresServiceTests`) and the engine's receipts and audit
  work through it ([postgres.md](postgres.md)); so does what it holds of a stream (`NewestChangesAsync`, added later to the sink and to `ISink`).
- *Not done*: there is no second real source. The seam is exercised by a synthetic one, so what a real one needs beyond it (its own envelope, its
  own checkpoint and release) is not proven here.
