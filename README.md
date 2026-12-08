# logminer

Low-footprint, low-latency change data capture for SQL Server (TDE supported) that mines the **transaction log** through the
engine instead of running CDC capture jobs, built for instances with ~1,000+ databases, publishing to pluggable sinks
(NATS JetStream and Postgres included). Design, measurements and guarantees: [docs/design.md](docs/design.md). What a consumer gets (subjects, message
format, ordering, delivery guarantees, how to apply the changes): [docs/nats.md](docs/nats.md); from the Postgres sink: [docs/postgres.md](docs/postgres.md).
How to add a sink or a source: [docs/extending.md](docs/extending.md). Metrics, alert rules and a runbook: [docs/monitoring.md](docs/monitoring.md).

## Layout

| Path | |
|---|---|
| `src/LogMiner.Core` | row decoder, layouts as of an LSN (catalog undo), transaction assembler, capture state machine, checkpoint coordinator, sinks (`ISink`, spool, file, memory) |
| `src/LogMiner.SqlServer` | engine log reader (`fn_full_dblog`), schema loader, activity signals, `sp_repldone`, SQL Server state store + lease, gaps, self-test, capture engine |
| `src/LogMiner.SqlServer.Hosting` | the SQL Server source as the service runs it (`SqlServerSource`): its settings, state store and lease, self-test, doorbell and capture engine of a run |
| `src/LogMiner.Abstractions` | what a source or a sink of its own project needs (`ISourceProvider`, `ISource`, `ISinkProvider`; [docs/extending.md](docs/extending.md)) |
| `src/LogMiner.Nats` | NATS JetStream sink |
| `src/LogMiner.Postgres` | Postgres sink: every message a row of a table ([docs/postgres.md](docs/postgres.md)); a sink of its own project |
| `src/LogMiner.Service` | Windows service / console host (`logminer.exe`): runs the configured source into the configured sink, probes and metrics |
| `src/LogMiner.Verify` | compares the stream with the tables (`logminer-verify`) |
| `tests/` | Hegel property tests (unit, stateful models, real-engine integration); `tests/LogMiner.TestPlugins`: a source and a sink of their own project |
| `tools/LogMiner.Lab` | experiments and benchmarks (`lab service`, `lab e2e`, `lab xe…`, `lab sql <file>`) |
| `infra/` | SQL Server install/config scripts (state database, login), tenant generator, NATS config, Kubernetes manifests (`infra/k8s`, kustomize), alert rules (`infra/monitoring`) |
| `experiments/` | the log-format experiments the design rests on, with outputs |

## Prepare a SQL Server

SQL Server 2022, a single instance: availability groups and failover cluster instances are not supported yet ([docs/design.md](docs/design.md#availability-groups-and-failover-cluster-instances);
logminer says so in its log when it finds one; a failover cluster instance only by `SERVERPROPERTY('IsClustered')`, which is not measured under Pacemaker on
Linux and may not report one there).

```sql
EXEC sp_configure 'max text repl size', -1; RECONFIGURE;
-- per captured database: enable CDC on the tables, then drop the CDC jobs (logminer reads the log itself)
EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL;
EXEC sys.sp_cdc_drop_job @job_type = N'capture';
EXEC sys.sp_cdc_drop_job @job_type = N'cleanup';
```
Then create the state database: `infra/sqlserver/setup-logminer-db.sql`.

For millisecond latency SQL Server pushes log flushes to the miner through an extended-event session (no Windows privilege, nothing on disk).
The service's login needs `ALTER ANY EVENT SESSION`; without it the miner polls (p99 ~100 ms instead of ~7 ms):

```sql
GRANT VIEW SERVER STATE TO [domain\logminer];
GRANT ALTER ANY EVENT SESSION TO [domain\logminer];
```

## Run

With the .NET 11 SDK (`global.json`):

```powershell
dotnet build -c Release
# edit src/LogMiner.Service/appsettings.json (databases, sink), then:
dotnet run --project src/LogMiner.Service -c Release
# or install as a Windows service (it comes back from lost connections, leases and destinations by itself; this is for the process itself):
sc.exe create logminer binPath= "C:\path\to\logminer.exe" start= delayed-auto
sc.exe failure logminer reset= 86400 actions= restart/5000/restart/30000/restart/60000
sc.exe failureflag logminer 1
```

Run two instances (two hosts) for HA, with the same `ServerName`: one holds the lease and captures, the other waits and takes over.

On the database host it connects through shared memory with its Windows account. To connect to another host, set the parts of the connection
(`LogMiner:Sql`: `Host`, `Port`, `User`, `Password`, `Encrypt`, ...) or one whole `LogMiner:ConnectionString`, and for NATS `LogMiner:Sink:NatsJetStream`
(`Url`, `User`/`Password`, `Token`, `NKeySeedFile`, `CredentialsFile`, `TlsMode`, `TlsCaFile`, ...). Every setting can also be given as an environment
variable (`LogMiner__Sql__Host`). All of them: [docs/kubernetes.md](docs/kubernetes.md#settings).

To store the events in Postgres instead of NATS: `LogMiner:Sink:Type` `postgres`, and `LogMiner:Sink:Postgres` (`Host`, `Database`, `User`, `Password`,
`SslMode`, ... or one `ConnectionString`; the tables are created in the schema `logminer`, one schema per miner). How to read them: [docs/postgres.md](docs/postgres.md).

Exit codes: 2 configuration (the log names the setting), 4 the self-test failed, 5 a previous run did not come to an end.

On the NATS server set `sync_interval` well below `ReleaseIntervalMs` (`1s`; the default of 2m is too long) or use R3: what was acknowledged
since the last sync is lost when its host loses power. The miner notices that and publishes it again from SQL Server's log, which has it for
`ReleaseIntervalMs`.

### In Kubernetes

Fork the repository, and your fork's GitHub Actions publish the image to `ghcr.io/<owner>/<repository>`. Then, per SQL Server instance:

```bash
cp -r infra/k8s/example infra/k8s/sql01            # namespace, image, logminer.env (SQL Server, databases, NATS)
cp infra/k8s/sql01/secret.env.example infra/k8s/sql01/secret.env   # passwords; git-ignored
kubectl apply -k infra/k8s/sql01
```

Two pods per instance: one captures, the other takes over. No volume is needed; everything is configured by environment variables. The whole path,
from the fork to a running pod (SQL login, NATS permissions, TLS, every setting, what the log says when something is wrong):
**[docs/kubernetes.md](docs/kubernetes.md)**. What differs from running on the database host (latency, the rights of the login, failover times) is in
[docs/design.md](docs/design.md) under *Off the database host*.

## Verify a SQL Server build

The service verifies every new SQL Server version (after a CU) in a scratch database before it captures anything, and refuses to run if
something it relies on changed. Check a test server before patching production:

```powershell
logminer.exe --self-test "Data Source=testserver;Integrated Security=true;TrustServerCertificate=true"   # exit code 0 = verified, 4 = not
# also says whether the doorbell's push works on that build (if not, the service polls: slower, nothing lost)
```

## Missing changes are never silent

If somebody else releases the log (a CDC capture job, `sp_repldone` by hand, CDC switched off) and it is truncated before it was read, if a
table's CDC is disabled and enabled again, if rows are moved by `ALTER TABLE ... SWITCH`, or if a database is restored, the gap is recorded before the stream goes on, and by default the
affected tables are loaded again (`OnGap`: `Resync` | `Continue`):

```sql
SELECT * FROM logminer.dbo.gaps WHERE acknowledged = 0;
```

**A whole-server restore** (a VM restore, Instant Recovery, a snapshot of the disks put back) brings SQL Server back from older disks without a
RESTORE: its databases keep their incarnation, and what is written afterwards takes the positions and transaction ids of what was published after
the backup. Before anything is sent, every run compares each database's position with its log, and with what the destination holds of its stream
(its newest change, and anything of a later identity of the database); a run that outlives the restore ends when SQL Server is back. A database that
went back is recorded as a gap and goes on as a new stream: a new `source.incarnation`, under which nothing is passed over or dropped as a duplicate,
and a load that settles what only the lost history had (*measured*, also for the same backup restored twice; [docs/design.md](docs/design.md#backups-and-restores-veeam-and-others),
also for what it cannot notice: a database the destination says nothing comparable of is logged at every start as `NOT COMPARED`). The same
comparison finds a destination that went back further than the safe position (restored from an older backup): the stream goes back to the newest
change the destination still holds, and what SQL Server no longer has from there is a gap.

Backups do not take log the miner has not released: log backups (Veeam's "truncate logs" too), full backups, SIMPLE and back, BULK_LOGGED (*measured*).
A log that is full (9002) because the miner or NATS is down is freed once they are back: the miner reads and releases on a full log, and the next log
backup frees it. If it cannot wait, give the log room (`ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE`). Never free it with
`sp_repldone`: that gives up what the miner has not read.

If the log says `THE LOG OF <n> DATABASE(S) IS NOT RELEASED`, the stream does not hold what it acknowledged for them (purged, recreated, or the NATS
host lost power). What the stream *lost* is published again by itself at the next start or reconnect. What was *purged or deleted* on purpose is not:
SQL Server keeps everything of those databases since the last release; load them again, then restart the service.

## Does the stream match the tables?

```powershell
# request a historical load (next section), and when it is done:
dotnet run --project src/LogMiner.Verify -c Release -- --stream LOGMINER --url nats://127.0.0.1:4222   # exit code 0 = nothing differs, 1 = differences
```

It reads the stream only (no SQL Server, no acknowledgements) and checks every change against the row before it, and every load against what the
stream has built. `--follow` keeps watching, `--strict` also fails for tables that no load was compared with yet (or that it could not check
fully: more keys emptied before a table's first load ended than `--emptied-keys`, or than `--emptied-keys-total` for all tables, which it says).
`--clustered-keys dbo.orders,dbo.lines` (or `*`) names the tables whose key is the clustered index, which the stream does not say: a lost change
between an insert and the next change of its row in one transaction is then told at once there, not when a load ends.

## Heartbeats

Off by default. `LogMiner__Heartbeat__IntervalSeconds=60` makes every captured database publish a heartbeat at most every 60 s on
`cdc.<server>.<db>._heartbeat`, also when nothing of it changes: its log was read through an LSN, and every change up to there that is published at all is
in the stream before it. A database whose stream is stuck or faulted sends none, so their absence is the alarm (per database, or per server with
`cdc.<server>.*._heartbeat`). The stream keeps every heartbeat until its limits (about 520 bytes each), or only the newest of each database where it
allows roll-ups: the stream logminer creates does that with `LogMiner__Sink__NatsJetStream__AllowRollup=true`, at the price that anybody who may publish
to it can then purge it. `LogMiner__Heartbeat__ActionQuery` runs a statement in every captured database once per interval, so that quiet databases
have changes too. Details: [docs/nats.md](docs/nats.md#heartbeats).

## Monitoring

`/metrics` (Prometheus text, on `HealthPort`) on both instances, and the same metrics over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set: the phase, the
streams, what was published, the sink, heartbeats, and who holds the log of the instance's databases, how much and for how long (in every phase: the
standby says so too while the active instance is gone or stuck, and so does an instance whose runs start over). The alerting is the monitoring stack's: example rules in `infra/monitoring/prometheus-rules.yaml` (also as a
`PrometheusRule`, `infra/k8s/components/monitoring`) for no active instance, a gap, log held too long or too large, release blocked, heartbeats and more,
each with a runbook: [docs/monitoring.md](docs/monitoring.md).

## Historical loads

Request one with a row in the state database. It runs inside the database's live stream: no long transaction, resumable, and no table
lock, except for one chunk's reading when transactions on the table made that chunk be read again three times in a row (docs/design.md, section 4). Rows arrive as `op: "r"` events, in order with the changes, between two `op: "l"` markers (a consumer that does not need them passes over
them; what it holds and a whole load did not mention is gone from the table):

```sql
INSERT logminer.dbo.snapshot_requests (server_name, database_name, table_name) VALUES ('sql01', 'tenant_0042', 'dbo.orders');
INSERT logminer.dbo.snapshot_requests (server_name, database_name, table_name) VALUES ('sql01', 'tenant_0042', NULL); -- every captured table
INSERT logminer.dbo.snapshot_requests (server_name, database_name, table_name, chunk_size) VALUES ('sql01', '*', 'dbo.orders', 10000);
SELECT * FROM logminer.dbo.snapshot_requests;  -- status: requested → running → done | partial | failed, rows_emitted, error
```

Tables need a primary key or a unique clustered index. From code: `CaptureEngine.RequestSnapshot(database, table)`.

## Test

```powershell
dotnet test tests/LogMiner.Core.Tests            # properties + stateful models (no server needed)
dotnet test tests/LogMiner.Verify.Tests          # logminer-verify (no server needed)
$env:LOGMINER_IT_CS = "Data Source=127.0.0.1,14333;User ID=sa;Password=...;TrustServerCertificate=true;Encrypt=false"   # a throwaway lab instance
$env:LOGMINER_SOAK = 10                          # ten times as many random histories against the real engine
dotnet test tests/LogMiner.IntegrationTests      # needs LOGMINER_IT_CS: a lab SQL Server with the LogMinerTdeCert certificate; and nats-server (LOGMINER_NATS_SERVER)
                                                 # and for the Postgres sink LOGMINER_PG_CS (and LOGMINER_PG_RESTART, a command that restarts it;
                                                 # LOGMINER_PG_STANDBY_CS, _NAME, _STOP and _START for a real streaming standby of it)
$env:LOGMINER_LAB_CS = "Data Source=127.0.0.1,14333;..."   # the lab tool: also a throwaway instance (it creates and fills tenant_NNNN databases)
dotnet run --project tools/LogMiner.Lab -c Release -- e2e --dbs 1200 --tps 200 --seconds 40   # latency benchmark (NATS on :4222)
```

**Never point `LOGMINER_IT_CS` or `LOGMINER_LAB_CS` at a server with databases anybody needs, the local instance included.** The integration tests
create, back up, fill and drop databases there (`lm_it_*`), release their log with `sp_repldone`, and some restore, freeze or roll the instance back;
the lab tool works on `tenant_NNNN` databases of whatever instance it is given. Every test that needs SQL Server, and the lab tool, refuses to run
without its variable (since c8093b6; before, they fell back to the local instance, and a run from a plain shell went there). A lab container is
what they are for: SQL Server 2022 with a server certificate `LogMinerTdeCert` (the tests encrypt their databases with it) and `max text repl size` -1.
The backup and restore scenarios restore, freeze and fill databases on that instance.
The whole-server restores also roll that instance's docker container back (`LOGMINER_IT_CONTAINER`, and `LOGMINER_IT_DOCKER` when docker is not
on the path); leave them out with `--filter "Category!=Docker"`.
A lab container in WSL2 reached from Windows at `127.0.0.1` goes through WSL's port forwarding, which answered no more than about 123 to 133
connections at once on the machine these tests ran on (measured; from inside WSL 250 at once were answered). `GapTests`'
`A_transaction_that_is_gone_from_the_block_of_the_position_is_reported` opens up to 200 and then fails at the pre-login: point `LOGMINER_IT_CS` at the
WSL machine's own address through a plain TCP relay there, or run that test from inside WSL.
