# Monitoring logminer: metrics, alerts, runbook

logminer emits metrics; the alerting belongs to the monitoring stack. Both ways out carry the same instruments under the same names: `/metrics`
(Prometheus text, on `HealthPort`) and OTLP (when an endpoint is configured). This page lists every metric, says how to collect them, gives example
alert rules (`infra/monitoring/prometheus-rules.yaml`, and the same rules as a `PrometheusRule` in `infra/k8s/components/monitoring`) and a runbook per
alert. What is *measured* and what is not is at the end.

## Where the metrics come from

* **One meter**, `LogMiner` (its version is the build's), whose instruments read the state of the run when they are collected: nothing is counted on the
  way of a change. The one exception is the histogram of the publish lag, recorded once per acknowledged batch, and only while somebody collects it
  (*measured*: 0.2 ns a batch with nobody listening, 9.3 ns with OpenTelemetry's meter provider, 19.6 ns with `/metrics`' listener).
* **`/metrics`**: Prometheus text (format 0.0.4) of those instruments, through a listener of the service's own; every pod has it, the standby too.
  The names, types, help texts and label sets of what it printed before are unchanged, except the help texts of five counters that said "since this run
  began" (below); some are there in more phases than before (the host's counters from the start, the source's numbers in the standby). New metrics come
  after them.
* **OTLP**: off unless `OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is set. Then the meter `LogMiner` and the runtime's
  `System.Runtime` (`dotnet_gc_*`, `dotnet_process_*`, ...: OTLP only) are exported. Logs and traces are not.
* **The names are the same on both ways**: the OTLP instruments are named as `/metrics` names them (`logminer_events_published_total`, with the unit
  in the name, and the unit set as well). *Measured* with Prometheus 3.16.0's OTLP receiver (its default translation, `UnderscoreEscapingWithSuffixes`)
  and the real service: the 36 `logminer_*` series names it stored from OTLP were exactly the ones it scraped from `/metrics`, histogram buckets
  included. One set of rules serves both.
* **Counters count for the life of the process.** A run starts over inside the process (a lost lease, NATS not there at boot) and counts from zero; the
  counters add what the runs before it counted, and never go back within a run (a database that is dropped or restored takes its own numbers with it;
  the totals stay). The host's counters are there from the process's start, in every phase.
* **The log is reported in every phase**: the standby samples the same statement as the active instance while it waits for the lease (once per
  `HoldCheckIntervalSeconds`), and every run samples it as it starts, so log held is visible while the active instance is gone or stuck, and while a run
  starts over with nothing captured (NATS gone: the runs fail as they start, at most 30 s apart). The source's provider serves it, also between two runs.
* **What only a run has to say** (the streams, the sink, the engine) is there only while the instance is active. On `/metrics` it is gone at once
  when a run ends. Over OTLP the SDK stops sending it, but Prometheus finds the last value for 5 minutes (*measured*: the active-only series' newest OTLP
  sample was 49 s old, and still returned, while the scraped series were gone): the rules check `logminer_active == 1` of the same target before they
  use one.

## Collecting

### Prometheus, scraping `/metrics`

In Kubernetes the pods carry `prometheus.io/scrape`, `prometheus.io/port` and `prometheus.io/path` annotations. With the Prometheus Operator, add the
components to the overlay (`infra/k8s/example/kustomization.yaml` has them commented out):

```yaml
components:
  - ../components/monitoring              # the alert rules as a PrometheusRule
  - ../components/monitoring/podmonitor   # a PodMonitor, if Prometheus does not use the annotations
```

The base needs no CRD of the operator; only an overlay that lists these does. If your Prometheus selects rules or PodMonitors by a label
(`ruleSelector`, `podMonitorSelector`; kube-prometheus-stack: `release: <name>`), add it with a patch. Without the operator, load
`infra/monitoring/prometheus-rules.yaml` as a rule file.

The rules group the two instances of one SQL Server instance by `namespace` (in Kubernetes: one namespace per instance, docs/kubernetes.md) and by
`logminer_server` (OTLP, below). Outside Kubernetes give each instance's targets one of the two as a label:

```yaml
scrape_configs:
  - job_name: logminer
    static_configs:
      - targets: [ 'host-a:8080', 'host-b:8080' ]
        labels: { logminer_server: sql01 }
```

### OTLP

| Variable | Default | |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | the collector's base address, e.g. `http://otel-collector:4318`; `/v1/metrics` is added (http/protobuf). Unset (and the next one too): no export |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | | the whole address for metrics, used as it is given (e.g. Prometheus: `http://prometheus:9090/api/v1/otlp/v1/metrics`) |
| `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL` | `http/protobuf` | or `grpc` (port 4317 by convention). The specification's default; the .NET SDK's own default would be `grpc` |
| `OTEL_EXPORTER_OTLP_HEADERS`, `..._METRICS_HEADERS` | | `key=value,...`, e.g. an API key (**secret**) |
| `OTEL_EXPORTER_OTLP_TIMEOUT`, `..._METRICS_TIMEOUT` | 10000 | milliseconds |
| `OTEL_METRIC_EXPORT_INTERVAL` | 60000 | milliseconds between exports |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | `cumulative` | `delta` for backends that want it |
| `OTEL_SERVICE_NAME` | `logminer` | the resource's `service.name` |
| `OTEL_RESOURCE_ATTRIBUTES` | | more resource attributes, `key=value,...`; they win over the service's own |

The resource has `service.name`, `service.version` (the build), `service.instance.id` (the machine's, in a pod the pod's name) and `logminer.server`
(the `ServerName` setting; on Windows its default, the machine's name). A protocol other than `grpc` or `http/protobuf`, or an endpoint that is not an
http(s) address, stops the service at start with exit code 2.

Into Prometheus directly: start it with `--web.enable-otlp-receiver`, set `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://<prometheus>:9090/api/v1/otlp/v1/metrics`,
and promote the server's name to a label:

```yaml
otlp:
  promote_resource_attributes: [ logminer.server ]   # becomes the label logminer_server
```

`job` is then the service's name and `instance` its instance id. Through an OpenTelemetry Collector, its own Prometheus exporters translate names the same
way by default (not measured here).

## The metrics

All gauges unless the type says otherwise. *Active*: only while the instance captures. *Every phase*: also while it waits as the standby, starts, or
starts over.

### The service

| Name | Type | Unit | What it is | When it moves |
|---|---|---|---|---|
| `logminer_active` | | | 1 while this instance holds the lease and captures | goes to 0 when a run ends (an error, a lost lease, the process stopping) |
| `logminer_standby` | | | 1 while this instance waits for the lease | 1 on the instance that does not hold the lease |
| `logminer_runs_failed_total` | counter | `{run}` | runs that ended with an error and were started again | every "capture stopped (...); starting over" in the log |
| `logminer_events_published_total` | counter | `{event}` | events acknowledged by the destination since the process started | with every acknowledged batch; heartbeats are not events |
| `logminer_gaps_total` | counter | `{gap}` | gaps recorded since the process started (see `logminer.dbo.gaps`) | every recorded gap, also those the engine records itself (a restored database, a destination that lost what it acknowledged) |
| `logminer_publish_lag_max_seconds` | | `s` | the largest publish lag of the databases' newest batches acknowledged in the last 5 minutes (*active*) | below |
| `logminer_publish_lag_seconds` | histogram | `s` | publish lag of every acknowledged batch of changes | from the first batch after somebody collects it; buckets 5 ms to 30 min |

### The streams (databases), *active*

| Name | Type | Unit | What it is | When it moves |
|---|---|---|---|---|
| `logminer_databases` | | `{database}` | captured databases | a database created, dropped, restored, included |
| `logminer_databases_faulted` | | `{database}` | captured databases whose stream has failed and is tried again | a stream that cannot go on (the health line says why); back when its retry works |
| `logminer_databases_not_opened` | | `{database}` | included databases that cannot be opened and are not captured | single user, restoring, offline |
| `logminer_databases_with_untracked_tables` | | `{database}` | captured databases with tables that are not CDC-enabled | a table without CDC (its changes are not captured) |
| `logminer_open_transactions` | | `{transaction}` | transactions read and not yet committed | |
| `logminer_last_published_timestamp_seconds` | | `s` | when the newest event was acknowledged (0: nothing yet; it printed 0001-01-01, -62135596800, before) | with every batch; the newest the process saw |
| `logminer_foreign_releases` | | `{database}` | databases whose log somebody else releases | the hold check (each minute) finds the bookmark released by another |
| `logminer_release_blocked` | | | 1 while no log is released because the destination does not have what it acknowledged | `NO LOG IS RELEASED` in the log |
| `logminer_release_lag_max_seconds` | | `s` | the longest acknowledged and saved log behind a bookmark has waited to be released | below |
| `logminer_lease_acquired_timestamp_seconds` | | `s` | when this instance acquired the lease | every takeover and every run that starts over |

### Heartbeats, *active*, only when they are configured

| Name | Type | Unit | What it is |
|---|---|---|---|
| `logminer_heartbeats_total` | counter | `{heartbeat}` | heartbeats the destination acknowledged since the process started (none of them is an event) |
| `logminer_heartbeat_failures_total` | counter | `{heartbeat}` | heartbeats that failed since the process started (the data is not affected) |
| `logminer_heartbeat_last_success_timestamp_seconds` | | `s` | when the newest heartbeat was acknowledged (0: none yet) |
| `logminer_heartbeat_stale_databases` | | `{database}` | databases without a heartbeat for three intervals: stuck, faulted or not caught up |
| `logminer_heartbeat_action_failures_total` | counter | `{run}` | runs of the heartbeat action query that failed since the process started |

The counters stay in every phase once heartbeats were sent. Their help texts and those of `logminer_events_published_total` and `logminer_gaps_total`
said "since this run began" before; they count for the process now.

### The sink and the doorbell, *active*

| Name | Type | Unit | What it is |
|---|---|---|---|
| `logminer_sink_healthy` | | | 1 while the destination is connected |
| `logminer_sink_pending_messages` | | `{message}` | messages sent and not acknowledged |
| `logminer_doorbell_pushing` | | | 1 while SQL Server pushes log flushes (0: polling, higher latency) |
| `logminer_doorbell_flushes_total` | counter | `{flush}` | pushed log flushes |
| `logminer_doorbell_found_by_audit_total` | counter | `{write}` | log writes the audit found before the push |
| `logminer_early_reads_total` | counter | `{read}` | reads repeated because a pushed block was not on disk yet |

### The log of the SQL Server instance, *every phase*

From one statement of master per `HoldCheckIntervalSeconds` (60), the one the hold check has always run, with more columns:
`sys.databases CROSS APPLY sys.dm_db_log_stats(database_id)` for every online database. Neither enters a database, so a restore is never in their way
(design.md, section 1). Of the *included* databases: CDC enabled, taken by `Databases`/`ExcludeDatabases`, online. Numbers over all of them, never one
value per database; the health line names the worst database of each.

| Name | Unit | What it is |
|---|---|---|
| `logminer_log_replication_held_bytes` | `By` | active log of the included databases whose log waits on REPLICATION, together |
| `logminer_log_replication_held_max_bytes` | `By` | the most active log one included database has while its log waits on REPLICATION |
| `logminer_log_wait_databases{reason}` | `{database}` | included databases by what their log waits on to be truncated: `replication`, `log_backup`, `active_transaction`, `other`, `nothing` (all five always there) |
| `logminer_log_used_max_ratio` | `1` | the largest part of its log files an included database's active log fills |
| `logminer_log_backup_age_max_seconds` | `s` | since the oldest last log backup of an included database in FULL or BULK_LOGGED recovery (since its creation if it never had one); not there without such a database |
| `logminer_log_held_over_limit_max_seconds` | `s` | the longest an included database has held more than `MaxHeldLogMb` of active log waiting on REPLICATION, sampled without a break |

A sample older than three hold check intervals, and two minutes, is not reported (the checks failed meanwhile): better nothing than an old number.

**REPLICATION as such is normal.** The newest captured transaction of every database is held back as its *bookmark* (design.md, section 3, *Gaps*), so
the log of a captured database waits on REPLICATION nearly all the time. What tells is the size and for how long. The bookmark may hold at most
`MaxHeldLogMb` (64): when a caught-up database's log grows beyond that (busy tables that are not captured), the hold check releases the bookmark too,
once a log backup (in SIMPLE: a checkpoint) has cut the log at it. So more than `MaxHeldLogMb` by REPLICATION, for longer than a few log backups, means
the miner is behind, down or blocked, or the bookmark cannot be released yet. A quiet database that has no captured change can keep it longer: on the lab
a quiet database's bookmark kept 3 MB (with `MaxHeldLogMb` 1), with log backups every half second, for the minute that was tried (*measured*; why the hold check did not release it
was not looked into, so how often that happens to quiet tenants is open). The next captured change, or `Heartbeat:ActionQuery`, moves it on.

**Held over the limit** (`logminer_log_held_over_limit_max_seconds`) is an age by sampling: from the first sample that saw a database over the limit, as
long as every sample after it did (so up to one interval late, and a gap between two samples starts it over). It is kept for the process, not the run.

**Release lag** (`logminer_release_lag_max_seconds`): per database, how long the oldest log that is acknowledged, saved and behind the bookmark has
waited for `sp_repldone`. Normally up to two release intervals (`ReleaseIntervalMs`, 10 s): one look makes a position safe, the next releases what lies
behind it (design.md, section 3). It grows while releasing is withheld (`logminer_release_blocked`), while `sp_repldone` fails, or while the release
loop is stuck. Databases published for replication and `ReleaseLog=false` are left out (the miner never releases them). It is measured from when a position
became releasable (the coordinator's clock, which only goes forward); at most 64 positions are remembered one by one, and the lag never comes out
shorter than it is.

**The fullest log** is of the files' size now: a log that may still grow is full only when it cannot (max size, disk). Growth settings are not read:
logminer asks nothing about the databases' logs but the statement above, which is known not to be in the way of a restore.

**The last log backup** is `dm_db_log_stats.log_backup_time`, and a full backup sets it too (*measured*: `BACKUP DATABASE` set it to the full backup's
time). With daily full backups the age stays below a day even if log backups stopped: watch `logminer_log_wait_databases{reason="log_backup"}` and the
size as well, or the backup history (`msdb.dbo.backupset`, `type = 'L'`) with a SQL Server monitoring of its own.

### Publish lag

The time a batch of changes was acknowledged minus the commit time of its newest change: how far behind SQL Server the destination is. The commit time is
SQL Server's clock (logged in the server's zone, converted to UTC), the acknowledgement this host's, so **it includes the clock difference between the SQL
Server host and the pod** (the lab's ran 1.5-2.5 s apart from this host's, design.md section 3). A lag below zero (a server clock ahead of the pod's) counts
as 0. Batches without a commit time (rows of a historical load) do not count. The gauge is the largest lag among the databases' newest batches
acknowledged in the last 5 minutes (a database that published nothing since drops out; 0 when none did); the histogram has every batch.

## The alerts

`infra/monitoring/prometheus-rules.yaml` (plain rule groups) and `infra/k8s/components/monitoring` (a `PrometheusRule` with the same groups). Checked with
promtool 3.16.0: `promtool check rules`, and `promtool test rules infra/monitoring/prometheus-rules.test.yaml` (which alerts fire when, with what labels
and text). `MonitoringRulesTests` also checks that every metric a rule names is one the service reports, and that the two copies are the same.

| Alert | Severity | `for` | Fires when |
|---|---|---|---|
| [LogMinerMetricsAbsent](#logminermetricsabsent) | critical | 5m | no `logminer_active` at all (a dead man's switch) |
| [LogMinerNoActiveInstance](#logminernoactiveinstance) | critical | 3m | neither instance of an SQL Server instance captures |
| [LogMinerNoStandby](#logminernostandby) | warning | 15m | one captures, none waits to take over |
| [LogMinerRunsRestarting](#logminerrunsrestarting) | warning | | more than 3 runs ended with an error in 30 minutes |
| [LogMinerGapRecorded](#logminergaprecorded) | critical | | a gap was recorded in the last hour |
| [LogMinerForeignRelease](#logminerforeignrelease) | critical | 2m | somebody else releases a captured database's log |
| [LogMinerReleaseBlocked](#logminerreleaseblocked) | critical | 5m | no log is released: the destination does not have what it acknowledged |
| [LogMinerReleaseLag](#logminerreleaselag) | warning | 10m | releasable log has waited more than 10 minutes |
| [LogMinerDatabasesFaulted](#logminerdatabasesfaulted) | warning | 10m | a database's stream has failed |
| [LogMinerDatabasesNotOpened](#logminerdatabasesnotopened) | warning | 30m | an included database cannot be opened |
| [LogMinerSinkUnhealthy](#logminersinkunhealthy) | critical | 2m | the destination is not connected |
| [LogMinerPublishLag](#logminerpublishlag) | warning | 10m | changes reach the destination more than 60 s after their commit |
| [LogMinerDoorbellPolling](#logminerdoorbellpolling) | warning | 15m | SQL Server does not push log flushes |
| [LogMinerHeartbeatFailures](#logminerheartbeatfailures) | warning | 15m | heartbeats keep failing |
| [LogMinerHeartbeatsStale](#logminerheartbeatsstale) | warning | 5m | a database sent no heartbeat for three intervals |
| [LogMinerHeartbeatActionFailing](#logminerheartbeatactionfailing) | warning | 15m | the heartbeat action query keeps failing |
| [LogMinerLogHeldTooLong](#logminerlogheldtoolong) | warning | 5m | a database has held more than `MaxHeldLogMb` by REPLICATION for over an hour |
| [LogMinerLogHeldTooLarge](#logminerlogheldtoolarge) | warning | 15m | a database's log holds more than 4 GiB by REPLICATION |
| [LogMinerLogNearlyFull](#logminerlognearlyfull) | warning | 15m | a database's active log fills more than 90 % of its files |
| [LogMinerLogBackupsNotRunning](#logminerlogbackupsnotrunning) | warning | 30m | a FULL-recovery database had no log backup for 6 hours |

How they are built:

* **Per SQL Server instance**, the two logminer instances are grouped `by (namespace, logminer_server)`: whichever of the two labels is there (a missing
  one groups as empty).
* **What only the active instance reports** is taken `and on (job, instance) logminer_active == 1`: a standby's leftover value (over OTLP, for 5 minutes)
  does not count.
* **The log** is reported by both instances and taken with `max`.
* **A counter that is born above zero** fires as well: a gap recorded while an instance takes over is in its first sample, where `increase()` sees
  nothing. `LogMinerGapRecorded` is `increase(logminer_gaps_total[1h]) > 0 or (logminer_gaps_total > 0 unless logminer_gaps_total offset 1h)` (tested).
* **Thresholds to set for your instance**: the log's size (4 GiB), how long it may be held (1 h: a few log backup intervals), the age of the last log
  backup (6 h, and less than the interval of full backups, which set that time too), the publish lag (60 s).
* `absent(logminer_active)` covers a Prometheus that monitors one SQL Server instance's logminer, or all of them at once. For one instance among many,
  add `absent(logminer_active{namespace="logminer-sql01"})` per instance, or compare with what should run (kube-state-metrics' deployments).

## Runbook

Before anything else: **never free a log with `sp_repldone`** (or `sp_repldone @reset = 1`), and never switch CDC off to free it. Both give up what the
miner has not read: at best a recorded gap and a load of the database, at worst changes lost. A log that logminer holds is freed by logminer once it can
release it (design.md, section 3, *A full log*); to give it room meanwhile, `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE`.

### LogMinerMetricsAbsent

No logminer reports metrics. Both pods are down, the scrape or the OTLP export is broken, or this Prometheus never had them. Nothing then says how much
log SQL Server holds for the captured databases: it keeps all of it, by design, until logminer is back.
* `kubectl -n <namespace> get pods`; the last log of a pod that ended (`--previous`): exit code 2 is a setting (the log names it), 4 the self-test, 5 a
  run that did not end.
* Prometheus' targets page; the collector's log for OTLP.
* Meanwhile watch the log of the captured databases with the instance's own monitoring ([When logminer itself is down](#when-logminer-itself-is-down)).

### LogMinerNoActiveInstance

Both instances run and neither captures: each starts over (Retrying), starts (the self-test of a new SQL Server build), or ended.
* `/readyz` of each pod says the phase and why (`Retrying: can not connect uris: ...`, `Starting: lease acquired, starting`).
* The log: `capture stopped (...)` lines say what ended the run; `configuration:` lines a setting.
* The state database (`State:Database`, `logminer`) must be online; the lease is an application lock in it (`SELECT * FROM sys.dm_tran_locks WHERE
  resource_type = 'APPLICATION'`, in that database). A session that holds it without capturing (a suspended process) keeps the other out until it ends.
* Never start an instance with another `ServerName` to get going: it captures under other subjects, positions and a lease of its own.

### LogMinerNoStandby

One instance captures and none waits to take over: a failover would wait for a new pod. Where only one instance runs by design (a Windows service on one
host), drop this alert.
* `kubectl -n <namespace> get pods`: the other pod's events and its last log (exit codes as above), an affinity that finds no second node.

### LogMinerRunsRestarting

Runs end with an error again and again. Each starts over from the saved position (repetitions, nothing lost), but it captures little meanwhile.
* The log's `capture stopped (...)` lines: the lease lost (the state database, the network to SQL Server), the sink failed (NATS), a part of the engine
  stopped.

### LogMinerGapRecorded

A gap was recorded: changes of a database (or a table) may be missing between two positions, and consumers may not have them. The stream went on.
* `SELECT * FROM logminer.dbo.gaps WHERE acknowledged = 0;`: `continuity` and `reason` say what happened: the database was restored or re-created,
  somebody else released the log (a CDC capture job, a Log Reader Agent, `sp_repldone` by hand), CDC was disabled and enabled again on a table, rows were
  moved by `ALTER TABLE ... SWITCH`, the destination lost what it acknowledged.
* With `OnGap=Resync` (the default, `resync = 1`) a historical load was requested: `SELECT * FROM logminer.dbo.snapshot_requests` until `done`.
  Consumers converge with it (docs/nats.md, *Historical loads*). With `Continue`, request one yourself (README, *Historical loads*).
* Find who released the log, if that was the reason ([LogMinerForeignRelease](#logminerforeignrelease)), and stop it.
* Then mark it: `UPDATE logminer.dbo.gaps SET acknowledged = 1 WHERE id = ...`.
* The alert also fires for a counter that has no sample from an hour ago (`unless ... offset 1h`): a new process, or a target Prometheus could not scrape for
  over an hour (or lost the data of). Then the gap it reports may be old: the table above says when (`detected_at`).

### LogMinerForeignRelease

Somebody else releases the log of a captured database. While the miner keeps up nothing is lost; if it falls behind, changes will be lost (a gap is
recorded when that happens). The log names the database (`... Changes will be lost if log is truncated before the miner reads it`).
* A CDC capture job: `EXEC sys.sp_cdc_help_jobs` in the database; drop it with `sys.sp_cdc_drop_job @job_type = N'capture'` (and `cleanup`).
* Transactional replication (`sys.databases.is_published`): its Log Reader Agent owns that log; such a database is not released by the miner at all.
* An Agent job or a script that calls `sp_repldone`.
* Never answer with `sp_repldone` yourself.

### LogMinerReleaseBlocked

`NO LOG IS RELEASED`: the destination does not hold what it acknowledged (its stream was purged or created again, or a NATS host lost power between two
syncs). SQL Server keeps everything since the last release, so the logs grow.
* The log names a database and the problem.
* What the stream *lost* is published again by itself at the next start or reconnect (README, *Missing changes are never silent*). What was *purged or
  deleted* on purpose is not: load the affected databases again, then restart the service.
* `nats stream info LOGMINER`: created recently? Purged?

### LogMinerReleaseLag

Log that is acknowledged and saved has waited much longer than two release intervals to be released. The health line names the database
(`the longest wait for a release: ...`).
* `logminer_release_blocked` (above) withholds every release.
* `sp_repldone failed for <database> (is a CDC capture job or Log Reader Agent running?)` in the log: a release that fails is tried again an interval later.
* The log grows meanwhile; nothing is lost.

### LogMinerDatabasesFaulted

A database's stream has failed for 10 minutes and is tried again; the others go on. SQL Server keeps its log.
* The health line: `faulted: <database>: <fault>`.
* `UndecodableChangeException`: a change whose layout cannot be determined; it and everything behind it waits (design.md, section 8, for how to give
  that part up).
* A transaction larger than `MaxBufferedMb`: raise it (the pod's memory must fit it) and restart.

### LogMinerDatabasesNotOpened

An included database cannot be opened and is not captured: single user, restoring, offline, or not readable. SQL Server keeps its log meanwhile.
* The health line: `<n> database(s) cannot be opened and are NOT captured, e.g. <database>: <reason>`.
* `SELECT name, state_desc, user_access_desc FROM sys.databases`.

### LogMinerSinkUnhealthy

The destination is not connected. The run goes on, sends again when it is back, and the log is kept meanwhile.
* The log's `health: sink error at ...` line.
* NATS: the servers, `nats stream info`, the account and its permissions (docs/kubernetes.md, *Prepare NATS*).

### LogMinerPublishLag

Changes reach the destination more than a minute after their commit.
* After an outage or a takeover the lag is the catch-up and comes down by itself.
* A constant offset is the clocks: compare `SELECT SYSUTCDATETIME()` on the instance with the pod's time.
* A destination that is slow: `logminer_sink_pending_messages`; a database that waits: `health: <database> has been waiting for the destination or the
  server for ...`.

### LogMinerDoorbellPolling

SQL Server does not push log flushes, so the miner polls: p99 latency about 100 ms instead of about 7 ms, more CPU. Nothing is lost.
* The health line: `doorbell POLLING (higher latency and CPU): <why>`.
* The login needs `ALTER ANY EVENT SESSION` and `VIEW SERVER STATE` (README, *Prepare a SQL Server*).

### LogMinerHeartbeatFailures

Heartbeats keep failing. The data is not affected; heartbeats of the other databases go on.
* `health: heartbeats failed ...` names the newest error.
* The stream does not capture the heartbeat subject, rejects a roll-up, or the account may not publish there (docs/nats.md, *Heartbeats*).

### LogMinerHeartbeatsStale

A database sent no heartbeat for three intervals: its stream is stuck, faulted, behind (a long catch-up), or waits for a destination.
* `health: <n> database(s) have sent no heartbeat for ...` names one; `faulted:` lines; [LogMinerDatabasesFaulted](#logminerdatabasesfaulted).

### LogMinerHeartbeatActionFailing

`Heartbeat:ActionQuery` fails in some database: its table is missing there, or the login may not write it.
* `health: the heartbeat action query failed ...` names the database and the error.

### LogMinerLogHeldTooLong

A database has held more than `MaxHeldLogMb` of active log by REPLICATION, without a break, for over an hour. The health line names it
(`over <n> MB for the longest: <database>`). Normally a bookmark that holds that much is released after the next log backup.
* Is the miner behind or down? `logminer_active`, faulted databases, the publish lag, `logminer_sink_healthy`.
* Is release withheld or failing? [LogMinerReleaseBlocked](#logminerreleaseblocked), [LogMinerReleaseLag](#logminerreleaselag).
* A quiet database with no captured change: its bookmark can keep more than `MaxHeldLogMb` for a while (seen on the lab, not looked into); the next captured
  change (or `Heartbeat:ActionQuery`) moves it on.
* In the database: `DBCC OPENTRAN` shows the oldest unreleased replicated transaction; `SELECT log_reuse_wait_desc FROM sys.databases`.
* Never `sp_repldone`, never CDC off ([Runbook](#runbook)).

### LogMinerLogHeldTooLarge

A database's log holds more than 4 GiB by REPLICATION. The same causes as above; the size is what fills a volume.
* The total of all databases: `logminer_log_replication_held_bytes`.
* To give it room before it is released: `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE`.

### LogMinerLogNearlyFull

A database's active log fills more than 90 % of its log files, whoever holds it. A log that may still grow does; a log that cannot is full at 100 %
(error 9002), and writes to that database stop.
* What it waits on: `logminer_log_wait_databases`, and the health line names the database (`the fullest: ...`).
* REPLICATION: the miner or NATS is behind or down: start them; the miner reads and releases on a full log, and the next log backup (SIMPLE: checkpoint)
  frees it (design.md, section 3, *A full log*). LOG_BACKUP: log backups. ACTIVE_TRANSACTION: a long transaction.
* Can it grow? `SELECT name, size, max_size, growth FROM sys.master_files WHERE type = 1 AND database_id = DB_ID(N'...')`, and the disk.

### LogMinerLogBackupsNotRunning

A FULL- or BULK_LOGGED-recovery database has had no log backup (nor a full backup, which sets that time too) for 6 hours: its log is not truncated and
grows, and its wait reason goes to LOG_BACKUP.
* The backup jobs (Veeam, SQL Server Agent, scripts) and their logs; `SELECT database_name, MAX(backup_finish_date) FROM msdb.dbo.backupset WHERE type =
  'L' GROUP BY database_name`.
* The miner goes on releasing; backups never take log it has not released (design.md, section 3, *Backups and restores*).

## When logminer itself is down

Nothing reports log held while no logminer runs: the standby reports it, but not when both are gone. Rely on
[LogMinerMetricsAbsent](#logminermetricsabsent) and [LogMinerNoActiveInstance](#logminernoactiveinstance), and let the instance's own SQL Server monitoring
watch the log of the CDC-enabled databases. The statement logminer runs, which enters no database:

```sql
-- log held by REPLICATION in CDC-enabled databases, the largest first
SELECT d.name, d.log_reuse_wait_desc, s.active_log_size_mb, s.total_log_size_mb, s.log_backup_time
FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.log_reuse_wait = 6
ORDER BY s.active_log_size_mb DESC;
```

As a collector of [sql_exporter](https://github.com/burningalchemist/sql_exporter) (two numbers for the instance; one per database would be 1,200 series):

```yaml
collector_name: mssql_cdc_log_held
metrics:
  - metric_name: mssql_cdc_replication_held_log_max_bytes
    type: gauge
    help: 'The most active log a CDC-enabled database holds while its log waits on REPLICATION.'
    values: [bytes]
    query: |
      SELECT ISNULL(MAX(s.active_log_size_mb), 0) * 1048576 AS bytes
      FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
      WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.log_reuse_wait = 6
  - metric_name: mssql_cdc_replication_held_log_bytes
    type: gauge
    help: 'Active log of the CDC-enabled databases whose log waits on REPLICATION, together.'
    values: [bytes]
    query: |
      SELECT ISNULL(SUM(s.active_log_size_mb), 0) * 1048576 AS bytes
      FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
      WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.log_reuse_wait = 6
```

with an alert such as `mssql_cdc_replication_held_log_max_bytes > 4 * 1024 * 1024 * 1024` for 30 minutes. The same caution applies: REPLICATION is the
normal wait reason of a captured database; alert on the size.

## What is measured, tested, and not

*Measured* (2026-12-06, SQL Server 2022 CU28 on Linux, the lab container; this host):
* OTLP into Prometheus 3.16.0 (`--web.enable-otlp-receiver`, default translation) against `/metrics` scraped by the same Prometheus, from the real
  service: the same 36 `logminer_*` series names; labels `job` and `instance` on both ways, `logminer_server` when promoted, `reason` and `le` where they
  belong; `target_info` carries the resource.
* After a run ended (its lease session killed, NATS stopped), the SDK sent no more points of the active-only series (the newest 49 s old), and Prometheus
  still returned them; the scraped ones were gone. The log series went on through a minute of runs that failed as they started (Retrying, Starting): the
  newest sample 1 s old scraped, 2 s old over OTLP.
* A `/metrics` request with 1,200 streams (a status built anew per read, as the SQL Server source builds it): 0.33 ms on average (p99 1.4 ms), 414 KB
  allocated, of which 0.10 ms and 358 KB are the source's status; an OpenTelemetry collection that reuses a reading of the last second: 0.06 ms.
* The hold check's statement with 72 online user databases on the lab: as it was 381 µs of SQL Server CPU per run, as it is now 452 µs (about 6 µs
  per database; with 1,200 databases that would be about 8 ms per instance and minute: an estimate, not measured).
* The histogram on the way of a batch: 0.2 ns with nobody listening, 9.3 ns with OpenTelemetry's meter provider, 19.6 ns with `/metrics`' listener.
* `dm_db_log_stats.log_backup_time` is set by a full backup as well as by a log backup.

*Tested*: `MetricsTests` (`/metrics` as literal text for fixed states, every instrument through a `MeterListener` with its kind, unit and description,
counters across runs, the histogram), `OtlpTests` (an OTLP/HTTP receiver gets the meter's and the runtime's metrics with the resource; the standard
variables; nothing listens without an endpoint; wrong settings are exit code 2), `MonitoringTests` (the real service on the lab: log held by REPLICATION
in size and age on the active instance and on a standby whose lease is held, released after the takeover; a log backup resets the age; a gap the engine
records itself is counted), `MonitoringRulesTests` and promtool (the rules), `ReleaseLagTests` (the release lag, three mutants caught).

*Not measured or not done*: an OpenTelemetry Collector and its Prometheus exporters (only Prometheus' own OTLP receiver), export over gRPC (only
http/protobuf was sent end to end), the components on a real cluster with the Prometheus Operator (kustomize 5.8.3 builds them), the alerts in
Alertmanager, the container image with the OpenTelemetry packages (not built here), 1,200 databases (the lab has a few), SQL Server on Windows.
