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
| `OTEL_RESOURCE_ATTRIBUTES` | | more resource attributes, `key=value,...`; they win over the service's own, `logminer.server` too |

The resource has `service.name`, `service.version` (the build), `service.instance.id` (the machine's, in a pod the pod's name) and `logminer.server`
(the `ServerName` setting; on Windows its default, the machine's name). Of the variables the metrics use (the metrics' own when they are set, otherwise
the generic ones), a protocol other than `grpc` or `http/protobuf`, or an endpoint that is not an http(s) address, stops the service at start with exit
code 2. A generic variable that the metrics' own override is not checked: it may be meant for other signals of the pod (`http/json`, say).

At start the log says where the metrics go: `metrics over OTLP (http/protobuf) to http://otel-collector:4318/v1/metrics, every 60000 ms` (scheme, host,
port and path: no password of a URL, no header). An export that fails is logged as a warning, at most once a minute with a count of the rest:
`the OTLP export failed (<n> more since the last report): Request to endpoint ... timed out. ...` (the exporter's own message, first line). Exports
never hold up capturing: they run on the meter provider's thread, with their timeout.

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
| `logminer_gaps_total` | counter | `{gap}` | gaps recorded since the process started (see `logminer.dbo.gaps`) | every recorded gap, also those the engine records itself (a restored database, a server that went back, a destination that lost what it acknowledged and cannot have all of it published again: it cannot tell how much, holds nothing of the stream, more than one key per database, or it is another destination). A destination that lost what it acknowledged and gets all of it published again (back to the safe position, or to its newest change while the log still reaches it) is no gap: a critical log line, and the catch-up's [publish lag](#logminerpublishlag) |
| `logminer_publish_lag_max_seconds` | | `s` | the largest publish lag of the databases' newest batches acknowledged in the last 5 minutes (*active*) | below |
| `logminer_publish_lag_seconds` | histogram | `s` | publish lag of every acknowledged batch of changes | from the first batch after somebody collects it; buckets 5 ms to 30 min |

### The streams (databases), *active*

| Name | Type | Unit | What it is | When it moves |
|---|---|---|---|---|
| `logminer_databases` | | `{database}` | captured databases | a database created, dropped, restored, included |
| `logminer_databases_faulted` | | `{database}` | captured databases whose stream has failed and is tried again | a stream that cannot go on (the health line says why); back when its retry works |
| `logminer_databases_not_opened` | | `{database}` | included databases that cannot be opened or taken over and are not captured | single user, restoring, offline; or at its take-over its log or the destination cannot be asked now whether it went back, or how much the destination lost ([runbook](#logminerdatabasesnotopened)) |
| `logminer_databases_not_compared` | | `{database}` | captured databases the destination said nothing comparable of at their take-over: a whole-server restore is noticed for them from the log alone (or, on a destination that removes messages by itself, a loss of the destination's is not noticed) | at each take-over (every start, every database that comes back); `NOT COMPARED` in the log (by name the first five whose receipt could not be checked, and the first five of the rest, each with its reason), and in the health line (below) |
| `logminer_databases_in_availability_group` | | `{database}` | databases logminer captures, should capture (not opened, or not online yet, with CDC enabled) or keeps its state in that are in an availability group at the last check, which logminer does not support yet | checked after the take-over and every five minutes while a run lasts; `<database> is IN AN AVAILABILITY GROUP` in the log, once per database and process. Not there until a check of the run has answered, nor after one that did not (`could not check for availability groups: ...` in the log, once until a check answers; tried again after a minute). No rule ([design.md](design.md#availability-groups-and-failover-cluster-instances)) |
| `logminer_databases_with_untracked_tables` | | `{database}` | captured databases with tables that are not CDC-enabled | a table without CDC (its changes are not captured) |
| `logminer_open_transactions` | | `{transaction}` | transactions read and not yet committed | |
| `logminer_last_published_timestamp_seconds` | | `s` | when the newest event was acknowledged (0: nothing yet; it printed 0001-01-01, -62135596800, before) | with every batch; the newest the process saw |
| `logminer_foreign_releases` | | `{database}` | databases whose log somebody else releases | the hold check (each minute) finds the bookmark released by another |
| `logminer_release_blocked` | | | 1 while the log of some databases is not released: the destination does not have what it acknowledged for them (the others are released; the help text, kept from before, says "no log") | `THE LOG OF <n> DATABASE(S) IS NOT RELEASED, e.g. <database>: <problem>` in the log |
| `logminer_release_lag_max_seconds` | | `s` | the longest a saved position the miner made releasable has waited to be released | below |
| `logminer_lease_acquired_timestamp_seconds` | | `s` | when this instance acquired the lease | every takeover and every run that starts over |
| `logminer_stream_wait_max_seconds` | | `s` | the longest a database's read and publish has not come back: a destination or a server that does not answer (0: none under way) | grows while a destination acknowledges nothing or a read hangs; what the publish lag cannot show |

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
| `logminer_doorbell_pushing` | | | 1 while SQL Server pushes log flushes (0: polling, higher latency); not there with `Signal:Push=false`, which polls on purpose |
| `logminer_doorbell_flushes_total` | counter | `{flush}` | pushed log flushes |
| `logminer_doorbell_found_by_audit_total` | counter | `{write}` | log writes the audit found before the push |
| `logminer_early_reads_total` | counter | `{read}` | reads repeated because a pushed block was not on disk yet |

### Historical loads, *active*

| Name | Type | Unit | What it is |
|---|---|---|---|
| `logminer_load_chunks_read_again_total` | counter | `{chunk}` | chunks of historical loads read again: a transaction committed while the chunk was read brought a row onto a key and took one away, or changed a row whose key is not known |
| `logminer_load_chunks_read_locked_total` | counter | `{chunk}` | chunks of historical loads read under a shared lock on their table after readings discarded in a row: the table's writers waited for that reading |

A chunk is read again where the changes committed while it was read cannot say which rows stay (design.md, *Historical loads*). On a table whose key is
the clustered index that is rare; on a heap, or a table clustered on other columns, every transaction that brings a row onto a key and takes one away
(an insert deleted again, a key changed and changed back, rows renumbered, a `MERGE`) does it. A chunk read again three times in a row is then read
under a shared lock on its table (the first again at once, the second after the retry delay): the load gets on, and the table's writers wait for that
one reading (up to 1 s for the lock, then the reading fails and is tried again after a pause; after enough failures in a row the load fails and says
so). No label per database or table, as for every number here: the log names them, in warnings:
`<database>: historical load <id>: a chunk of <schema.table> is read again, as ...: <n> reading(s) of it discarded in a row, ...` (at most one a
minute per load and table), `... a chunk of <schema.table> is read under a shared lock on the table, as <n> reading(s) of it in a row were
discarded ...` (once per load and table), and `... reading a chunk of <schema.table> [under a shared lock on the table] failed, <n> time(s) in a row:
<error>; it is read again in <s> s ...` (the first failure in a row and every tenth; a reading that cannot get the lock is one). Both counters are
counted for the process, and come with every engine. No alert: a load requested while such a table is busy reads chunks again all the time, which
says nothing wrong; what to look at is a request that stays `running` (below, *LogMinerGapRecorded*): with these counters still and none of these
lines it is slow; with them moving its table is busy and every lock it takes holds the writers up for a moment; with a recent line that a reading
failed it is waiting for the table (under the lock, each attempt holds the writers up for up to 1 s).

### The log of the SQL Server instance, *every phase*

From one statement of master per `HoldCheckIntervalSeconds` (60), the one the hold check has always run, with more columns:
`sys.databases CROSS APPLY sys.dm_db_log_stats(database_id)` for every online CDC-enabled database. Neither enters a database, so a restore is never in
their way (design.md, section 1). Database snapshots are left out: they are online and have no log of their own (no sizes), and one of them anywhere
on the instance made the statement fail for every database before (*tested*). Of the *included* databases: CDC enabled, taken by
`Databases`/`ExcludeDatabases`, online. Numbers over all of them, never one value per database; the health line names the worst database of each: the
active instance's, and while an instance does not capture (standby, starting) its own, at the health interval (`health: log of <n> database(s),
sampled while this instance does not capture: ...`). While the engine captures, its hold check takes the sample; the source samples as well whenever
the hold check has not for an interval (a round of bookmark checks that takes long), so the sample does not go stale.

| Name | Unit | What it is |
|---|---|---|
| `logminer_log_replication_held_bytes` | `By` | active log of the included databases whose log waits on REPLICATION, together |
| `logminer_log_replication_held_max_bytes` | `By` | the most active log one included database has while its log waits on REPLICATION |
| `logminer_log_wait_databases{reason}` | `{database}` | included databases by what their log waits on to be truncated: `replication`, `log_backup`, `active_transaction`, `other`, `nothing` (all five always there) |
| `logminer_log_used_max_ratio` | `1` | the largest part of its log files an included database's active log fills |
| `logminer_log_backup_age_max_seconds` | `s` | since the oldest last log backup of an included database in FULL or BULK_LOGGED recovery (a full backup counts); one that never had a backup does not count; not there without such a database |
| `logminer_log_held_over_limit_max_seconds` | `s` | the longest an included database has held more than `MaxHeldLogMb` of active log waiting on REPLICATION, sampled without a break (below); of this process |
| `logminer_log_held_over_limit_databases` | `{database}` | included databases that hold more than `MaxHeldLogMb` of active log waiting on REPLICATION, as the age counts them; a new process says so from its first sample |

A sample older than three hold check intervals, and two minutes, is not reported (the checks failed meanwhile): better nothing than an old number.
[LogMinerLogNotSampled](#logminerlognotsampled) fires when logminer reports and the log does not.

**REPLICATION as such is normal.** The newest captured transaction of every database is held back as its *bookmark* (design.md, section 3, *Gaps*), so
the log of a captured database waits on REPLICATION nearly all the time. What tells is the size and for how long. The bookmark may hold at most
`MaxHeldLogMb` (64): when a caught-up database's log grows beyond that (busy tables that are not captured), the hold check releases the bookmark too,
once a log backup (in SIMPLE: a checkpoint) has cut the log at it. So more than `MaxHeldLogMb` by REPLICATION, for longer than a few log backups, usually
means the miner is behind, down or blocked, or the bookmark cannot be released yet. Not always the miner: SQL Server names one wait reason only, and while
log backups fail it may still say REPLICATION for a while (design.md, section 3, *Failing log backups*).

One state keeps log until the database's next captured change, by design, and does not end by itself: a database whose CDC tables have had no
captured change since logminer took it on. The miner has acknowledged nothing there, so the hold check has nothing it may release (the review measured
14 MB held for about 100 hold checks in SIMPLE recovery, `MaxHeldLogMb` 1, while other tables were written). The next captured change moves it on:
`Heartbeat:ActionQuery`, a statement that changes a CDC-enabled table in every database once per interval, makes one.

A database that went quiet after a catch-up saved in one checkpoint (after a takeover or a restart) was the second such state (the review measured 3,600
transactions, about 30 MB, held for minutes): the miner made the previous saved position releasable and nothing more. It now makes the transaction
acknowledged before the newest releasable too, so after a catch-up only the newest (the bookmark) stays, which the hold check releases, as before, once
it holds more than `MaxHeldLogMb` (*measured* on the lab: 9.2 MB held before, still 6.6 MB 90 s after the catch-up; now 0.4 MB 12 s after it, below the
limit, so the bookmark's release did not come into it). Only by the process that caught up: what it made releasable is kept in memory, and the release
takes two looks and a save after the catch-up's checkpoint (about 12 s there; longer while release is withheld or fails). A process that ends in that
time (a rollout that replaces the pod which just took over, a crash loop) leaves that log held until the next captured change, as before, and the hold
check's release of the bookmark frees it only where the log begins in the bookmark's VLF (read from the code, not tested). The remedy is the same
captured change.

**Held over the limit** (`logminer_log_held_over_limit_max_seconds`) is an age by sampling: from the first sample that saw a database over the limit, as
long as no three samples in a row miss it (SQL Server names one wait reason, and that of a held log can change for a sample: one or two that miss are no
break). It is up to one interval late. It is kept for the process, not the run, so it starts over when both pods are new (a rollout, a crash loop):
[LogMinerLogHeldTooLong](#logminerlogheldtoolong) does not use it, it takes the hour from Prometheus' history of
`logminer_log_held_over_limit_databases`, which a new process reports from its first sample.

**Release lag** (`logminer_release_lag_max_seconds`): per database, how long a saved position the miner made releasable has waited for `sp_repldone`.
When a newer position is saved, the miner makes the previous one releasable, or the transaction acknowledged before the newest when that is later (the
newest transaction stays as the bookmark); one look makes it safe, the
next releases it (design.md, section 3). Normally that is up to two release intervals (`ReleaseIntervalMs`, 10 s). It grows while releasing is withheld
(`logminer_release_blocked`), while `sp_repldone` fails, or while the release loop is stuck. Databases published for replication and `ReleaseLog=false`
are left out (the miner never releases them). It is measured from when a position became releasable (the coordinator's clock, which only goes forward);
at most 64 positions are remembered one by one, and the lag never comes out shorter than it is. It does **not** count log the miner has not made
releasable: the bookmark's (the newest saved transaction, which only the hold check releases), and the state above. That is the design, not a release
that is withheld or failing, and counting it would keep [LogMinerReleaseLag](#logminerreleaselag) firing for every quiet database (`ReleaseLagTests`
pins this). Its size shows in `logminer_log_replication_held_max_bytes`, and over `MaxHeldLogMb` in the age held over the limit.

**The fullest log** is of the files' size now: a log that may still grow is full only when it cannot (max size, disk). Growth settings are not read:
logminer asks nothing about the databases' logs but the statement above, which is known not to be in the way of a restore.

**The last log backup** is `dm_db_log_stats.log_backup_time`, and a full backup sets it too (*measured*: `BACKUP DATABASE` set it to the full backup's
time), as does a restore (*measured*). With daily full backups the age stays below a day even if log backups stopped: watch
`logminer_log_wait_databases{reason="log_backup"}` and the size as well, or the backup history (`msdb.dbo.backupset`, `type = 'L'`) with a SQL Server
monitoring of its own. A database that never had a backup does not count (`log_backup_time` 1900-01-01): in FULL recovery without a first full backup,
SQL Server truncates its log at checkpoints and no log backup is possible (*measured*: `log_reuse_wait` NOTHING after writes and a checkpoint), so a
tenant created after the night's full backup is not a log backup that stopped; its first full backup gives it an age. `create_date` is not used for this:
a rename sets it (*measured*).

### Publish lag

The time a batch of changes was acknowledged minus the commit time of its newest change: how far behind SQL Server the destination is. The commit time is
SQL Server's clock (logged in the server's zone, converted to UTC), the acknowledgement this host's, so **it includes the clock difference between the SQL
Server host and the pod** (the lab's ran 1.5-2.5 s apart from this host's, design.md section 3). A lag below zero (a server clock ahead of the pod's) counts
as 0. Batches without a commit time (rows of a historical load) do not count. The gauge is the largest lag among the databases' newest batches
acknowledged in the last 5 minutes (a database that published nothing since drops out; 0 when none did); the histogram has every batch.

So neither can show a stall: while the destination acknowledges nothing, the gauge reads the last small value, then 0, and the histogram records nothing;
[LogMinerPublishLag](#logminerpublishlag) fires only in the catch-up after it. What waits shows in `logminer_stream_wait_max_seconds`
([LogMinerStreamStalled](#logminerstreamstalled)).

## The alerts

`infra/monitoring/prometheus-rules.yaml` (plain rule groups) and `infra/k8s/components/monitoring` (a `PrometheusRule` with the same groups). Checked with
promtool 3.16.0: `promtool check rules`, and `promtool test rules infra/monitoring/prometheus-rules.test.yaml` (which alerts fire when, with what labels
and text). `MonitoringRulesTests` also checks that every metric a rule names is one the service reports, and that the two copies are the same.

| Alert | Severity | `for` | Fires when |
|---|---|---|---|
| [LogMinerMetricsAbsent](#logminermetricsabsent) | critical | 5m | no `logminer_active` at all (a dead man's switch), or none from an SQL Server instance whose logminer reported within the last day |
| [LogMinerNoActiveInstance](#logminernoactiveinstance) | critical | 3m | neither instance of an SQL Server instance captures: now, or at no sample of the last 10 minutes (a crash loop) |
| [LogMinerNoStandby](#logminernostandby) | warning | 15m | one captures, none waits to take over |
| [LogMinerRunsRestarting](#logminerrunsrestarting) | warning | | more than 3 runs ended with an error in 30 minutes |
| [LogMinerGapRecorded](#logminergaprecorded) | critical | | a gap was recorded in the last hour |
| [LogMinerForeignRelease](#logminerforeignrelease) | critical | 2m | somebody else releases a captured database's log |
| [LogMinerReleaseBlocked](#logminerreleaseblocked) | critical | 5m | the log of some databases is not released: the destination does not have what it acknowledged |
| [LogMinerReleaseLag](#logminerreleaselag) | warning | 10m | a position the miner made releasable has waited more than 10 minutes |
| [LogMinerDatabasesFaulted](#logminerdatabasesfaulted) | warning | 10m | a database's stream has failed |
| [LogMinerDatabasesNotOpened](#logminerdatabasesnotopened) | warning | 30m | an included database cannot be opened or taken over |
| [LogMinerSinkUnhealthy](#logminersinkunhealthy) | critical | 2m | the destination is not connected |
| [LogMinerPublishLag](#logminerpublishlag) | warning | 10m | changes reach the destination more than 60 s after their commit |
| [LogMinerStreamStalled](#logminerstreamstalled) | warning | 5m | a database's read and publish has not come back for 5 minutes |
| [LogMinerDoorbellPolling](#logminerdoorbellpolling) | warning | 15m | SQL Server does not push log flushes (push being on) |
| [LogMinerHeartbeatFailures](#logminerheartbeatfailures) | warning | 15m | heartbeats keep failing |
| [LogMinerHeartbeatsStale](#logminerheartbeatsstale) | warning | 5m | a database sent no heartbeat for three intervals |
| [LogMinerHeartbeatActionFailing](#logminerheartbeatactionfailing) | warning | 15m | the heartbeat action query keeps failing |
| [LogMinerLogHeldTooLong](#logminerlogheldtoolong) | warning | 5m | at every sample of the last hour, some database held more than `MaxHeldLogMb` by REPLICATION |
| [LogMinerLogHeldTooLarge](#logminerlogheldtoolarge) | warning | 15m | a database's log holds more than 4 GiB by REPLICATION |
| [LogMinerLogNearlyFull](#logminerlognearlyfull) | warning | 15m | a database's active log fills more than 90 % of its files |
| [LogMinerLogBackupsNotRunning](#logminerlogbackupsnotrunning) | warning | 30m | a FULL-recovery database that had a backup had no log backup for 6 hours |
| [LogMinerLogNotSampled](#logminerlognotsampled) | warning | 10m | logminer reports, the log does not: no alert on the log can fire |

How they are built:

* **Per SQL Server instance**, the two logminer instances are grouped `by (namespace, logminer_server)`: whichever of the two labels is there (a missing
  one groups as empty).
* **What only the active instance reports** is taken `and on (job, instance) logminer_active == 1`: a standby's leftover value (over OTLP, for 5 minutes)
  does not count.
* **The log** is reported by both instances and taken with `max`.
* **Processes that live a few seconds** (both pods crash-looping, exit code 4 or 5) leave no 3 minutes of samples at any instant, and between two of them
  there is no sample at all. `LogMinerNoActiveInstance` therefore also looks over 10 minutes (`max_over_time(logminer_active[10m]) == 0`); the instant look
  stays, so a run that ends is reported 3 minutes after the first 0, not 10 (both tested).
* **One instance gone among several**: the rules are the same in every namespace, so a plain `absent(logminer_active)` is answered by any other
  instance's logminer. `LogMinerMetricsAbsent` also remembers, for a day (`present_over_time(logminer_active[1d])`), every `(namespace,
  logminer_server)` that reported, and fires for one that has reported nothing for 5 minutes (tested). The plain `absent()` fires only when nothing
  reported within the day either, so one instance gone is one alert, by its labels. An instance taken away on purpose alerts until it has been gone for a
  day: silence it.
* **How long the log is held** comes from Prometheus' history, not from the age a process reports (that starts over when both pods are new):
  `LogMinerLogHeldTooLong` wants `logminer_log_held_over_limit_databases` above 0 at every sample of the last hour, with a sample in its first 10 minutes
  (a younger series does not count yet). Minutes without a sample are no break: a rollout, both pods restarting every 20 minutes, and processes that
  live for one scrape at a time all fire it (tested). It says *some* database at every sample, not necessarily the same one.
* **A counter that is born above zero** fires as well: a gap recorded while an instance takes over is in its first sample, where `increase()` sees
  nothing. `LogMinerGapRecorded` is `increase(logminer_gaps_total[1h]) > 0 or (logminer_gaps_total > 0 unless present_over_time(logminer_gaps_total[1h]
  offset 1h))`: a series with samples in the hour before the last is not new, also after a hole in the samples (a Prometheus restart; with an instant an
  hour ago a hole of 5 minutes was enough to page for an old gap). Tested.
* **No alert on `logminer_databases_not_compared`.** At every take-over the miner compares each database's position with what the destination holds of
  its stream (design.md, section 3, *Backups and restores*). A database it could not compare (the destination cannot tell: a sink without the member, a
  template whose subjects several databases share, a look back past more than 100,000 messages; or it holds no change of the stream any more although it
  acknowledged some, as a stream with a `MaxAge` does of every database quiet for longer) is still compared with its log: a position beyond the end of
  the log, or not of the log, is noticed; a position that went back with the server is not. That is a state of the setup, not an event: with a `MaxAge`
  it is above 0 for good, and an operator can do nothing about it at 3 a.m. So no rule; the gauge is for a dashboard, and the health line says
  `<n> database(s) were not compared with the destination at their take-over, e.g. <database>`. It also counts a database whose receipt's message a
  JetStream stream that removes messages by itself (not supported: an error at every start and in every health line) no longer holds: whether the stream
  lost what it acknowledged cannot be told for it ([nats.md](nats.md#stream-and-subjects)). A whole-server restore that is noticed fires
  `LogMinerGapRecorded`. A database the destination holds nothing of is counted only when its position keeps a receipt (it says that something was
  acknowledged): with `AckOn=Spooled` positions get none of their own (at most they keep one an earlier `Delivered` run saved), so there the gauge does not show the databases a `MaxAge` emptied, and a restore to a backup
  older than their last changes is not noticed for them either (found by a review).
* **Thresholds to set for your instance**: the log's size (4 GiB), how long it may be held (1 h: a few log backup intervals), the age of the last log
  backup (6 h, and less than the interval of full backups, which set that time too), the publish lag (60 s), the heartbeat rules' windows (longer than
  `Heartbeat:IntervalSeconds`: a database tries one heartbeat per interval, and a window without one cannot see it fail).

## Runbook

Before anything else: **never free a log with `sp_repldone`** (or `sp_repldone @reset = 1`), and never switch CDC off to free it. Both give up what the
miner has not read: at best a recorded gap and a load of the database, at worst changes lost. A log that logminer holds is freed by logminer once it can
release it (design.md, section 3, *A full log*); to give it room meanwhile, `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE`.

### LogMinerMetricsAbsent

No logminer reports metrics: none at all (no labels), or none of an SQL Server instance whose logminer reported within the last day (the alert names
its namespace or server). Both of its pods are down (scaled to 0, an image that cannot be pulled, a Secret that is gone), the scrape or the OTLP export
is broken, or this Prometheus never had them. Nothing then says how much log SQL Server holds for the captured databases: it keeps all of it, by design,
until logminer is back.
* `kubectl -n <namespace> get pods`; the last log of a pod that ended (`--previous`): exit code 2 is a setting (the log names it), 4 the self-test, 5 a
  run that did not end.
* Prometheus' targets page; the collector's log for OTLP, and logminer's own (`the OTLP export failed ...`).
* An instance taken away on purpose fires this until it has been gone for a day: silence it.
* Meanwhile watch the log of the captured databases with the instance's own monitoring ([When logminer itself is down](#when-logminer-itself-is-down)).

### LogMinerNoActiveInstance

Neither instance captures: each starts over (Retrying), starts (the self-test of a new SQL Server build), or ends again and again (both pods in
`CrashLoopBackOff`: the alert sees that too, over 10 minutes, although such processes report for a few seconds at a time).
* `kubectl -n <namespace> get pods`; a pod that restarts: its last log (`--previous`), exit code 4 the self-test (`self-test FAILED`), 5 a run that did not
  end.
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
* `SQL Server started again since this run began (...): it may have come back from older disks`, or `the log ends at ..., before ... which was read
  earlier: the database was put back to an earlier state` (error 50004 of the reader): the run ends **on purpose**, so that the next one compares every
  database with the destination before anything is read or sent (a whole-server restore takes SQL Server back without a RESTORE, design.md section 3).
  After an ordinary restart of SQL Server that is one run, and the runs that fail to start while it is down or recovering come on top, each counted in
  `logminer_runs_failed_total` (*measured* with the service by a review's probe: a kill and an immediate start, 3 runs: the lease lost, then two that
  could not connect during recovery; a clean shutdown with about 20 s down, 5; later restarts in the same half hour 1 each, the retry delay having grown
  to 8-30 s). So one restart with some downtime fires this alert (more than 3 in 30 minutes), and it clears by itself; no change was lost or detected
  in any of them. The next run notices nothing (*tested*, `WholeServerRestoreTests`); after a restore it records a gap for each database that went back
  ([LogMinerGapRecorded](#logminergaprecorded)). Again and again: SQL Server restarting again and again, which its own log shows.
* The rule counts whole runs, `floor(increase(logminer_runs_failed_total[30m])) > 3`. `increase()` extrapolates to the edges of its window by up to a
  scrape interval, so with scrapes every minute 3 runs read as 3.05 to 3.1, and the rule without `floor` fired on 3 (found by the rules' tests: the
  counter of a process that had failed runs before; 3.05 for a counter at 0, evaluated between two scrapes, *measured* with promtool). In a process
  younger than a few scrapes the extrapolation is larger: 3 runs in its first 2 minutes read as 4.25 (*measured* with promtool), and that still fires.

### LogMinerGapRecorded

A gap was recorded: changes of a database (or a table) may be missing between two positions, and consumers may not have them. The stream went on.
* `SELECT * FROM logminer.dbo.gaps WHERE acknowledged = 0;`: `continuity` and `reason` say what happened: the database was restored or re-created,
  somebody else released the log (a CDC capture job, a Log Reader Agent, `sp_repldone` by hand), CDC was disabled and enabled again on a table, rows were
  moved by `ALTER TABLE ... SWITCH`, the destination lost what it acknowledged, **the database was put back to an earlier state without a restore**.
* That last one (`continuity` `Broken`, the reason names the old and the new identity, `<incarnation>~<n>.<tag>`): a whole-server restore (a VM restore,
  Instant Recovery, a snapshot of the disks put back), or a position kept elsewhere that is beyond the end of the database's log. The database goes on as
  a new generation of its stream, from where its log begins: consumers see a new `source.incarnation` on the same subjects, its heartbeats under it too,
  and a load ([nats.md](nats.md#when-changes-may-be-missing)). Every database that went back has a gap of its own; they all come at the next start. If
  nobody restored the server, find out who put its disks back.
* With `OnGap=Resync` (the default, `resync = 1`) a historical load was requested: `SELECT * FROM logminer.dbo.snapshot_requests` until `done`.
  Consumers converge with it (docs/nats.md, *Historical loads*). With `Continue`, request one yourself (README, *Historical loads*). A request
  that stays `running` with `rows_emitted` standing still: a load reads one table of a database at a time, so one table holds the rest. If
  `logminer_load_chunks_read_again_total` moves and the log says `a chunk of <table> is read again`, transactions on that table keep making its
  chunks be read again: each such chunk is read under the table's lock after three tries ([Historical loads](#historical-loads-active)), so the load
  gets on; a reading that cannot get the lock fails and is tried again, and after enough failures in a row the table's load fails, the request ends
  `partial` (`failed` when it was the request's only table) and the log says which table (request it again when the table is quieter).
* Find who released the log, if that was the reason ([LogMinerForeignRelease](#logminerforeignrelease)), and stop it.
* Then mark it: `UPDATE logminer.dbo.gaps SET acknowledged = 1 WHERE id = ...`.
* The alert also fires for a counter with no sample in the hour before the last (`unless present_over_time(...[1h] offset 1h)`): a new process, or a
  target Prometheus could not scrape for over an hour (or lost the data of). Then the gap it reports may be old: the table above says when (`detected_at`).
* Not seen by the alert: a process restarted in place under the same `instance` label (a container restarted in its pod, a Windows service) that records
  a gap before its first scrape, when its count before the restart was as high (1, then 1 again: no increase, no reset). Nor a gap recorded by a process
  that ends before it is scraped again (killed, evicted, redeployed) while the other instance takes over: the stream is on its new generation, so the
  survivor records nothing, and no counter has the gap (*measured* by a review's probe: a whole-server restore noticed, the instance killed at once and
  1.5 s later; the survivor's `logminer_gaps_total` was 2 and 0, its own gaps of tables, and the table held the `Broken` gap). The gap is in the table and
  the log (critical) all the same; a SQL Server monitoring can watch `SELECT COUNT(*) FROM logminer.dbo.gaps WHERE acknowledged = 0`.

### LogMinerForeignRelease

Somebody else releases the log of a captured database. While the miner keeps up nothing is lost; if it falls behind, changes will be lost (a gap is
recorded when that happens). The log names the database (`... Changes will be lost if log is truncated before the miner reads it`).
* A CDC capture job: `EXEC sys.sp_cdc_help_jobs` in the database; drop it with `sys.sp_cdc_drop_job @job_type = N'capture'` (and `cleanup`).
* Transactional replication (`sys.databases.is_published`): its Log Reader Agent owns that log; such a database is not released by the miner at all.
* An Agent job or a script that calls `sp_repldone`.
* Never answer with `sp_repldone` yourself.

### LogMinerReleaseBlocked

The log of some databases is not released: the destination does not hold what it acknowledged for them (its stream was purged or created again, or a
NATS host lost power between two syncs). SQL Server keeps everything of theirs since the last release, so their logs grow; the other databases are
released as before.
* The log names a database and the problem: `THE LOG OF <n> DATABASE(S) IS NOT RELEASED, e.g. <database>: <problem>`, and the health line
  `health: no log is released: <n> database(s), e.g. <database>: <problem>`.
* What the stream *lost* is published again by itself at the next start or reconnect (README, *Missing changes are never silent*). What was *purged or
  deleted* on purpose is not: load the affected databases again, then restart the service.
* `nats stream info LOGMINER`: created recently? Purged?

### LogMinerReleaseLag

A saved position the miner made releasable has waited much longer than two release intervals to be released. The active instance's health line names
the database (`the longest wait for a release: ...`).
* [LogMinerReleaseBlocked](#logminerreleaseblocked) (above): the release of the databases the audit found a problem with is withheld.
* `sp_repldone failed for <database> (is a CDC capture job or Log Reader Agent running?)` in the log: a release that fails is tried again an interval later.
* The log grows meanwhile; nothing is lost.
* The bookmark's log (the newest saved transaction of a quiet database) is not counted here: only the hold check releases it, by design
  ([Release lag](#the-log-of-the-sql-server-instance-every-phase)).

### LogMinerDatabasesFaulted

A database's stream has failed for 10 minutes and is tried again; the others go on. SQL Server keeps its log.
* The health line: `faulted: <database>: <fault>`.
* `UndecodableChangeException`: a change whose layout cannot be determined; it and everything behind it waits (design.md, section 8, for how to give
  that part up).
* A transaction larger than `MaxBufferedMb`: raise it (the pod's memory must fit it) and restart.

### LogMinerDatabasesNotOpened

An included database cannot be opened or taken over and is not captured. SQL Server keeps its log meanwhile, and the database is tried again.
* The health line: `<n> database(s) cannot be opened or taken over and are NOT captured, e.g. <database>: <reason>`, and an error in the log when it
  was held back, with the same reason.
* Single user, restoring, offline, or not readable: `SELECT name, state_desc, user_access_desc FROM sys.databases`.
* At its take-over the miner asks its log and the destination whether the server went back to an earlier state, and, when the destination does not
  have what it acknowledged, how much it lost (design.md, section 3, *Backups and restores*). A database whose log or destination cannot be asked now
  is not started (`it cannot be told whether it went back`, `the destination cannot be asked now what it holds of the stream`, `how much it lost cannot be
  asked now`): on JetStream a stream that does not answer within a minute, or the permissions its look further back needs
  (`$JS.API.CONSUMER.CREATE`, `CONSUMER.MSG.NEXT` and `CONSUMER.DELETE` on the stream, [kubernetes.md](kubernetes.md), *Prepare NATS*; an ordinary
  start needs only `STREAM.MSG.GET`, so a missing one shows after the first crash or failed run); on SQL Server a log that cannot be read (the
  login's rights, the database's state). It clears once the destination or the log answers.

### LogMinerSinkUnhealthy

The destination is not connected. The run goes on, sends again when it is back, and the log is kept meanwhile.
* The log's `health: sink error at ...` line.
* NATS: the servers, `nats stream info`, the account and its permissions (docs/kubernetes.md, *Prepare NATS*).

### LogMinerPublishLag

Changes reach the destination more than a minute after their commit.
* After an outage or a takeover the lag is the catch-up and comes down by itself. So after a destination that lost what it acknowledged (restored from a
  backup, a standby promoted without the newest commits): its streams go back to what it still holds and publish again, which the log says, critical
  (`does not have what it acknowledged; publishing again from ...`). That is no gap when all of it can be published again, and consumers see changes
  again that they had (they pass over what is at or below their mark).
* A constant offset is the clocks: compare `SELECT SYSUTCDATETIME()` on the instance with the pod's time.
* A destination that is slow: `logminer_sink_pending_messages`; a database that waits: `health: <database> has been waiting for the destination or the
  server for ...`.
* This alert cannot fire *while* the destination acknowledges nothing (the lag is of acknowledged batches, and a database that published nothing for 5
  minutes drops out): that is [LogMinerStreamStalled](#logminerstreamstalled), [LogMinerSinkUnhealthy](#logminersinkunhealthy) and, with heartbeats on,
  [LogMinerHeartbeatsStale](#logminerheartbeatsstale).

### LogMinerStreamStalled

A database's read and publish has not come back for more than 5 minutes: the destination does not acknowledge, or the server does not answer the read.
Its log is kept meanwhile; nothing is lost. With NATS JetStream a connection whose acknowledgements stop is broken after `AckTimeoutSeconds` (then
[LogMinerSinkUnhealthy](#logminersinkunhealthy) fires and the stream is retried), so this is mostly a sink without such a timeout, or a read that hangs.
* The health line names the database: `health: <database> has been waiting for the destination or the server for <n> s`.
* The destination: its own state and log (a stream at its storage limit with `discard: new`, no leader); `logminer_sink_pending_messages`.
* The server: a blocked read (`sys.dm_exec_requests` of the login `logminer`, its `wait_type`).

### LogMinerDoorbellPolling

SQL Server does not push log flushes although push is on, so the miner polls: p99 latency about 100 ms instead of about 7 ms, more CPU. Nothing is lost.
* The health line: `doorbell POLLING (higher latency and CPU): <why>`.
* The login needs `ALTER ANY EVENT SESSION` and `VIEW SERVER STATE` (README, *Prepare a SQL Server*).
* An instance that polls on purpose (`LogMiner__Signal__Push=false`) does not report `logminer_doorbell_pushing`, so this alert does not fire for it.

### LogMinerHeartbeatFailures

Heartbeats keep failing. The data is not affected; heartbeats of the other databases go on.
* `health: heartbeats failed ...` names the newest error.
* The stream does not capture the heartbeat subject, rejects a roll-up, or the account may not publish there (docs/nats.md, *Heartbeats*).
* The rule's window (10 minutes) must be longer than `Heartbeat:IntervalSeconds`: a database tries one heartbeat per interval, and in a window without
  one nothing can fail. With a longer interval, widen it; failing heartbeats also make databases stale ([LogMinerHeartbeatsStale](#logminerheartbeatsstale)).

### LogMinerHeartbeatsStale

A database sent no heartbeat for three intervals: its stream is stuck, faulted, behind (a long catch-up), or waits for a destination.
* `health: <n> database(s) have sent no heartbeat for ...` names one; `faulted:` lines; [LogMinerDatabasesFaulted](#logminerdatabasesfaulted).

### LogMinerHeartbeatActionFailing

`Heartbeat:ActionQuery` fails in some database: its table is missing there, or the login may not write it.
* `health: the heartbeat action query failed ...` names the database and the error.
* The rule's window (15 minutes) must be longer than `Heartbeat:IntervalSeconds`: the query runs once per interval. Nothing else notices it failing.

### LogMinerLogHeldTooLong

At every sample of the last hour, some database held more than `MaxHeldLogMb` of active log by REPLICATION (from Prometheus' history: a restart of both
pods does not start it over, as it does the age a process reports). Normally a bookmark that holds that much is released after the next log backup.
* Which database: the health line names it (`over <n> MB for the longest: <database>`), the active instance's, or a standby's own while it waits. The
  statement in [When logminer itself is down](#when-logminer-itself-is-down) lists them by size from anywhere.
* Is the miner behind or down? `logminer_active`, faulted databases, the publish lag, `logminer_stream_wait_max_seconds`, `logminer_sink_healthy`.
* Is release withheld or failing? [LogMinerReleaseBlocked](#logminerreleaseblocked), [LogMinerReleaseLag](#logminerreleaselag).
* Do log backups fail? SQL Server names one wait reason, and while log backups fail it may still say REPLICATION: `logminer_log_wait_databases{reason="log_backup"}`,
  `logminer_log_backup_age_max_seconds`, the backup jobs ([LogMinerLogBackupsNotRunning](#logminerlogbackupsnotrunning)).
* A database whose CDC tables had no captured change since logminer took it on, or one that went quiet after a catch-up whose process ended within
  seconds of it (a rollout, a crash loop): this does not end by itself ([REPLICATION as such is normal](#the-log-of-the-sql-server-instance-every-phase)).
  The remedy is a captured change: `Heartbeat:ActionQuery`, a statement that changes a CDC-enabled table in every database once per interval.
* In the database: `DBCC OPENTRAN` shows the oldest unreleased replicated transaction; `SELECT log_reuse_wait_desc FROM sys.databases`.
* Never `sp_repldone`, never CDC off ([Runbook](#runbook)).

### LogMinerLogHeldTooLarge

A database's log holds more than 4 GiB by REPLICATION. The same causes as above (log backups that fail among them); the size is what fills a volume.
* The total of all databases: `logminer_log_replication_held_bytes`. Which database: the health line (`the most <n> MB in <database>`), or the
  statement in [When logminer itself is down](#when-logminer-itself-is-down).
* To give it room before it is released: `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE`.

### LogMinerLogNearlyFull

A database's active log fills more than 90 % of its log files, whoever holds it. A log that may still grow does; a log that cannot is full at 100 %
(error 9002), and writes to that database stop.
* What it waits on: `logminer_log_wait_databases`, and the health line names the database (`the fullest: ...`; the active instance's, or a standby's
  own).
* REPLICATION: the miner or NATS is behind or down: start them; the miner reads and releases on a full log, and the next log backup (SIMPLE: checkpoint)
  frees it (design.md, section 3, *A full log*). LOG_BACKUP: log backups. ACTIVE_TRANSACTION: a long transaction.
* Can it grow? `SELECT name, size, max_size, growth FROM sys.master_files WHERE type = 1 AND database_id = DB_ID(N'...')`, and the disk.

### LogMinerLogBackupsNotRunning

A FULL- or BULK_LOGGED-recovery database has had no log backup (nor a full backup, which sets that time too) for 6 hours: its log is not truncated and
grows, and its wait reason goes to LOG_BACKUP. A database that never had a backup does not count: until its first full backup SQL Server truncates its
log at checkpoints.
* The backup jobs (Veeam, SQL Server Agent, scripts) and their logs; `SELECT database_name, MAX(backup_finish_date) FROM msdb.dbo.backupset WHERE type =
  'L' GROUP BY database_name`. The health line names the database (`the oldest log backup: ...`).
* The miner goes on releasing; backups never take log it has not released (design.md, section 3, *Backups and restores*).

### LogMinerLogNotSampled

logminer reports metrics, but no sample of the log: the one statement (per `HoldCheckIntervalSeconds`, `sys.databases CROSS APPLY sys.dm_db_log_stats`)
fails or does not come back within its 60 s, for longer than a sample is kept (three hold check intervals, two minutes at least) and then the alert's 10
minutes. Meanwhile every alert on the log is silent: a firing one resolves.
* The log says why: `checking the held log failed` (the active instance's hold check, which also releases bookmarks that hold too much: it does not run
  either) or `the log of the databases cannot be sampled` (the source's own sampler: a standby, a run that starts, or the active instance filling in).
* The login's `VIEW SERVER STATE`; a database that makes `sys.dm_db_log_stats` fail; a server so slow (a full log disk) that the statement times out.
* Meanwhile watch the log with the instance's own monitoring ([When logminer itself is down](#when-logminer-itself-is-down)).
* For a source that reports no log (a plugin source), drop this alert.

## When logminer itself is down

Nothing reports log held while no logminer runs: the standby reports it, but not when both are gone. Rely on
[LogMinerMetricsAbsent](#logminermetricsabsent) and [LogMinerNoActiveInstance](#logminernoactiveinstance), and let the instance's own SQL Server monitoring
watch the log of the CDC-enabled databases. The statement logminer runs, which enters no database:

```sql
-- log held by REPLICATION in CDC-enabled databases, the largest first
SELECT d.name, d.log_reuse_wait_desc, s.active_log_size_mb, s.total_log_size_mb, s.log_backup_time
FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.source_database_id IS NULL AND d.log_reuse_wait = 6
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
      WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.source_database_id IS NULL AND d.log_reuse_wait = 6
  - metric_name: mssql_cdc_replication_held_log_bytes
    type: gauge
    help: 'Active log of the CDC-enabled databases whose log waits on REPLICATION, together.'
    values: [bytes]
    query: |
      SELECT ISNULL(SUM(s.active_log_size_mb), 0) * 1048576 AS bytes
      FROM sys.databases d CROSS APPLY sys.dm_db_log_stats(d.database_id) s
      WHERE d.state = 0 AND d.is_cdc_enabled = 1 AND d.source_database_id IS NULL AND d.log_reuse_wait = 6
```

with an alert such as `mssql_cdc_replication_held_log_max_bytes > 4 * 1024 * 1024 * 1024` for 30 minutes. The same caution applies: REPLICATION is the
normal wait reason of a captured database; alert on the size.

## What is measured, tested, and not

*Measured* (2026-12-06, SQL Server 2022 CU28 on Linux, the lab container; this host):
* OTLP into Prometheus 3.16.0 (`--web.enable-otlp-receiver`, default translation) against `/metrics` scraped by the same Prometheus, from the real
  service: the same 36 `logminer_*` series names; labels `job` and `instance` on both ways, `logminer_server` when promoted, `reason` and `le` where they
  belong; `target_info` carries the resource. (Four gauges came after that measurement, `logminer_log_held_over_limit_databases`,
  `logminer_stream_wait_max_seconds`, `logminer_databases_not_compared` and `logminer_databases_in_availability_group`, named by the same code; not
  measured again.)
* After a run ended (its lease session killed, NATS stopped), the SDK sent no more points of the active-only series (the newest 49 s old), and Prometheus
  still returned them; the scraped ones were gone. The log series went on through a minute of runs that failed as they started (Retrying, Starting): the
  newest sample 1 s old scraped, 2 s old over OTLP.
* A `/metrics` request with 1,200 streams (a status built anew per read, as the SQL Server source builds it): 0.33 ms on average (p99 1.4 ms), 414 KB
  allocated, of which 0.10 ms and 358 KB are the source's status; an OpenTelemetry collection that reuses a reading of the last second: 0.06 ms.
* The hold check's statement with 72 online user databases on the lab: as it was 381 µs of SQL Server CPU per run, as it is now 452 µs (about 6 µs
  per database; with 1,200 databases that would be about 8 ms per instance and minute: an estimate, not measured).
* The histogram on the way of a batch: 0.2 ns with nobody listening, 9.3 ns with OpenTelemetry's meter provider, 19.6 ns with `/metrics`' listener.
* `dm_db_log_stats.log_backup_time` is set by a full backup as well as by a log backup, and by a restore. A database in FULL recovery that never had a
  backup has `1900-01-01` there, and its log waited on NOTHING after writes and a checkpoint (auto-truncate); after a full backup it waited on
  LOG_BACKUP. A rename sets `sys.databases.create_date`.
* A database snapshot is online and has no log sizes in `dm_db_log_stats` (NULL); a snapshot of a CDC-enabled database says `is_cdc_enabled = 1`.

*Tested*: `MetricsTests` (`/metrics` as literal text for fixed states, every instrument through a `MeterListener` with its kind, unit and description,
counters across runs, the histogram, no doorbell gauge with push off by setting), `OtlpTests` (an OTLP/HTTP receiver gets the meter's and the runtime's
metrics with the resource; the standard variables, `OTEL_RESOURCE_ATTRIBUTES` winning for `logminer.server` too; nothing listens without an endpoint;
wrong settings of the variables used are exit code 2, generic ones the metrics do not use are not checked; where the metrics go and a failing export are
in the log), `MonitoringTests` (the real service on the lab: log held by REPLICATION in size and age on the active instance and on a standby whose lease
is held, the standby naming the database in its own log, released after the takeover; a log backup resets the age; a gap the engine records itself is
counted, and so is the gap of a database whose position is beyond the end of its log (a server that went back), whose new generation goes on; no doorbell
gauge with push off; the log of a database that went quiet after a catch-up saved in one checkpoint released without a new transaction), `TakeOverTests` (the gap of a destination that lost what it acknowledged and cannot tell how much is in the process's totals),
`PluginTests` (failed runs counted in `logminer_runs_failed_total`), `LogHoldsTests` (the statement with a database snapshot present; no backup age without a backup, kept through
a rename; one or two samples that miss are no break; a new process counts what is held from its first sample), `MonitoringRulesTests` and promtool (the
rules, among them a crash loop, one instance gone among several, the log held across a rollout, the log not sampled, a stalled stream, an old gap after
a hole in the samples; every one of the 22 alerts fires in a case of its own with its labels and text, and does not one minute earlier or at its
threshold; a standby's leftover value does not count; a database not opened across a takeover does not start the 30 minutes over; a heartbeat or an
action query that failed once does not fire; a gap recorded by a process older than an hour fires by the increase alone; a healthy pair fires none;
68 mutants of the rules, one at a time, each failed the tests), `ReleaseLagTests` (the release lag, three mutants caught; what waits for the next captured change is not counted).

*Not measured or not done*: an OpenTelemetry Collector and its Prometheus exporters (only Prometheus' own OTLP receiver), export over gRPC (only
http/protobuf was sent end to end), the components on a real cluster with the Prometheus Operator (kustomize 5.8.3 builds them), the alerts in
Alertmanager, OTLP from the container image (the image is built now and its self-test passed against the lab, `logminer:net11-final` of 99c7511 on
2026-12-08, but its OTLP export was not exercised: the measurement above is not of the image), 1,200 databases (the lab has a few: the sampler filling in for a slow
round of bookmark checks is not tested at that size), SQL Server on Windows. `LogMinerStreamStalled`'s 5 minutes: one read and publish is bounded by
`MaxRowsPerRead` rows (read from the code), but how long the largest legitimate one takes (a transaction of millions of rows published at once) is not
measured; nor is it measured that a JetStream destination that stops acknowledging trips `LogMinerSinkUnhealthy` (the sink breaks such a connection
after `AckTimeoutSeconds`: read from the code). The state that keeps log until the next captured change (no captured change yet) is the engine's
design; the review measured it, and whether the engine should release that log by itself is open. The other one the review measured (quiet after a
catch-up) is released since (`MonitoringTests`), by the process that caught up: one that ends within seconds of it leaves the log held as before (read
from the code, not tested).
