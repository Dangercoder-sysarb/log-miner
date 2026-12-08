# logminer — design

Change data capture for SQL Server 2022 (TDE on) that reads the **transaction log**, not CDC change tables, for one instance
with ~1,200 databases, publishing to a pluggable sink (NATS JetStream first). Claims marked *measured* come from
`experiments/` and `tools/LogMiner.Lab` on SQL Server 2022 CU28 (16.0.4325.4), 1,200 TDE + CDC tenant databases, one 8-core host.

## 1. Reading the log

| Option | Verdict |
|---|---|
| CDC change tables + capture jobs | No: 1,200 Agent jobs, every change written twice, 5 s polling |
| Read `.ldf` files directly | Not possible while SQL Server runs: the file is opened exclusively (*measured*, even elevated with `FileShare.ReadWrite`). TDE also encrypts it. Would need raw volume reads/VSS + TDE key handling |
| **`sys.fn_full_dblog` through the engine** | **Chosen.** SQL Server decrypts TDE; the miner never holds key material. Takes `@dbid`, so one statement (one cached plan) serves every database (*measured*) |

### CDC is *enabled* on tables but never *run*
Enabling CDC on a table changes what SQL Server logs; the capture/cleanup jobs are dropped and change tables stay empty.

| | CDC enabled (no job) | CDC off |
|---|---|---|
| `UPDATE` one int column | full before + after row (*measured*) | 1-byte diff at an offset: the new value is not derivable |
| log retention | held until `sp_repldone` (REPLICATION) | truncated by log backups regardless of the reader |
| `TRUNCATE`, minimally logged bulk load | refused / row-logged (*measured*) | invisible / page images |
| server-side filter | flag bit `0x0004` marks replicated records (*measured*) | filter by allocation unit |

Costs: larger update log records (~2x row width), no `TRUNCATE` on captured tables, `max text repl size = -1` for LOBs
> 64 KB (*measured*, error 7139), one-time enable per table. **A captured database with tables that are not CDC-enabled is
reported loudly** (schema load lists them; engine warns; health counts them) — the benchmark found exactly such a tenant.

### What is read, and how
* Records: insert/delete/modify rows (full images when replicated), commit (`[Transaction Begin]` gives the begin LSN),
  abort, compensation records (flag `0x0001` — **not** flagged replicated; filtering on `0x0004` alone would publish
  rolled-back savepoint work), `LOP_REPL_COMMAND` (DDL → reload layouts). Page splits, rebuilds, ghost cleanup produce no
  replicated row records (*measured*).
* A `@start` older than `log_min_lsn` is **refused, never moved silently** (see *Gaps* in section 3). The function itself *would* move it
  (*measured*, `experiments/31`), and the log can be truncated between the check and the read: so the first record that comes back must be the
  one that was asked for. `@end` is never passed: a non-existent `@end` raises **error 9003 at severity 20** (session killed, "possible
  corruption" in the errorlog) (*measured*). A `@start` beyond the end is refused, too: the database was put back to an earlier state.
* **Only hardened log is read.** The function also returns blocks that are still in memory (*measured*, `experiments/29`): the commit record is
  there while its session still waits for the disk. A crash would un-happen that transaction and use its LSNs again, and the real
  transactions there would be taken for already published. `log_end_lsn` is the end of the hardened log; reads stop below it.
* **The database is identified with every read.** The log is read by id, the catalog and `sp_repldone` go by name, and both move: a dropped or
  detached database's id is taken by the next one at once, names are swapped, a restore puts another history in the same place. Databases made
  from one backup have the same LSNs and rowset ids, so a mix-up would not show (before this, swapping two tenants' names published each
  one's rows as the other's). Id, name and recovery fork are checked under the database's shared lock (~5 µs, `experiments/27`). A database that
  changed ends its capture; whatever has its id and its name now is found by the next refresh (within a second).
* **The database is entered before its log is read** (`DatabaseIdentity.Held`). `fn_full_dblog` reads a database by id from outside, without
  keeping anybody from restoring it or taking it offline. At the wrong moment that call fails an assertion inside SQL Server
  (`logtrunc.cpp:834`, `stLSN != NullLSN`) whose session dies with the `DBTABLE` spinlock: **every session of the instance hangs until it is
  restarted** (*measured*: hung the development instance, `experiments/35`; reproduced on a throwaway one, `experiments/36`, within 4 restores and
  within 4 offline/online cycles, also with an explicit start). The full statement with its checks in front did not (83 restores, 76 offline
  cycles), so the window was small - but it was there. Now a procedure call inside the database holds its shared lock while the read runs below
  it, in master:

  | | hangs | restores refused, one reader | plan cache, 1,200 databases | per read |
  |---|---|---|---|---|
  | read from master (before) | bare call: yes | 30 of 90 | 1.4 MB | 1.86 ms (the same small log, container) |
  | read inside the database | no | 2 of 80 | **1.65 GB** (a plan of 1.4 MB each) | - |
  | **held: entered, read in master** | **no: 548 restores, 297 offline cycles, 319 detach/attach** | **0 of 164** | one plan | 1.84 ms + 0.08 ms for the guard |

  What has to run in the database's own context (layouts, `sp_repldone`) has a plan per database. Those plans are small (the identity is checked by
  one statement in master), large statements that are needed once are compiled for that use (`RECOMPILE`), and `DBCC OPENTRAN` runs from master: with
  1,200 databases the service leaves 54 MB of plans 20 s after a start (306 MB before) and ~5 MB once it runs (*measured*, `experiments/39`).

  Three details carry it (*measured*, `experiments/36`): the procedure's name is in a *variable*, because a name in the text opens the database
  when the batch is compiled, before any guard in it runs; a database in `SINGLE_USER` is left alone (`DATABASEPROPERTYEX` takes no lock), its one
  connection is the administrator's; `DEADLOCK_PRIORITY LOW` makes the miner the victim, not the restore. `sys.database_recovery_status`, read
  from master, made 25 of 25 restores fail in a loop: it is only read under the lock now, and not at all for databases that are already captured.
  `sys.dm_db_log_stats` and `sys.dm_io_virtual_file_stats` neither hang nor refuse anything. What is *not* excluded: a reader that waits for a
  slow sink keeps its database open meanwhile, so a plain `RESTORE` (without `SINGLE_USER ... ROLLBACK IMMEDIATE`) waits for it.
* **Every transaction is proved complete.** The commit record's `[Replicated Records]` is exactly the number of replicated records the
  transaction logged, undone ones too - in every recovery model, with row versioning, accelerated database recovery, bulk loads, LOBs, DDL
  (*measured*, `experiments/28`). A transaction is only published when that many were received. One that is not is read again from its
  beginning; if that is gone it is a recorded gap; anything else stops the stream. Every replicated commit comes out of the assembler, also
  one of which nothing is left: it holds log until it is released (*measured*, `experiments/30`).
* **No replicated record is ignored because it is unknown.** Row records, LOB pages and values and brackets are known (`experiments/28`); any
  other kind, in a captured rowset, stops the stream.
* **Undo.** A compensation record's `[Previous LSN]` is the transaction's record *before* the one it undoes, and undo runs strictly
  backwards, so everything the transaction logged above it is cancelled (*measured*, `experiments/14`). Counting compensation records per
  allocation unit is wrong: DDL and LOB work also undo row changes that were never captured, and cancelled unrelated earlier changes.
* **Progress markers.** The query also returns one payload-free row per log block (slot `0001`). Without them a scan that
  matches nothing cannot advance and every later read re-scans the same log — *measured*: 80–130 ms pumps that saturated the
  workers. Markers reach the assembler as no-op records.
* Incremental read cost: **0.09 ms** (*measured*); a full scan of an 8 MB active log: 34 ms.
* **Changes of the set of tables come from the log, too.** `sys.sysschobjs` is allocation unit 281474978938880 in every database (`experiments/37`): a
  committed change of it (table created, renamed, dropped, CDC switched on or off) makes the layouts and the hold be looked at again. Asking the
  catalog instead cost 10-12 ms per database and minute, a fifth of a core with 1,200 databases.
* Current layouts come from `sys.system_internals_partition_columns` (dropped columns, uniqueifier, metadata-only added columns
  with defaults), loaded on a separate pooled connection (a reload can be needed mid-read). Each load records a log position read
  *before* the catalog; **DDL older than that causes no reload** — *measured*: replaying CDC-enable DDL otherwise
  cost one ~120 ms catalog read per tenant on its first pump under load.
* Decoded: all common types. `xml`, `sql_variant`, legacy LOBs and off-row LOB values are `{"unavailable": true}`;
  compressed and sparse tables are refused explicitly. Engine-mode limit (`fn_dblog` columns are `varbinary(8000)`): rows
  > 8,000 bytes in-row and off-row LOB chunks are truncated → marked unavailable.
* `commit_time` is converted from server-local (as logged) to UTC with the server's time zone rules at that time (in the hour that occurs
  twice, the second).
* Text comes out exactly: nvarchar may hold half a surrogate pair (as a `\ud83d` escape), and char/varchar bytes that are not valid text in
  their code page are `{"undecodable": "<base64>"}`. A value outside its type's range is refused.
* **Changes that are not in the log as rows** cannot be published, so they are reported: `ALTER TABLE ... SWITCH` (its marker and the rowset's new
  owner are in the log) is a gap of the table, with a reload by default; DDL that converts values or gives existing rows a value is a warning
  (`experiments/32`).

### Layouts as of an LSN
The log being read is often older than the catalog: the miner was down, the sink was out, a fault rewound the stream, or a migration
(add column, backfill, alter) ran faster than the miner. An index rebuild gives the table a new rowset, `ALTER COLUMN` a new physical
column; a record must be decoded with the layout of *its own moment*. (Decoding with today's catalog silently dropped everything written
before a rebuild and published NULLs for altered columns — nightly index maintenance during a sink outage was enough.)

* **The catalog's own row changes are in the same log** (`sysrscols`, `sysrowsets`, `syscolpars`, `sysschobjs`, `sysseobjvalues`). Every
  change that matters for decoding is a full-row insert or delete (*measured* for rebuild, online rebuild, compression, type, collation,
  precision, nullability, `(max)`, add, drop: `experiments/09`–`15`). Starting from the current catalog, they are undone newest first, which
  gives the layout of every rowset at every LSN still to be read. No schema history is persisted; any number of DDL statements is handled,
  also inside one transaction with row changes, rolled back, or on tables that have been dropped since.
* In-place catalog changes are found by `hbcolid`, which is the null bit position except after an `ALTER COLUMN` between types of one size; a
  change in several places of one row is one `LOP_MODIFY_COLUMNS` record (`experiments/33`).
* **Row records keep their rowset id** after the rowset is gone, so `(rowset id, LSN)` finds the layout.
* **Nothing is assumed.** The system tables' rows are decoded with their own layouts and column names, read from the catalog. Every logged
  row that should still exist must equal the live catalog and every removed row must be absent; a contradiction is either a DDL that
  committed between the two reads (retried) or a format this version does not understand (fail closed).
* Excluded: transactions that did not commit, work undone by a savepoint rollback, and system transactions (`[Xact Type]` 3: page splits
  move catalog rows).
* **Nothing is skipped.** A committed change that still cannot be attributed to a layout stops its database's stream
  (`UndecodableChangeException`), log retained. The only records ignored are those of tables published by transactional replication.
* During an ONLINE rebuild only the source rowset's records are replicated records (*measured*), so nothing is published twice.
* **Every change comes under the name its table had when it was made**, whether the miner was there or not, also when the table is gone by now: renames and
  schema transfers are changes in place of the table's row in `sysschobjs`, in one place or in several (`experiments/38`; of those only the old lengths
  are logged), and are undone like the rest. A renamed table is a recorded gap (`Renamed`, with a load by default): its rows were published under the
  old name. A schema that is gone has no name any more: `schema#<id>`. (With row versioning or accelerated
  database recovery a version lies behind the name in those rows: the old end offset says where the old name ended.)

## 2. Which of 1,200 databases changed? (the "doorbell")

| Signal | Cost, 1,209 DBs (*measured*) |
|---|---|
| `sys.dm_io_virtual_file_stats(NULL, …)` | 4.5 ms SQL CPU per poll (~2 µs per log file) |
| `sys.dm_os_performance_counters` (one counter) | ~5.5 ms per poll |
| PDH shared memory (`Repl. Pending Xacts`, live) | 6.3 ms of *our* CPU per poll, needs admin |
| ETW (kernel file writes, or XE → `etw_classic_sync_target`) | needs an elevated consumer (or Performance Log Users); not pursued |
| **XE live stream of `log_flush_complete`, dispatch forced** | **~55 µs SQL CPU per collection, whatever the number of databases; no Windows privilege** |

Polling ties latency to the number of databases: a tenant that has been idle is found by the next poll of everything. **`DoorbellSignal`**
therefore lets SQL Server report the flushes itself, and polls only to check it:

* **Push (`LogFlushStream`).** An extended-event session holds nothing but `log_flush_complete` (database id, log block, bytes written). Its
  live stream is read over an ordinary connection (`sys.fn_MSxe_read_event_stream`, what SSMS uses for "watch live data"). By itself the
  stream arrives up to 1 s late (`MAX_DISPATCH_LATENCY` cannot be lower). **Reading `sys.dm_xe_session_targets` makes the engine dispatch at
  once**, so that is done every `Signal.DispatchIntervalMs` (4 ms): 55 µs of CPU when filtered to the session's address, 28 ms when not,
  because that renders `system_health`'s ring buffer (`experiments/21`, `22`). This is a push in two steps, not an interrupt: on average half
  a dispatch interval is added.
* **Visible when pushed.** On Windows none of 6,000 pushed blocks was missing from a `fn_full_dblog` read started at once, under concurrent commits
  (`lab xerace`). SQL Server on *Linux* announces a block before it is on disk: 8 % were not readable yet, for as long as the disk takes (over 63 ms,
  seconds under load). A read that does not reach the pushed block is repeated (up to 40 times, 8 s); giving up after 60 ms, as before, left such
  events to the next sweep: **1-10 s late**. The health line counts both (`early reads repeated`, `given up`).
* **Audit (`LogWriteAudit`).** Once a second all log files' `num_of_bytes_written` are polled and compared with the sum of the pushed
  `write_size`. They agree to the byte, except for the log file's own headers (12 or 24 KB at a VLF change, *measured*). A database whose
  unexplained bytes grew is read; a push that fell silent while log is written is restarted after three polls.
* **Fallback.** Until the push is attached, and whenever it is refused, drops out or is not understood, everything is polled as before: all
  databases every 100 ms, those active within 10 s every 5 ms. Logged as an error, shown in the health line, retried with back-off.
* **Nothing depends on it but latency.** A sweep re-reads every database once in 30 s anyway, spread out (all at once pushed p99 from ~130 ms
  to ~420 ms, *measured*). A poll that fails takes the whole signal down, loudly, and the engine restarts it (a type-cast bug once left only
  the sweep running: p50 10.8 s).
* **The engine never waits for the miner.** The session may lose events (`ALLOW_SINGLE_EVENT_LOSS`); with a reader that is attached but
  stuck, writers go on (tested).

**Undocumented, so distrusted.** The stream's framing (`LogFlushDecoder`) and the forced dispatch are not documented. Every length, id and
version is checked and anything unexpected means polling; field offsets come from the documented `sys.dm_xe_object_columns`, so an added
column is not a problem. The self-test reports whether the push works on a build, but does not fail for it. Microsoft's own parser (XELite)
was not used: its licence has to be accepted and it depends on an older SqlClient.

**What it costs others.** Whole-server CPU above a load without any doorbell: +2.8 % of one core (poll: +6 %) at 200 and at 2,000 tx/s; at
48,000 tx/s +2 µs per commit and +4 µs commit p50 (`experiments/26`). One side effect: the forced dispatch is server-wide
(`experiments/24`). Sessions with in-memory targets do not care. A trace that writes a *file* writes what it has collected every few
milliseconds instead of when its buffer is full: small writes, 9 % more file bytes at 2,000 events/s, no measurable CPU (`experiments/24b`).
SQL Server Audit is built on event sessions too and should behave the same, but that was **not measured**. The service names such sessions
and audits at start; `DispatchIntervalMs` or `Push: false` are the knobs.

## 3. Durability — chain of custody

```
SQL Server log ──read──> DatabaseCapture ──SendAsync──> [SpoolSink] ──> ISink (JetStream / Kafka / …)
   ▲ held until               │ one unacked call per DB      │ optional local store-and-forward
   │ sp_repldone              ▼                              ▼
   └── release ◄── durable checkpoint (SQL Server, fenced) ◄── acknowledged prefix
```

1. The **SQL Server log** keeps every record of a CDC table until `sp_repldone` (replication hold).
2. **DatabaseCapture** publishes in commit order with **at most one unacknowledged sink call per database** (all ready
   transactions batched into it), retiring acknowledgements in order.
3. **Checkpoint** `{restart LSN, last acknowledged commit, begin LSN, incarnation}`. The restart LSN is at or before the
   first record of every transaction that is open, *being prepared* (decoding may take a catalog read; a checkpoint taken just then used to
   skip it for good), or not acknowledged. **Correctness does not rest on it:** reading resumes at or before the last acknowledged commit
   (which the bookmark keeps), every later commit says by itself where it began and how many records it has, and a model property moves the
   restart LSN anywhere later without losing anything.
4. **`sp_repldone`** is only called behind *durable* checkpoints, and normally never for the newest acknowledged transaction (next section) -
   and only after the destination was **audited**: the stream is still the one that was published to, and holds the newest acknowledged message
   of every database that is about to be released, under its id. Releasing is the point of no return; until then everything can be
   published again. In a database that is published for replication the miner does not release at all.
   **An acknowledgement is not yet a disk.** Once per `ReleaseIntervalMs` the miner looks: the position that was durable at the last look is an
   interval old and audited now; it becomes the **safe position**, and what was releasable then is released once that safe position is itself in
   the checkpoint. With every checkpoint goes the destination's **receipt** for the newest message (stream, its creation, sequence, id). Before
   anything is sent again - at the start, and when a connection comes back - the destination is shown its receipts. One that does not have that
   message any more lost what it had acknowledged (a NATS host without power, between two syncs): the stream goes back to the safe position, whose
   log SQL Server still has, and **publishes it again by itself**; loads that had ended shortly before are requested again (a load counts as done when
   the stored receipt covers its end). A receipt says *lost*, not how far: when the newest change the destination still holds of the stream is not newer
   than the safe position (a backup older than it put back), the stream goes back further, to that change's transaction, read again from its
   beginning as neither acknowledged nor held (its tail may be what was lost); what SQL Server has truncated since is a recorded gap (`Unknown`, with a
   load), and every load that ended after that change's commit time is requested again, since the log has no rows of loads (found by a review: before,
   only those that had ended within the last release intervals were). The position written back keeps the receipt of that change, so the next start
   shows it again: a destination put back once more, from an older backup still, before anything new was acknowledged, is noticed as well (found with the
   model: without it the second went unnoticed, and what it lost was not published again). That position names no transaction (its last acknowledged
   commit is the record before that change's commit), and `sp_repldone` refuses a position that is no commit (*measured*: "The specified LSN
   {00000038:00000150:0002} for repldone log scan is not a replicated commit record."): it is never made releasable, and once what was published again
   is durable the transaction acknowledged before the newest takes its place. Found after the review of the reconciliation: it was made releasable, every
   release was refused (`sp_repldone failed ... (is a CDC capture job or Log Reader Agent running?)`) until the next transaction, released 3.16 s after
   it, so a quiet database kept the log of what was published again held, and `PostgresSinkTests.What_an_older_backup_lost_is_published_again` failed in
   about a third of runs (*measured*: 1 of 3 before, and the next one with the refusal in its log; 10 of 10 after, 9 of them through that path,
   no refusal; the model's server refuses a release beyond what is released at any position that is no commit, `Log_is_released_only_at_a_commit`,
   which is stricter than SQL Server below: its random rules found a `Latest` start point that way, its fixed case the log held after the loss; and
   one at or beyond the end of the log, as SQL Server does: *measured* at `log_end_lsn`, two slots, 4,000 blocks and three VLFs beyond it, error 9003,
   "The log scan number (56:232:1) passed to log scan in database '...' is not valid. This error may indicate data corruption ...", nothing released.
   The restore model's random rules then found a release there: a capture that outlived a whole-server restore saved its position before its run
   ended, and the model saved and released in one step, the transaction acknowledged before the newest, on a log that ends before it. The engine does
   not normally send that: it saves positions apart from releases, and its release loop asks on a new connection whether SQL Server started again before
   each pass (a pass already under way when it starts again can still send it: the Open item in section 6); the model now saves only there,
   `A_capture_that_outlives_a_restore_releases_nothing_on_the_restored_server`, and so no longer exercises that release). A
   `Latest` start point names no transaction either (the record before the end of the log): `sp_repldone` at it was accepted on the lab and released
   nothing (*measured*: `log_end_lsn` was the first slot of a block, so the point was slot 0, where there is no record, and SQL Server's oldest
   unreleased transaction stayed); it is not made releasable any more, and what such a start passed over is released with the first transaction
   released after it, as it was. Another stream than the one the receipt is of is a recorded gap and goes back, too. A stream that has no safe position yet stays where it is when the destination's newest change is newer than its position (what a
   destination holds is a prefix of what it stored, so it holds all of that), and otherwise goes back to that change, or to where it began. One that holds
   no change of the stream any more starts it over from where the log begins, with a gap; unless the safe position acknowledged nothing (it is where
   the stream began, as after a new generation): then it goes back there, and records no gap (found by a review). A destination that cannot tell how much
   it lost (a sink without `NewestChangesAsync`, a JetStream subject that another database shares) goes back to the safe position and records an
   `Unknown` gap, since what it lost before that would not be published again (found by a review: before, it went back and said nothing). With more than
   one key per database (`PartitionKey` `Table` or `RowKey`) a JetStream stream may store a later commit of one key before an earlier one of another (a
   lane per key), so its newest change is no prefix in commit order: newer than the safe position it still says enough (a database's next call is sent
   only once the one before was acknowledged, so the safe position's call was stored whole before it), not newer, the stream goes back to its
   transaction and records a gap (found by a review). An ordinary power failure of the destination still goes back to the safe position, or to the
   beginning of its transaction when the destination's newest change is in it (SQL Server keeps that log), and records no gap (*tested*: the model's
   fixed cases, with a log backup meanwhile). The price: when the safe position is a transaction that published nothing (it changed a captured table
   and undid that before it committed, or it changed only the schema: DDL publishes no change), a power failure leaves the destination's newest change
   older than the safe position, which nothing tells from an older backup put back; the stream goes back to that change, and when the log behind the
   safe position has been backed up since, that is an `Unknown` gap with a load although nothing was missing (*tested*). The same happens when the
   newest change is the safe position's own transaction and the safe position is not held (its bookmark released after `MaxHeldLogMb`): reading again
   from that transaction's beginning reaches back before the safe position's restart point, whose log may be backed up (not tested). The same
   destination tells whether the *source* went back (a whole-server restore, *Backups and restores* below).
5. Any failure rewinds that database to its durable checkpoint (never forward); the log is retained meanwhile. What committed before a
   transaction that cannot be decoded goes out first; it and everything behind it waits, however often it is tried.
6. **The durable position never moves back** (a model invariant): not while the log is re-read after a restart, and not when the sink fails
   while a newer checkpoint is being saved.

### Gaps: log that disappears before it was read
SQL Server keeps replicated log until it is released, but not only the miner can release it: a CDC capture job or Log Reader Agent that
comes back, `sp_repldone @reset = 1` run because the log filled up while the miner was down, CDC being disabled. Reading then used to go on
silently at the oldest record.

* **Bookmark.** The newest acknowledged transaction is held back (`checkpoint.held`). While it is SQL Server's oldest unreleased transaction
  (`DBCC OPENTRAN`, persistent, no log reader role needed), nobody else released log beyond the miner's position.
* **Detected when it matters.** A position that is no longer in the log is refused by the reader. If the bookmark is intact, nothing is
  missing and reading goes on; if it is gone (`Broken`) or there was none (`Unknown`), the gap is written to `logminer.dbo.gaps` *before* the
  stream moves on. `OnGap`: `Resync` (default: a historical load of the database is requested in the same transaction; deletes inside the gap
  are found by its markers, section 4) or `Continue`. A transaction that began before the point where reading went on is never published in part, also after a
  restart (the point is part of the checkpoint: `resumed_at`); if the truncation looked harmless, that contradiction is itself recorded as a
  gap.
* **Reported while there is still time.** Every minute the bookmarks are checked (*measured*: ~0.1 % of one core for 1,200 databases); a
  foreign release is logged as an error and counted in health.
* **Bounded.** When a caught-up stream's bookmark holds more than `MaxHeldLogMb` (64; worst case that times the number of databases) because
  other tables are busy, it is released too (recorded in the checkpoint first); until the next captured change a truncation beyond the
  position is then reported as `Unknown`. Only when the log begins in the bookmark's VLF, that is once a log backup (in SIMPLE a checkpoint) has
  cut it there: SQL Server names one reason for a held log and says REPLICATION also while log backups fail (*measured*), when releasing the bookmark
  would free nothing. So it goes one log backup later than it used to. A limit (not seen, inferred): SQL Server may hold replicated log from the block
  of a checkpoint just before the bookmark (`DBCC OPENTRAN` reports that, *measured*); when that block ends the VLF before the bookmark's, the
  bookmark stays until the next captured change. (Comparing with `DBCC OPENTRAN`'s position instead let the bookmark go while log backups failed,
  because older unreleased transactions shared the VLF of the last log backup: *measured*.)
* **One table.** CDC disabled and enabled again on a table (e.g. to change its column list) leaves no trace of the changes in between. It is
  noticed from `cdc.change_tables.start_lsn`: a table none of whose capture instances was there before was not captured continuously
  (creating a second instance before dropping the first is). A table that is captured later than the database's stream is reported the same
  way (`NewTable`), and with `Resync` the rows it already had are loaded.
* A restored or re-created database (new incarnation) is recorded as a gap as well: its contents no longer follow from the published events.
* CDC refuses databases with delayed durability (error 22891).
* **Positions inside a block.** The oldest record is exact to the slot, a position is the last record that was read. If the log begins inside the block of
  a position, nothing is missing as long as that block had been read to its end: no block is ever added to once a read up to `log_end_lsn` has
  returned it (*measured*, `experiments/40`). The checkpoint says whether that is so (`settled`); any other position in such a block is refused like
  one that is gone altogether. (Before, transactions behind such a position were skipped without a word; found by a review.)

### Where the position lives (default: SQL Server)
`SqlStateStore` keeps checkpoints in a small `logminer` database on the instance: the service is stateless (reinstall or
move it freely), and the data sits on storage that is already backed up and monitored.
* **Lease / HA:** an exclusive session app lock (`sp_getapplock`) on an **unpooled** connection (a pooled one keeps the
  session — and the lock — alive after dispose; found by the takeover test). Standby instances wait and take over in seconds.
* **Fencing:** every save runs on the lease session and verifies the lock inside the batch; a fenced instance cannot overwrite
  a newer owner's position (tested by killing the lease session).
* **Durable before release:** saves commit with `DELAYED_DURABILITY = OFF`.
* **Second record of "where we are":** each tenant database keeps its own `sp_repldone` position. With no usable checkpoint,
  `StartPosition.Auto` resumes from SQL Server's oldest unreleased replicated transaction (`DBCC OPENTRAN`
  `REPL_NONDIST_OLD_LSN`), so a lost checkpoint never skips anything.
* **Incarnations:** a restored / re-created tenant rewinds its LSNs. Checkpoints, message ids and dedupe keys carry the
  incarnation (`recovery_fork_guid`, new after every restore and snapshot revert, + `create_date`); a foreign checkpoint is discarded with a
  warning and a recorded gap.
* Alternatives: `FileCheckpointStore` (host-local; atomic temp + fsync + rename, previous generation kept), or any
  `ICheckpointStore` (an object store with ETag CAS fits).

### Starting without a checkpoint
Both starts know where SQL Server holds the log from (the engine asks it: `CaptureEngine.ResolveStartAsync`): `Latest` the end of the log, `Earliest` (and
`Auto` when the database has unreleased replicated transactions) SQL Server's oldest unreleased replicated transaction (`DBCC OPENTRAN`,
`REPL_NONDIST_OLD_LSN`), else the end of the log. That is the **start point**, and **nothing is published until it is a durable checkpoint**. A run that
ends or faults after it published something reads again from there, and a start point whose log was truncated (released by someone else, or for `Latest`
ordinarily: nothing holds it yet) is a recorded gap: the log has no holes, so the first record that is read must reach back to it (found by the pipeline
model; before, those changes were lost without a word). It is one gap: the capture remembers the start point it recorded the gap for, a reset to it
(a fault) reads on from where reading resumed, and the position saved after it restarts there, also while nothing is acknowledged since the start point,
so a new process does too, once that position is saved (found by a review: with the start point's restart kept, every fault and every new process read
from where the log begins again and recorded the same gap, at the fault backoff for as long as the destination refused; `CapturePipelineProperties`,
fixed cases with the save before and after the fault). Until then only the capture's memory says that the gap was recorded: the gap is written before
the position after it is saved (a gap is never skipped), and a process that ends in between (killed within the checkpoint interval, 1 s by default, or
while saves fail) leaves the start point stored, so the next process, or the standby taking over, records the same gap once more: a second identical row,
critical line and count, nothing lost (found by a review; pinned, not changed:
`A_process_that_ends_before_the_position_after_the_gap_is_saved_records_it_once_more`). That second row asks for a load only when no request of the
database is `requested` then: the first process's request is, unless its snapshot loop (every 2 s) had claimed it; a request it was running is set back
to `requested` by the next process's snapshot loop at its first tick, so if the second gap comes before that tick there are two loads, which load the
same rows again (read from the code). Only in that capture and only for that start point: a stream that goes back to its start point later (a new capture, after
the destination lost everything while its safe position was the start point) finds the log truncated past it again and records a gap from there,
or a change published before the first gap would be lost without one (found by a review of the first version of the fix, which went by the place of
resuming stored with any position). Nothing holds the log where reading resumed, so an ordinary log backup can truncate past it before anything is
acknowledged: the next reset records one more gap, which loses nothing, and resumes where the log then begins, at or before SQL Server's oldest
unreleased transaction, which ordinary backups do not truncate past (read from the code: so it was before the start point kept its restart; the model's
fixed case pins it). And a position whose restart is where reading resumed is behind the first layouts again, which the start point's restart was kept
for: a table whose CDC was enabled between where reading resumed and those layouts is one captured later to each new process while nothing is
acknowledged, a gap and a load each (read from the code, not tested; the gap of the truncation asks for a load of the database already).
`Earliest` publishes every transaction SQL Server holds; what committed before its oldest unreleased transaction was released already and is not
published. It used to publish whatever the log still had, at once, and saved nothing before a change was acknowledged: a fault in that time went back to
wherever the log began by then, a new process to wherever SQL Server said then, and a delete that somebody else released and that was backed up meanwhile
was lost without a gap behind its insert, which the destination had (found with the pipeline model's random rules, section 6; *measured* on the lab,
`GapTests.What_was_published_before_a_position_was_saved_and_then_released_by_someone_else_is_a_gap`: no gap on the code before, one now). An ordinary log
backup never truncates beyond SQL Server's oldest unreleased transaction (*measured* on the lab: in 39 readings after log backups the log began at the
transaction `DBCC OPENTRAN` named or before, at that very record once nothing else held it, also with a checkpoint right before it), while the record a read
without a position begins with is gone after the first; so ordinary starts record no gap. (`DatabaseCapture` without a start point, as the self-test and
the integration tests' harness make it, still publishes from wherever the log begins and promises nothing before its first position is saved.)
The first layouts of a run from a start point give the stream its set of tables: nothing was published before it. Compared with an `Earliest` start point,
which may be days old, every table enabled after it would be one that is captured later, a gap and a load at the first start of every database (seen on
the lab: in a database set up as the integration tests do, CDC is enabled on the table after the transaction `DBCC OPENTRAN` names). A position read on
from a start point with nothing acknowledged is saved only once its read caught up or passed those layouts, so that a later run compares with what the
stream had seen: a table enabled with rows while the miner was down is still one that is captured later. Not covered: a table enabled after the first
layouts while nothing was acknowledged and no read caught up (the destination did not answer since the start), then a new process, is taken into the set
(read from the code). A partition `SWITCH` (or a rename) after an `Earliest` start point is still compared with it: a gap with a load at the first start,
where the code before the start point was saved first compared nothing at an `Earliest` start's first layouts and recorded none. That is deliberate: the
start point promises every transaction from it on, and rows switched in or out are in none (rows inserted after it and switched out would stay at the
destination without a delete); a table enabled later published nothing before its capture began, so exempting it hides nothing (pinned by
`StartPointTests`; found by a review). It repeats at each new process while the stored position is still the start point. And a destination that lost
everything it held of a stream whose safe position is its start point goes back there without a gap.
`Latest` silently skips the existing log, then goes live. A `Latest` start point depends on *when* the catch-up ended. If the process crashed
before saving it, the restart would choose a different one. The result would be a gap after events already delivered, or
older history delivered after newer events, which leaves a deduplicating consumer with stale rows. The model test found
both. No checkpoint is written during the catch-up. Holding for the first checkpoint costs at most one checkpoint interval, once per database.
(*Measured*: `sp_repldone` naming a transaction that is already distributed is a no-op, so releasing at the start point is
harmless — `experiments/08`.)

### Sinks
`ISink` is the extension point (NATS JetStream, Postgres, file, null; Kafka/Event Hubs/HTTP plug in the same way, as does a source other than SQL Server:
[extending.md](extending.md)):
* **Ack** = durably accepted by the destination. **Duplicates**: at-least-once with a deterministic message id
  (`server:db:incarnation:commitLsn:seq`, names escaped, ASCII) for destination de-duplication. **Consumers should keep a high-water mark per
  `(source.db, source.incarnation)` of `(commit_lsn, seq)`** and pass over anything at or below it: a replay that is partly older than the
  destination's duplicate window is stored again in part, behind newer events. `seq` ascends within a transaction (not contiguous when it also
  changed replicated rows that are not captured). Rows of a historical load have an id of their own for every reading of a chunk, and no
  `commit_lsn` and `seq`: they have no place in the commit order and neither move that mark nor are compared with it (with them, a consumer dropped a
  change that came right behind a load; found by a review). The mark is one per database only with the default key: with `PartitionKey` `Table` or
  `RowKey` the messages of one transaction may be stored in another order, so it has to be kept per key (the service warns).
* **No overtaking per key** (key = database by default). A failure inside a sink cannot stop a later call the caller already
  made, so **callers keep one unacknowledged call per key** (Kafka needs broker sequence numbers for the same reason); within
  a call the sink stores a key's messages in order and stores nothing after a failed one. The JetStream sink sends one
  message per key at a time (lanes), pipelined across keys. **Nothing is sent late:** a connection on which anything went unanswered is given
  up with all that is in it and a new one is opened (the client would send it when it is connected again, behind newer messages). Only a
  PubAck of the configured stream counts. An existing stream is never changed. Key `RowKey` orders by row only; a changed key is two rows.
* **Throughput of one database** is one round trip per message (one unacknowledged message per lane): a transaction of 4,096 rows takes ~0.25 s on the lab
  host. Databases do not slow each other down.
* **A transaction is buffered until it commits.** One whose rows exceed `MaxBufferedMb` (1,024) stops its database, log retained. Nothing is spilled to
  disk: raise the limit and restart, or give that part up (section 8).
* **An event that is too large** for the destination comes with its largest values marked as unavailable (never the key) instead of stopping
  its database.
* **SpoolSink** (optional): CRC-32C-framed segments, group-commit fsync, forwarding from memory right after the write,
  go-back on failure, one batch in flight, deletion only behind a persisted cursor, torn-tail truncation and fail-closed
  recovery (a damaged record that had been on disk, a missing segment: it refuses to start); it forwards strictly in order, so a message the destination
  refuses for good holds up every database behind a spool (without one, only its own), **exact message-id de-duplication** (a position-based high-water mark was replaced: the model test showed it could
  drop a message that was never durably spooled). Ack modes: `Delivered` (default; required when the checkpoint is in SQL
  Server; what an earlier run left in the spool is dropped, the source sends it again; over a directory a `Spooled` run left, what that run wrote is
  kept and forwarded, and what a `Delivered` run wrote after it is not unless delivered: the marker says up to which record a `Spooled` run may have
  acknowledged) or `Spooled` (only with `State: File`, on the same
  durable volume; disabling a spool that holds undelivered records is refused). Its records keep positions of SQL Server's form (commit LSN and
  sequence, 14 bytes) in the layout they always had; a message of another source whose position has another length is refused, and says so.
* **The Postgres sink** ([postgres.md](postgres.md)), a sink of its own project: one transaction per call, rows inserted in its order (every call
  checks that the identity it got ascends in that order), `ON CONFLICT (message_id) DO NOTHING` (exact while the row is there), acknowledged when
  `COMMIT` has returned; `synchronous_commit` or `fsync` off is refused, in every transaction. A consumer's retention deletes rows, so the rows cannot
  say whether Postgres went back: the newest acknowledged message of each stream is kept in `receipts`, committed with the rows, so a restore or a
  promoted standby takes them back together. Every call checks its streams' receipts before it commits, the audit checks them before log is released,
  and a destination that went back fails the sink and stores nothing more. `COMMIT` has no timeout and is never cancelled (Postgres ends a cancelled
  wait for a synchronous standby by committing without it), and one that comes back with a warning faults the call; every transaction writes its
  streams' receipts, also a call of messages stored before, because Postgres waits for a standby only at the commit of a transaction that wrote
  (*measured*): so with a synchronous standby nothing is acknowledged that it has not confirmed (*tested* with a real streaming standby). The receipt
  acknowledged is read after the call's inserts (a call sent again behind a COMMIT that still runs gets the newest), the calls of one stream run one
  at a time (its rows commit in `seq` order, which the receipt relies on), and a schema belongs to one miner (`ServerName`), because receipts go by
  the stream's name. The identity is no witness: after a crash it comes back ahead of the last
  committed value (*measured*: the next was 39 with 8 committed, Postgres 17.12). `seq` is call order per key, not across keys: a reader with one cursor
  over all keys can pass over a row that commits after a higher one (*measured*); read per key, or delete what was processed. The newest change of each
  stream (database and incarnation) is kept in `streams`, with its payload, in the same transaction as its row: what the miner compares with the source
  at every start (section 3, item 4; *Backups and restores*). A consumer's deletes do not touch it, and a restore takes it back with the rows (found by a
  review: it was read from the rows, so a consumer that deleted what it processed left nothing to compare, and every start read `events` backwards,
  without an index, for every database). What a backup older than the safe position lost is published again from that change; before the sink
  could be asked for it, only what was within `ReleaseIntervalMs` was, and the rest was neither published again nor recorded as a gap (*measured*).

### Backups and restores (Veeam and others)

What a backup product does to SQL Server, and what that does to the log and to the stream. Veeam is the example; it is not installed here, so what it
does to SQL Server was done directly (2022 CU28 on Linux, the lab container; `WholeServerRestoreTests`, `BackupRestoreTests.cs`, `ServiceBackupTests.cs`,
`experiments/41`, `42`). Every case was checked against one invariant: no committed change of a captured table goes missing without a recorded gap,
and no position or message id is published for two different changes of one stream. End to end that is the real service, NATS, a consumer that
follows [nats.md](nats.md#writing-a-consumer), and `logminer-verify`.

| What the backup does | What SQL Server does | What logminer does (*measured*) |
|---|---|---|
| **Whole-VM restore, Instant Recovery, a disk snapshot put back** | Comes back from older disks. No RESTORE: the recovery fork and the creation time stay, the state database goes back too | Noticed before anything is sent: each database that went back is a gap with a load and goes on as a new stream (a new `source.incarnation`). Nothing lost, no id or position for two changes (below; before the fix 72 of 105 changes were lost without a gap) |
| Application-aware snapshot: writes frozen for seconds, recorded as a full backup (emulated with `SUSPEND_FOR_SNAPSHOT_BACKUP` on Linux, below; no Windows VSS writer was run) | Writers wait; `BACKUP ... WITH METADATA_ONLY` is recorded as a full backup (not copy-only), of every database for a whole server, the state database too | Nothing missing, no gap; changes come when the writes are thawed. Frozen longer than 30 s with the state database: the service loses its lease and starts over after the thaw (repetitions) |
| Log backups (to NUL: Veeam's "truncate logs"; to files: "backup logs periodically"), or SIMPLE, CHECKPOINT, FULL; BULK_LOGGED | The log is truncated up to SQL Server's oldest unreleased transaction, never beyond (wait REPLICATION) | Nothing missing and no gap, whether the miner runs, lags or is down |
| Full backup, copy-only or not | Truncates nothing (wait LOG_BACKUP) | Nothing to do |
| Log backups failing for a long time | The log grows; SQL Server says REPLICATION first, then LOG_BACKUP | Releases go on, the bookmark is kept, no gap once they work again |
| The log full (9002) because nothing was released (the miner or NATS down) | Writes refused; a checkpoint fails (5901); a log backup goes through and frees nothing | Back, it reads, publishes and releases **on the full log**; the next log backup (SIMPLE: checkpoint) frees it. Nothing lost |
| One database restored, also to a point in time (STOPAT), with or without KEEP_CDC; a database snapshot reverted | A new recovery fork; on the same server under the same name CDC stays enabled either way | A gap and a load; the consumer's copy is the table again, `logminer-verify` clean |
| A copy restored under another name | A database of its own (CDC only with KEEP_CDC) | Another stream; nothing of it comes under the original's name |
| A tail-log backup (`BACKUP LOG ... WITH NORECOVERY`) | The database is RESTORING until `RESTORE ... WITH RECOVERY`, which keeps its recovery fork | The others go on; it is tried again until it is back, then read on (the same incarnation, no gap). Nothing lost |
| The state database restored from an older backup | Positions and the lease go back | Read again from the older position (repetitions); a gap with a load where its log is gone. Nothing lost |
| The state database dropped | - | Retries until it is there again (created empty); resumes from SQL Server's oldest unreleased transaction. Nothing lost |
| The standby during a freeze; the active process frozen itself | The lease is an application lock: it needs no log; a suspended process keeps its session | Takes over within a second while everything is frozen; waits for a suspended active process until it ends |

**Log backups and truncation.** Every kind of backup was run while the miner was caught up (everything released but the bookmark), while it lagged
(changes it had not read) and while it was down (started again from its saved position afterwards). Log backups, the SIMPLE trick and BULK_LOGGED cut
the log exactly at SQL Server's oldest unreleased transaction: at the bookmark, or at the oldest change not read yet (`log_min_lsn` = the begin
position `DBCC OPENTRAN` reports). Full backups do not truncate at all. Bulk inserts into a captured table in BULK_LOGGED are logged row by row (CDC)
and published.

**A full log.** *Measured* (`experiments/42`, `LogFullTests`, a log of 4-6 MB that cannot grow, 690-820 rows of 400 bytes to 2 KB): with the log 100 %
full because of REPLICATION, `fn_full_dblog` reads it and **`sp_repldone` and `sp_replflush` succeed**; a checkpoint does not (5901, "could not write a
checkpoint record"); a log backup goes through but frees nothing until the release. After the release the next log backup (in SIMPLE recovery the next
checkpoint) frees the log (100 % to 35 %) and writes go on. So a full log does not lock itself: starting the miner (or NATS) frees it. To give the log
room before that, `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` and `ADD LOG FILE` work on a full log; `MODIFY FILE (... MAXSIZE ...,
FILEGROWTH ...)` fails with 9002. `sp_repldone @reset = 1` frees it at once by giving up everything the miner has not read (a recorded gap at best).

**Failing log backups.** With log backups failing (an unwritable path, error 3201) SQL Server reported REPLICATION while the miner held its bookmark and
the log was 9.7 MB, then LOG_BACKUP (16.8 to 45 MB). The hold check used to take REPLICATION and a large log as "the bookmark holds the log" and released
the bookmark too (1 of 6 checks), which frees nothing while log backups fail and leaves a later truncation unverifiable. It now releases the bookmark
only when the log begins in the bookmark's VLF; otherwise something older holds it. A bookmark that alone holds a large log (14 MB, log backups working)
is still released.

**One database restored.** The restore changes the recovery fork (point in time with and without KEEP_CDC, snapshot revert): the old position is of
another incarnation, a `Broken` gap is recorded with a load, and the stream goes on under the new incarnation from SQL Server's oldest unreleased
transaction. *Measured* end to end: the consumer's copy is the table after the load; `logminer-verify` verified a second load. On the same server under the same name
CDC stayed enabled without KEEP_CDC as well. A copy restored under another name is a database of its own: with KEEP_CDC it is captured as another
stream (its name is in every id and subject; nothing of it came under the original's name) and, like any database captured later, needs a load for
the rows it already had; without KEEP_CDC, CDC is off in the copy.

**The state database.** Restored from an older backup while the service runs (its lease session ends with the restore): the service starts over from
the older positions. Where the log behind them is still there it publishes again what it had published (repetitions: JetStream drops them inside its
window, consumers pass over them); where log backups had truncated it since, the bookmark of the old position is gone and it records a `Broken` gap
with a load - the log then says "someone else released the log ...; a state database restored from an older backup looks the same (then the miner
released it itself, before the restore)". Nothing in SQL Server tells the two apart. The comparison with the destination (below) does not take this
for a whole-server restore: what the destination holds beyond the older positions is still in the log, at its position (or gone from it). Dropped: the
service retries (`Login failed`: the state database is in its connection string) until it is created again, empty; then `StartPosition.Auto` resumes
from SQL Server's oldest unreleased transaction. Nothing was lost in either case.

**A tail-log backup.** `BACKUP LOG ... WITH NORECOVERY` while the service read the database went through at once in 3 of 3 runs (in a first run it
was refused with 3101, "exclusive access could not be obtained", because of the test's own idle pooled connections to the database: an application's
open connections keep a database from being taken; the miner enters a database only while a read runs, so only a read at that very moment would). The database was RESTORING;
the service logged `faulted ... cannot be opened. It is in the middle of a restore` and tried again, and the other database's changes arrived 0.4-0.5 s
after they were written. `RESTORE DATABASE ... WITH RECOVERY` kept the recovery fork: the same incarnation, read on from the saved position, no gap,
the consumer's copy was the table.

**Snapshot freezes.** `ALTER SERVER CONFIGURATION SET SUSPEND_FOR_SNAPSHOT_BACKUP = ON` (every database, the state database included, as a VM
snapshot does) and `ALTER DATABASE ... SET SUSPEND_FOR_SNAPSHOT_BACKUP = ON` (one), for 5 s and for 40 s, with two writers and the service running; then
`BACKUP SERVER` / `BACKUP DATABASE ... WITH METADATA_ONLY` (2022's snapshot backup: recorded in `msdb` as a full backup, `is_copy_only` 0,
`is_snapshot` 1, for the state database, too) or thawed without a backup. Writers wait for the thaw; the miner reads only hardened log, so what they
wrote comes when it is flushed. The frozen databases' writers waited as long as the freeze (5.0-5.4 s, 40.0-40.2 s), the others went on
(16-151 ms). After the thaw every change was published within milliseconds of its insert returning to the writer (p50 at most 6 ms, at most 12 ms;
up to 2.1 s after the 40 s freeze of the whole server, which restarted the run), as before the freeze (p50 below 0 - published before the writer heard
back - at most 15 ms). Three runs of each; the last on a lab without the event sessions an earlier version of the tests had left behind (the same
numbers). Seen from its `commit_time`, a change written into the freeze arrives about the freeze's length later (41-44 s for the 40 s freezes;
the server's clock ran 1.5-2.5 s apart from this host's). Nothing was lost and no gap was recorded in any of the four. Frozen for 5 s, or one database
for 40 s: the service logged nothing. The whole server frozen for 40 s: the checkpoint save on the lease session ran into its 30 s timeout (`checkpoint flush
failed ... Execution Timeout Expired`), that connection was given up and with it the lease (`capture stopped (the lease is lost ...)`), and the run started
over after the thaw from the last saved position: repetitions, nothing lost. (With a standby, it may take over then.)

**The standby.** The active instance killed while the whole server was frozen: the standby was active 0.5-0.7 s later (the lease is an application lock),
and started its run during the freeze. An active process that is *suspended* (its host is not: a debugger, a frozen container) keeps its sessions,
whose TCP keep-alives the kernel answers: the standby did not take over within 45 s. Resumed, the process went on as the active one; killed while
suspended, the standby was active 0.8-0.9 s later. Nothing was lost. Liveness probes (`/livez`, section 7) or a watchdog end such a process; SQL Server
does not. (A host that is gone or paused as a whole is another matter: its keep-alives go unanswered, section 7.)

#### A whole-server restore: a new stream for every database that went back

A whole-VM restore, Instant Recovery, or a snapshot of the disks put back brings SQL Server back from older disks. Nothing is restored inside SQL
Server, so nothing in it changes but the contents: the recovery fork and the creation time stay what they were, and the state database goes back
with everything else. What is written afterwards takes **exactly the positions, transaction ids and begin positions** of what was written after the
backup the first time (*measured*, `experiments/41`); only the rows and the commit time differ (the stream then holds both for one position: the same
`lsn`, `begin_lsn` and `xid`, another row and `commit_time`, e.g. 10:34:03.480Z and 10:34:12.007Z). NATS, elsewhere, keeps what was published after
the backup. Published under the same identity, the changes written after the restore were dropped by JetStream as duplicates or passed over by
consumers, and nothing said so (*measured* before the fix, below). Nothing in SQL Server tells the two histories apart: only the destination still
has the first one.

**Noticed before anything is sent.** At the start of every run, for every database whose stored position is of its incarnation
(`CaptureEngine.TakeOverAsync`, `Reconciliation.ReconcileAsync`):
* The position beyond the end of its log (`log_end_lsn`). Every position the miner keeps is a record it read on disk, so only a log that went back
  ends before it.
* What the destination holds of the stream's **identity** (`ISink.NewestChangesAsync`: its message ids begin with the identity's hash), and whether it
  stored a message of **another identity of the same database after everything of this one**. A later identity is made only from a durable position
  and published under only once that is durable, so such a message says that the stored position is from before it was made: the same backup restored
  a second time after the first restore made a generation, an older backup, the state database alone put back to before a generation, or to before the
  database was restored or re-created (found by a review: before, the newest change of the *database* was asked for, and one of another identity said
  nothing; *measured* below). JetStream: one `$JS.API.STREAM.MSG.GET` with `last_by_subj` and the database's subjects as a wildcard filter (*measured*
  on nats-server 2.15.3: the highest sequence of all subjects that match, a heartbeat's does not), its `Nats-Msg-Id` saying whose it is; when that is
  another identity's, the receipt stored with the position names a message of this one (one more request), otherwise, and past rows of loads, the
  stream is read further back. A change sent again more than the duplicate window after it was first stored is stored again, after newer ones, and one
  sent again inside it is dropped (*measured*, a window of 2 s): the stream can end A, B, A, its last change the older one. So the newest change of the
  identity is the highest that was stored after the position was saved, read back from the last message (headers only, through the consumer of the look
  further back; `NewestChangeScan`) until nothing further back can have been: to the receipt saved with the position while the stream still has its
  message (or lost it with everything before it: expired, purged; a sequence inside the stream's range with nothing there may have gone to another
  message after the stream lost its tail, a heartbeat rolled up by the next, so it is no bound, and the receipt counts as lost: found by a review; on a
  stream that removes messages by itself, which is not supported, it is not checked, and the database is `NOT COMPARED`: docs/nats.md),
  and without one to the first change at or below the position,
  since the source goes on beyond its position and sends again only from there. The receipt comes first: a destination that lost what it acknowledged
  after the position was saved but kept the receipt's message is sent again from its safe position, which can be below the position, and a change at the
  position sent again after the window then hides a newer one from a read that ends at the position
  (`The_receipt_bounds_the_read_also_after_the_stream_went_back_below_the_position`). An ordinary start reads one message (the newest is the receipt's
  own, or a change at or below the position); one after a crash between an acknowledgement and the next save reads a window back to the receipt. Before,
  the last change was compared (listed under *Not covered* below, *measured* in `JetStreamSinkTests`; left open by the review of the reconciliation): a
  whole-server restore to a backup taken between A and B went unnoticed, and a change written after it at B's position was dropped as B's duplicate, or
  stored under its id. The spool (`AckOn=Spooled`) answers with the highest change of the stream it did not deliver yet (it spools a change sent again
  after its de-duplication window, 1,000,000 messages, and after a restart, which remembers only what is still on its disk), or with the destination's
  when that is higher (before, with the last change it spooled). Postgres: `streams`, two key lookups; only a higher position replaces its row (a
  change sent again after a consumer deleted its row is stored again, and leaves it: `PostgresSinkTests`), so it is the highest. (A message id begins
  with the server's name, too: on JetStream, a `ServerName` changed so that its subjects stay the same makes every database look like it went back: a
  gap and a load each, nothing lost.)
* **The position itself**, where reading goes on, as a record of this log. A held position's own transaction is kept by SQL Server, so its commit must
  be there, and must have begun where it began; a position whose bookmark was released (`MaxHeldLogMb`) goes on at its restart point, beyond the last
  acknowledged commit, and every captured commit that was read was acknowledged, in order, so the log must have no captured commit between the two and a
  record at the restart point. Neither can fail while the log is the one the position was read in (found by a review: a position kept elsewhere whose
  bookmark was released, read on beyond the backup with nothing captured: after the restore the applications wrote below its restart point, and that
  was never read; or the position was no record of the new log, and every read failed with 9003 for ever).
* The destination's newest change of the identity, **wherever the log still has it**, also below the position: compared with the log at its commit
  position. The database went back when the log ends before it, or the record there is no commit of that transaction (its `xid` and `begin_lsn`), or
  the same transaction committed at another time (`commit_time`, converted as the decoder converts it): after such a restore only the commit time
  differs. A position that did not go back with the server (kept elsewhere) is in the log again once the log has grown past it, and when the last
  transaction it acknowledged published nothing the destination's newest change is below it (found by a review: before, a newest change below the
  position was not compared; *measured* below). A commit time a whole number of quarter hours from the published one (up to 26 hours), to the
  millisecond, is the same commit: the log keeps the server's local time, and a changed time zone (corrected, or a container started again with another
  `TZ`) would otherwise make every database look like a restore (found by a review; another commit at that position lands on such a difference about once
  in 900,000 comparisons). One the log no longer reaches back to says nothing.
* The log at a position is read from the first record of its VLF (`sys.dm_db_log_info.vlf_first_lsn`, *measured*: `VLF:00000010:0001`), up to the
  position: a position of the other history may be no record of this one, and `fn_full_dblog` started there fails with 9003 (severity 20: the session
  ends), 9004 or 9005 (`experiments/31`). At most one VLF per database for a commit (*measured*: 4 ms for the 616 records of a 2 MB VLF with TDE, 13-16 ms
  for the 6,817 records of a 16 MB VLF without; a review's probe on the lab: 4.6 s for a commit 320 MB into a 385 MB VLF with TDE, paid at every start for
  a database whose newest change lies that deep), and for a released position from the VLF of its last acknowledged commit (or where the log begins) to
  its restart point; databases are asked as many at a time as there are workers. A login without `sysadmin` reads it with what `create-login.sql` grants
  with `Sysadmin=0` (*measured*: `dm_db_log_stats`, `dm_db_log_info` and `fn_full_dblog`, as the miner calls them).
* A destination that cannot be asked now (JetStream slow, a fetch that delivers nothing before the end of what it reads, a permission missing: the
  look further back reads through a consumer, kubernetes.md) does not start the database: it may have gone back; it is tried again. Before, an empty fetch
  was taken for the end of what was read (an older change, or "none", came back as the newest), and without the consumer's permissions the start did
  not return (found by a review). It is tried at every refresh, five seconds apart (from the end of one), which runs apart from the housekeeping: a
  refresh that waited for such an ask stopped the heartbeats, the sweep and the retries of every other database (found by a review of the merge). A database the destination said nothing comparable of (it cannot tell, or it holds nothing of the stream any more
  although it acknowledged something: retention) starts, and is logged at every start (`NOT COMPARED`; `logminer_databases_not_compared` and the health line): for it only the log
  was asked (found by a review: before, nothing said so).
* With `AckOn=Spooled` a position is saved when its changes are on the spool's disk, so the newest change of a stream may be there only: the spool
  answers with what an earlier run spooled and the destination did not have yet when this one began (it forwards in order, so that comes after
  everything the destination holds of the database; found by a review), also when this run has `AckOn=Delivered` over what a `Spooled` run left (those
  records are forwarded all the same, and heartbeats wait for them: found when heartbeats and the reconciliation were merged).
* A destination that does not have what it acknowledged, behind a spool. How far back it went is asked of the destination itself
  (`StreamQuery.Lost`): what the spool holds is no prefix of what it stored. What the spool holds of that database is dropped (`dropped.lmc`, written
  before the receipts' answer is returned: once the position written back is saved nothing says any more that anything was lost) and never
  forwarded, since the source sends it again from where it goes back to (or it is in the gap), and what is sent again is not taken for it. A drop
  names the last record handed out, which may not be on the disk yet; after a crash that lost it, it is clamped to the recovered end, and the clamp is
  written (or the file deleted) before anything new is written; so is the `spooled.lmc` marker. Neither the rename nor the delete is made durable by an
  fsync of the directory (*Not covered* below: an older file brought back undoes the clamp). Found by a review: kept beyond the recovered end, the drop swallowed the
  database's next records, which got those sequence numbers (with `AckOn=Spooled` acknowledged at their fsync, never stored, no gap), and a marker
  beyond it took records a `Delivered` run wrote for acknowledged ones (*tested*, `ReconciliationTests`: both fail on the code before). What a
  `Spooled` run left is held at start until the source sends something or has checked its receipts (`HoldAtStart`, 5 minutes in the service), so
  that it is not stored behind a destination's new end before the destination is asked. One that was handed over before (the hold over; a database
  taken over at a later refresh, its records forwarded meanwhile) makes the destination's newest change say nothing: "cannot tell", a recorded gap
  with a load. After a restart the spool remembers only what it did not deliver: a change sent again because the destination lost it after the last
  saved position must not be taken for one it holds. Found by a review (three ways, *tested* in `ReconciliationTests` with the review's probe as
  cases, and the pipeline model's destination now loses what it acknowledged behind a spool with `AckOn=Delivered`): the spool answered with a change
  it had not delivered, so the stream went back to its safe position only while the destination had gone back further, and what it lost before was
  neither published again nor a gap; the forwarder stored what a `Spooled` run left behind the restored destination's end before it was asked; and
  what was sent again was acknowledged and never stored (taken for a record the spool had delivered), or stored after a record a `Delivered` run had
  left, where a consumer that keeps a high-water mark passed over it.
* During a run: when SQL Server started again (`sys.dm_os_sys_info.sqlserver_start_time`, with VIEW SERVER STATE as polling needs it: every read says
  it, and it is asked before a release and at every refresh; a new connection alone does not show it, since the client opens a dropped idle connection
  again by itself), the run ends before anything more is read or released, and the next one compares every database: it may have come back from older
  disks. Before, a capture that outlived the restore read on as soon as the log had grown past its position (found with the model: also when nothing it
  saved went back, the destination holding what it had stored and not acknowledged; *measured* without the check: SQL Server killed and started, the run
  read on and published the row written after it; with it, the run had ended before that row was written). Not tempdb's creation time, which this
  check used first: SQL Server lets logins in and starts user databases before it creates tempdb anew, and until then that says what master says
  (*measured* on the lab, logging in inside the container: at the first login, 1.4 s after the process started, it was the start before's for 2.5 s
  more; in a restore test, the time the copy had, which is the one a run that began before the copy was taken knows). A read the log refuses as beyond
  its end (`50004`; also when the layouts are read again, which said `9005` before) ends the run, too. Such a run ends as any run that fails does:
  `logminer_runs_failed_total` counts it, and once after an ordinary restart of SQL Server is expected (monitoring.md, *LogMinerRunsRestarting*; read from
  the code, not measured with the service).

**A new stream.** A database that went back goes on as a new generation of its stream: `{incarnation}~{n}.{tag}`, one more than the stored one, with
a random tag (e.g. `~2.3F9A61C0B2D4`, 64 characters in all; the column holds 80), so that a state restored from before it was made, which counts the
same generations again, never comes to the same identity. Message ids and `source.incarnation` are hashes of the whole incarnation, so both are new,
with no change of format: consumers keep a new position for it (one per incarnation, [nats.md](nats.md#writing-a-consumer)), nothing is passed over,
and JetStream drops nothing. The new identity is saved in the position **before** anything is published under it, so a crash in between only makes
the next start decide again; the positions are saved database by database, each after its gap is recorded, so a failure on the way decides again
only those not saved yet (found by a review: before, all were saved at the end, and a failure recorded every gap again). Where incarnations tell
databases apart (the refresh, the take-over, `DatabaseCapture`, the receipts) the part before the
suffix counts; `DatabaseIdentity` reads the recovery fork from its first 32 characters, as before. A `Broken` gap is recorded first, with a load under
`OnGap: Resync` ("the database was put back to an earlier state without a restore ...: what was published after X is not its history any more"),
whose end marker deletes what only the lost history had. The lost history stays in the stream under the old incarnation.

The stream goes on from where the log begins now, not from its position: a position that did not go back with the server can be in the log again, and
nothing tells it from one of this history (its transaction has the same id and begin in both), so going on from it passed over changes of the new
history (found with the model: the four changes written after the restore at or below the old position were never published). From where the log
begins, what the log still holds before the position is published again under the new identity; a consumer applies it again, in commit order (when the
log still reaches back to where a table's capture began, that is also reported as the table being captured later, with a load: redundant, the
database's load is requested anyway).

**Measured** (`WholeServerRestoreTests`, the lab container committed and run again from that image, the real service and NATS; 20 rows, a backup, 75
changes published and released, the restore, 105 changes; before the fix, then with it):

| | before, window 10 minutes (the default) | before, window 2 s | with the fix, 10 minutes | with the fix, 2 s |
|---|---|---|---|---|
| changes made after the restore that are in no stored message | **72 of 105** (69, 73 in other runs): dropped as duplicates, counted as acknowledged, and their log released | 0 | 0 of 105 | 0 of 105 |
| ids or positions in the stream for two different changes | 0 (the second never got in) | **138** (136, 134) | 0 | 0 |
| a docs/nats.md consumer | passes over 6; its copy differs from the table in 166 places | passes over 80; 168 places | passes over none; its copy is the table | the same |
| `logminer.dbo.gaps` | nothing | nothing | one `Broken` gap of the restore, with a load (and the tables as captured later: the log still reached back to that) | the same |
| `logminer-verify` | clean before a load; differences after one | the same | clean before a load and after (two loads compared row by row) | the same |

The same steps with the server restarted as it was lose nothing and are never taken for a restore (the control, *measured*: 0 of 105, no gap, one
identity in the stream). The comparison runs at every start, so every ordinary restart is a control, too (the pipeline model compares at each of its
restarts, crashes, power failures and destinations that went back: never taken for a restore; and
`An_ordinary_restart_is_never_taken_for_a_server_that_went_back` on a real stream, with the position at and behind the stream's newest change).

**A position that did not go back** with the server (kept with `State: File` on another host, and in the memory of an engine that outlived the
restore). Before the fix (*measured*: a capture driven by hand across the restore, faults rewinding it as the engine did) its reads were refused,
`50004` ("the log ends at ..., before ... which was read earlier: the database was put back to an earlier state"), then `9005` ("Invalid parameter
passed to OpenRowset(DBLog, ...)", from the layouts read again), and tried again, until the log had grown past it; then the read went through, and
every change committed at or below the old position was passed over as published: **30 of 60 rows written after the restore were not published**, and
no gap was recorded. With the fix (*measured*, the real engine across the restore, a store that kept the newer position): its next read was refused
(`50004`), the run ended, and the next one noticed before anything was sent (the position beyond the end of the log): a `Broken` gap, a new generation
from where the log begins. All 60 rows written after the restore were published (70 messages: what the log still had from before the position came
again under the new identity), no id or position stood for two changes, nothing was passed over, and the errorlog has no invalid log scan (9003, 9004,
9005) since the restore. The consumer's copy differs from the table only in the 30 rows of the lost history (written between the backup and the
restore), which the load the gap requests deletes (the engine alone, without loads, in this test).

**Not covered** (each a scenario that would lose changes without a gap):
* A database without a stored position from before the restore (nothing to compare).
* A position that went back with the server while the destination holds nothing of the lost history any more: it cannot tell (a sink without
  `NewestChangesAsync`; a JetStream subject shared with another database, when the other's message is the newest or is met on the way back from a
  message of another identity: a destination template whose database has no part of its own, warned at the start; more than 100,000 messages of loads or of another identity behind the newest change, *measured*: found in 0.3 s on this host, a load of 101,000
  rows), or what it held of the lost history is gone (a JetStream `MaxAge` or another limit took it: a restore to a backup older than that, or a database
  quiet for longer; deleted by hand). Then only the log is asked (a position beyond its end, or not of it, above), and every such database is logged
  at every start (`NOT COMPARED`; `logminer_databases_not_compared` and the health line). The Postgres sink keeps the newest change apart from the rows (`streams`), so a consumer's
  deletes do not take it; a restore of Postgres takes it back, consistently with the rows.
* A state from before a later identity of the database (the same backup restored twice) whose own messages are gone from the destination while the later
  identity's are there (retention): which of two identities is the newer one is in the order the destination stored them, and of the older nothing is
  left to order. Not modelled.
* JetStream, a change of the lost history hidden behind more than 100,000 messages of the database, all stored after the position was saved, with lower
  changes sent again after the duplicate window among them (a replay of that many after the window: the state database alone restored from an older
  backup, then the server restored to a newer one before the replay was over): the read back from the last message ends there and answers with the
  highest of what it read. And without a receipt the stream still stands by (`AckOn=Spooled` stores none of its own; or the stream lost the receipt's
  message), the read ends at the first change at or below the position, which hides a newer one behind a change sent again only if the source went back
  below its position after it was saved, for which a state from before it must have come back as well. A position saved with `AckOn=Spooled` keeps the
  receipt an earlier `Delivered` run (or a sink without the spool) saved, for good, and the read then goes back to that receipt, also once it has
  expired (to the stream's first message, or 100,000 messages of the database): each start reads up to the database's whole retained history,
  where one message would do. The answer is the same; the cost was not measured (read from the code; found by a review). Not changed: using the
  position as the bound instead would lose what the receipt is for, a stream that went back below its position. The model's destination reads back as JetStream does
  (`NewestChangeScan`, with the receipt as the bound), without the limit; it has whole-server restores or destinations that lose what they acknowledged,
  not both in one run.
* A spool switched from `AckOn=Delivered` to `Spooled` while it holds records the `Delivered` run wrote and the destination never acknowledged: a
  `Spooled` start keeps them (it cannot tell them from what a `Spooled` run acknowledged on its disk) and forwards them. A change the destination
  acknowledged after the last saved position and lost (power), which the source sends again from that position, is then stored after them, and a
  consumer that keeps a high-water mark passes over it. (With `AckOn=Delivered` such records are not forwarded.)
* A spool's drop is durable when the destination answers lost, before the engine has written the position back; when it does not (the stream cannot say
  what it holds, or the log's beginning cannot be read: the database is not taken over now) and the destination later answers that it has the receipt
  after all (a Postgres standby promoted behind, then the old primary back), the source goes on from its old position, and what a `Spooled` run had
  acknowledged on this disk of that database after what was delivered is in no stored message, with no gap. Not seen with JetStream, whose answer does
  not go from lost back to present in the cases read (read from the code; found by a review; not changed: holding the records back instead would hold
  every database behind them).
* `dropped.lmc` and `spooled.lmc` are written to a temporary file, fsync'd and renamed, or deleted, but the directory is not fsync'd: a power loss within
  seconds of the rename or the delete can bring back the older file (read from the code; found by a review; not changed: it needs a platform call that is
  not tested here). `cursor.lmc` is written the same way, where an older one means duplicates only. An older `dropped.lmc` or `spooled.lmc` means:
  * records are forwarded that must not be: those of a drop the older file does not have, or, with an older marker, records a `Delivered` run wrote and
    nobody acknowledged, out of order (the cases those files were made for);
  * and acknowledged records are dropped, with no gap. After a crash lost records a drop named, recovery clamps the drop and the database's next records
    get those sequence numbers; with `AckOn=Spooled` they are acknowledged at their fsync and its position is saved past them (its log may be released).
    A second power loss that brings back the file of before the clamp's rewrite, or before its delete, makes the next start pass over them and count them
    as delivered: in no stored message, and no gap (found by a review of the clamp, which shows it with the older file put back by hand; no power loss
    was made). The clamp narrowed the case (before it, the first crash was enough) and left this. It needs a file system that loses the rename or delete
    while a later fsync of a segment survives: by reasoning, not measured, ext4 with ordered data, XFS and NTFS normally commit the earlier change
    of the directory with that fsync.
* A destination that loses what it acknowledged while the spool acknowledges on its own disk (`AckOn=Spooled`): positions get no receipt of their own
  then (at most they keep one an earlier `Delivered` run saved), so nothing notices, and what the spool had delivered is in no stored message, with no
  gap (found with the pipeline model once it could lose then: 6 committed changes never delivered, no gap; the model as committed loses behind a spool
  only while it acknowledges on delivery). `AckOn=Spooled` relies on a destination that keeps what it acknowledged. The same after a switch to
  `Delivered`, until a position is saved with the destination's receipt: the stored position is still the `Spooled` run's, and a position is saved only
  once something new of the database is acknowledged (what the `Spooled` run left and the spool delivers now was acknowledged before), so for a database
  that stays quiet this lasts until its next captured change, not for a moment (read from the code; found with the model's
  random rules in a run of 800 cases: a change acknowledged by a `Spooled` run and saved, the switch, the destination restored from a backup without it
  before anything new was acknowledged: never delivered, no gap, on the code before as well; the model now loses behind a spool only once a position
  saved on delivery is stored). In the pipeline model also when the restored destination is up again while the `Spooled` run still forwards to it
  (a variant of its fixed case, not kept; 15 of 15 runs, with the log backed up 2 changes never delivered and no gap, without it the changes sent again
  stored after newer ones): the next start finds the receipt an earlier `Delivered` run saved lost, but what the `Spooled` run forwarded after the
  restore is the destination's newest change, behind its new end. With JetStream that run's sink checks every new connection against the newest message
  it found there (the receipt it checked at its start, or what it had acknowledged since; a run does not take over a database with a position before
  the destination answers): a lost connection is closed, what was queued on it fails, and the sink opens the next one itself and checks it before
  anything is sent over it, so it fails at the reconnect and forwards nothing behind the restored end; the model's destination makes no such check
  (read from the code; the sink's part is *measured* without a spool in front, `JetStreamSinkTests.A_stream_that_goes_back_behind_a_verified_receipt_is_noticed`: a stream put back from an older copy under a live sink fails it at the reconnect, and nothing more is stored). The Postgres sink checks, in every call before it commits, that the receipts of its streams are not behind what it acknowledged, and fails for good when they are (read from the code). The fixed case keeps the destination down until that run has ended:
  what it left is then still in the spool, which the hold at start is for.
* A snapshot put back with the memory of the machine (a VM snapshot with memory): SQL Server does not start again, so a run that outlives it is not
  ended by that; its next read is refused while the log ends before its position (`50004`, the run ends and the next one compares), which the miner
  normally tries within milliseconds, but a run that reads again only after the applications wrote past its position reads on. Not modelled.
* A failover of an availability group whose new primary lacks what was published (*Availability groups and failover cluster instances*, below): a server
  that went back, for which the comparison above is meant, but neither it nor anything else of logminer is tested with a group. Logged as not supported,
  once per database and process (at the first check that finds it: every run checks at its start and every five minutes).

The double restore and a position kept elsewhere were not covered before (found by a review, and the first with the model's random rules once they
could use a copy twice): the destination was asked for the newest change of the database, not of the identity, and below the position nothing was
compared; and a capture that outlived a restore read on when the log had grown past its position. *Measured* with the fix:

**The same backup restored twice** (`The_same_backup_restored_twice_loses_no_change_silently`: the real service and NATS, a docs/nats.md consumer; the
lab copied, changes, the copy put back, changes published under the generation that start made, the copy put back a second time, 45 changes). Before
the fix (*measured* by the review's probe): the second time the stored position was of the first identity and the stream's newest change of the database
was of the generation, so nothing was compared: **42 of the 45 changes were in no stored message**, the consumer passed over 3, no gap. With it: after the
first restore 0 of 30, after the second 0 of 45 changes in no stored message; each restore noticed (a `Broken` gap with a load; the second time because
the destination holds a message of another identity of the database after everything of the stored one), three identities in the stream, no id or position
for two changes, the consumer passed over nothing and its copy is the table.

**A position kept elsewhere whose last transaction published nothing** (`A_position_kept_elsewhere_whose_last_transaction_published_nothing_loses_no_change_silently`:
the engine with a store that does not go back; the lab copied at T0, 10 rows and a transaction that published nothing to T1, the engine stopped, the copy
put back, 60 rows written before it starts again, the log past the position again; with the same work done again after the restore, so that the same
transaction commits at the position, and without). Before the fix (*measured* by the review's probe): with the same work again **10 rows written
after the restore were never published**, no gap; without it 70, and the stream faulted with 9003 for ever. With it, both ways: noticed (without the
same work, the position's own transaction is not in the log at its commit; with it, the transaction of the destination's newest change committed at
another time), a `Broken` gap and a new generation, every row written after the restore published, no id or position for two changes, nothing passed
over; the consumer's copy differs from the table only in the 10 rows of the lost history, which the load deletes (the engine alone, without loads, in
this test).

### Availability groups and failover cluster instances

**Not supported yet.** logminer is built and tested for a single instance: neither an Always On availability group (AG) nor a failover cluster
instance (FCI) is in its design or its tests, and the lab has neither (one container: `IsHadrEnabled` 0, `IsClustered` 0, *measured*). Nothing in this
section was measured here. What is quoted or marked *(Microsoft)* is from Microsoft's documentation, with the page; the rest is read from logminer's code.

**What logminer does today.** It notices and says so; it refuses nothing and changes nothing of how it captures. After the lease and the take-over, and
then every five minutes while the run lasts, a task of the run's own sends one statement of master on a connection of its own (`AvailabilityGroupCheck`):
`SERVERPROPERTY('IsHadrEnabled')`, `SERVERPROPERTY('IsClustered')`, and the databases whose `sys.databases.replica_id` is not null (in a group on this
replica). Each check looks at the databases of that moment: those captured, those to be captured that cannot be opened now, and those included that are not
online (recovering, restoring, offline, read-only) whose CDC is enabled. `sys.databases.is_cdc_enabled` says that without opening the database (*measured*
on the lab: 1 for a CDC-enabled database that is OFFLINE, RESTORING or READ_ONLY, 0 for one without CDC that is OFFLINE; a RECOVERING one was not made here,
not measured). One without CDC is never captured,
whatever its state, and is not checked (found by a review: an archive without CDC in a group would have been reported and counted as one of logminer's).
Then:

* such a database or the state database in a group: an error naming it, `<database> is IN AN AVAILABILITY GROUP, which logminer does not support yet`, with
  the reason in a sentence and a pointer here; once per database and process;
* `IsClustered` = 1: a warning, once per process (below);
* `IsHadrEnabled` = 1 with nothing of logminer's in a group: an information line, once per process;
* `logminer_databases_in_availability_group` counts those databases, and the state database, in a group at the run's last check
  ([monitoring.md](monitoring.md)). No alert rule.

The check has a timeout of its own over the whole of it (10 s, connection included) and ends then even if the client library does not; the run neither
waits for it nor can be ended by it. A check that fails is a warning, `could not check for availability groups: ...`, once until a check answers again; it
is tried again after a minute, and the gauge is not reported until a check of the run answers (*tested*, `AvailabilityGroupTests`, with the statement
replaced by one the server refuses and by one that does not come back: the run starts without waiting and publishes before and after). A database that
joins a group during a run, or comes online in one, is reported at the next check, within five minutes. Found by a review: asked once at the start of a
run, a database added to a group later (which needs no restart, unlike enabling Always On) was not reported in that run, nor was a database still
recovering when the run began (after SQL Server started again, or a failover), which was captured minutes later; and a new run reported the run
before's count until its own check answered.

**Why a group is not supported.** logminer reads the log with `fn_full_dblog` and releases it with `sp_repldone` once its positions are durable, without
regard to what the secondary replicas have hardened. In synchronous-commit mode the primary writes a log record to its log and sends it to the
secondaries at the same time, and "once a log record is written to the transaction log of the primary database, the transaction can be undone only if
there's a failover to a secondary that didn't receive the log"; in asynchronous-commit mode a forced failover loses what the primary had not sent, and
"some or all of the new primary databases might be lacking recently committed transactions" *(Microsoft,
[availability modes](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/availability-modes-always-on-availability-groups))*.
logminer can read and publish such a transaction before any secondary has it. After a failover to a replica without it, the stream holds changes the new
primary never had, and the new primary writes other changes at the same log positions: positions, and message ids made of them, that consumers have
seen come back for other changes. That is a server that went back (*A whole-server restore*, above), which every run's start compares; for a group it
is untested. A failover ends the connections (below); a run whose worker then reaches another instance sees another SQL Server start time and ends as
for SQL Server starting again, and the next one compares every database before anything is sent (read from the code, not tested).

**What supporting groups would take** (none of it built; from Microsoft's documentation and the code, not measured):

* **Read only from the primary.** The log is released (`sp_repldone`) and truncated on the primary; "a secondary database can't be a publisher"
  *(Microsoft, [replication, change tracking, change data capture and availability groups](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/replicate-track-change-data-capture-always-on-availability))*,
  and a readable secondary is read-only and behind: it is no source.
* **Publish only what the secondaries have hardened, as replication's Log Reader Agent does in a group.** By default "the log reader doesn't process log
  records that haven't already been hardened at all availability group secondary replicas", asynchronous ones included; with trace flag 1448 it moves on
  without the asynchronous ones, but "always waits for the synchronous secondaries whose synchronization state is `SYNCHRONIZED`" and "doesn't go beyond
  the minimum acknowledged Log Sequence Number" of them; the flag is instance-wide, global only, and takes effect without a restart *(Microsoft, the page
  above, and [trace flags](https://learn.microsoft.com/en-us/sql/t-sql/database-console-commands/dbcc-traceon-trace-flags-transact-sql))*. The price
  Microsoft names: with one primary and one secondary, after a failover the log reader does not move forward until the secondaries are back or removed
  from the group. `fn_full_dblog` knows nothing of this bound, so logminer would have to keep behind it itself. `sys.dm_hadr_database_replica_states`
  has a candidate, `last_hardened_lsn` ("the minimum of the hardened LSN across all the secondary databases" on a synchronous-commit primary, NULL on an
  asynchronous-commit one), but it is a log-block id padded with zeroes, not an LSN, and its values "have only local relevance" *(Microsoft,
  [sys.dm_hadr_database_replica_states](https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-hadr-database-replica-states-transact-sql))*:
  whether it is a sound bound for a reader that is not the log reader is not known here. The doorbell's latency would grow by the secondaries'
  acknowledgement.
* **The state database in the same group,** so that the positions, receipts, gaps, requests and the lease fail over with the data they describe. The
  lease, an application lock, ends with the old primary's session. Microsoft notes that "cross-database consistency across databases within the
  availability group might not be maintained on failover" *(Microsoft,
  [forced failover](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/perform-a-forced-manual-failover-of-an-availability-group-sql-server))*:
  the state database and a captured one may not go back by the same amount.
* **Connections through the listener, and the reconnect.** "During a failover, when the primary replica changes, existing connections to the listener are
  disconnected and new connections are routed to the new primary replica"; `MultiSubnetFailover=True` is recommended "for both single and multi-subnet
  connections to availability groups listeners and to SQL Server Failover Cluster Instance names" *(Microsoft,
  [connect to a listener](https://learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/listeners-client-connectivity-application-failover))*.
  logminer starts its runs over by itself; `LogMiner:Sql:Options` can carry the keyword ([kubernetes.md](kubernetes.md#sql-server)), not tested with a listener.
* **A forced failover with data loss handled as a server that went back.** `FORCE_FAILOVER_ALLOW_DATA_LOSS` makes a secondary the primary with what it
  had, and the other secondaries, the former primary included, are suspended until resumed *(Microsoft, forced failover, above)*. The reconciliation
  that a whole-server restore uses (positions and receipts against the log and the destination, a gap and a new generation per database that went back)
  is what would have to notice it, database by database; tested for a restored server, not for a group.
* **A log hold in a group.** The primary's log is also kept for the secondaries: `log_reuse_wait_desc` `AVAILABILITY_REPLICA`, "a secondary replica of an
  availability group is applying transaction log records of this database" *(Microsoft,
  [the transaction log](https://learn.microsoft.com/en-us/sql/relational-databases/logs/the-transaction-log-sql-server))*, and truncation is delayed
  while a secondary database is suspended *(forced failover, above)*. SQL Server names one wait reason only; `logminer_log_wait_databases` counts this one
  as `other`, and the held-size numbers and the bookmark's release count REPLICATION only (`LogHolds.Reason`, read from the code), so log held for a
  secondary shows only in the fullest log and the wait count.
* **No CDC capture job on the new primary.** Microsoft's guidance for CDC in a group is to create the capture job on the new primary after a failover
  (`sp_cdc_add_job`, the replication page above). With logminer that job would release the log behind its back: a foreign release (*Gaps*, above).

**A failover cluster instance** is one instance on shared storage. In a failover "all respective SQL Server services in the resource group are stopped on
the active node", the resource group moves, "the new resource group owner starts its SQL Server services", and clients reach it under the same virtual
network name *(Microsoft, [failover cluster instances](https://learn.microsoft.com/en-us/sql/sql-server/failover-clusters/windows/always-on-failover-cluster-instances-sql-server))*.
To logminer that is SQL Server starting again on the same disks: the lease ends with the instance's sessions, a run that outlives it ends when it sees the
new start time, and the next one compares every database with the destination before anything is sent (*A whole-server restore*, above; SQL Server
killed and started in the lab container is *tested*, `WholeServerRestoreTests`). On a cluster that is not tested (the time a failover takes, the virtual
name, `MultiSubnetFailover`): hence a warning, not an error. The warning relies on `SERVERPROPERTY('IsClustered')` alone. Under Pacemaker on Linux the
instance is not aware of the cluster, which manages it from outside; what `IsClustered` says there is not measured, and an FCI there may not be reported.

### Heartbeats
Optional, off by default (`Heartbeat:IntervalSeconds`; Debezium's nearest is `heartbeat.interval.ms`, which works otherwise:
[below](#debeziums-heartbeats-and-where-logminer-differs)): a database's stream says how far it has read, also when
nothing of it changes, and a consumer or an alert can tell a quiet database from a stuck one. The claim of a heartbeat: *the log was read through LSN X by
a read that began at T, and every change committed at or before X that is published at all was acknowledged by the destination before this message*.
That is progress, not completeness: what is inside a recorded gap is not published. The format and how to use it: [nats.md](nats.md#heartbeats).
* **Sent from the pump, not from a timer.** Only at the end of a pump is it known what was read and that all of it was acknowledged, and a reader that is
  stuck or faulted then goes silent by itself, which is the alarm. A heartbeat goes out after a read that reached the end of the log on disk, with
  nothing ready or being prepared, not during a `Latest` catch-up and not while that holds for its start point (nothing is promised before it is
  durable), and at most once per interval. The interval is counted from the last try, not the last success, so a destination that refuses heartbeats is
  not asked at every pump. The engine reads a database whose heartbeat is due even if its log was not written (the sweep comes every 30 s; an
  incremental read costs 0.09 ms), spread over the interval as the sweep is: no more per tick than twice the number that reaches every database
  once per interval, so databases that are due together (at a start, after an outage) are reached within half an interval, not queued in one tick
  (*tested*: `HeartbeatScheduleTests`). The interval is at most an hour. A transaction whose commit had completed before a heartbeat's read began is at
  or before its LSN (*tested* on the lab, `HeartbeatEngineTests`). The model checks that `read_at` is when the read began (a stamp taken later differs on
  its clock) and that `last_commit_lsn` is the newest change at or before the lsn that the capture saw acknowledged, not an older one (found by a review:
  neither was checked so that a wrong one failed).
* **Made once its data is acknowledged, on a key of its own, and not waited for.** It is stored behind every change it speaks of because it is made
  only after those are acknowledged. Its key (`<db>/_heartbeat`) is no change's, and the pump hands it over and goes on: a heartbeat that is refused, or
  that nobody ever answers, can neither hold up a worker nor fail a change. *Measured* (`HeartbeatEngineTests`, lab): six quiet databases sending a
  heartbeat every second to a subject the account may not publish to, and the changes of a seventh reached the stream in 0.013 to 0.024 s, as with
  heartbeats that are answered (0.016 to 0.022 s), over one connection; before, each such heartbeat held a worker for the acknowledgement timeout and
  then took the connection with every database's changes in it (the review measured 9 to 12 s). A database has at most one heartbeat unanswered, and
  is not read for the next while it is; what became of one is counted when that comes (`logminer_heartbeat_failures_total`) and **never faults the
  stream**. A change committed later may be stored before it. It is never a receipt, never the newest message a new connection is checked against,
  never an event, transaction or load, and its acknowledgement moves no position (*tested*: the pipeline model, with a destination that never answers
  some heartbeats; JetStream).
* **Not through a spool.** A spool forwards strictly in order, so a heartbeat the destination refuses would hold up every database behind it. With
  `AckOn=Delivered` heartbeats go to the destination directly: what came before them was acknowledged because the destination has it. With
  `AckOn=Spooled` an acknowledgement only means "on this disk", the claim would be false at the destination, and heartbeats are off (a warning at start;
  the spool refuses them). A spool that a run with `AckOn=Spooled` left records in keeps them when it is started with `AckOn=Delivered`, and delivers
  them; their streams moved on behind them, so it refuses heartbeats until they are delivered (found by a review: a heartbeat overtook them; *tested*:
  `HeartbeatTests`, and the model, which changes `AckOn` at restarts).
* **JetStream** keeps the newest heartbeat of each database where the stream allows roll-ups: heartbeats then carry `Nats-Rollup: sub`, on a subject
  that can never be a table's (it has another number of parts, or the service does not start: a roll-up purges the rest of its subject). Whether the
  stream allows them is read at every connect, at every audit, about once a minute while heartbeats are sent, and at once when a roll-up is refused, so
  an edit of the stream either way applies to the next heartbeats over the same connection (found by a review: it was fixed per connection, and an edit
  that took roll-ups away silenced every database; *tested*). A subject the stream does not capture, a roll-up it rejects, or no answer by the deadline
  (a subject the account may not publish to, or one the stream does not capture while somebody listens on it) fails that heartbeat alone, and the
  connection stays: a heartbeat's lane is never a change's, and one sent late still says nothing untrue (*tested*). What a stream that allows roll-ups
  allows everybody who may publish to it (*measured*, nats-server 2.15.3): one message with `Nats-Rollup: sub` purges its subject, a table's too, and
  one with `Nats-Rollup: all` the whole stream. The audit looks at the newest acknowledged message of each database only, so it notices such a loss only
  when one of those is among it (`THE LOG OF <n> DATABASE(S) IS NOT RELEASED`). So a stream logminer creates allows roll-ups only when asked (`AllowRollup`, off by default;
  found by a review: every stream it created allowed them, heartbeats on or off), and then nobody but logminer may publish there. Without roll-ups the
  stream keeps every heartbeat: about 520 bytes each (*measured*, nats-server 2.15.3, file storage), 0.9 GB a day for 1,200 databases at 60 s.
* **The action query** (`Heartbeat:ActionQuery`, Debezium's `heartbeat.action.query`) runs a statement in every captured database once per interval, on
  a connection of its own, in the database's context with its identity checked as for every other statement there, with a command timeout. Failures
  are counted and logged once a minute at most, never fatal. It never leaves a transaction open for the next database (found by a review: one that
  failed or timed out inside its transaction left it open on the reused connection, and every later database's statement ran inside it, committed
  nothing and held its locks): it runs with `XACT_ABORT`, a transaction it leaves open without an error is rolled back and counted as a failure, and
  after any failure its connection, which is not pooled, is closed, which ends whatever a timeout left (*tested*: `HeartbeatActionQueryTests`). With a
  CDC-enabled table it makes quiet databases publish changes, which also keeps their bookmarks fresh (*Bounded*, above). It writes to every captured
  database.

#### Debezium's heartbeats, and where logminer differs

Read on 2026-12-08 in [debezium/debezium at 878eb3b](https://github.com/debezium/debezium/tree/878eb3b7e88e436f60c5a38d0e99daabaf914538) (main): the
package `io.debezium.heartbeat`, which is in `debezium-connector-common` now, not in `debezium-core` (`Heartbeat`, `HeartbeatImpl`,
`HeartbeatFactory`, `DatabaseHeartbeatFactory`, `DatabaseHeartbeatImpl`, `CompositeHeartbeat`); `EventDispatcher`, `SchemaFactory`,
`AbstractTopicNamingStrategy` and `CommonConnectorConfig`; the SQL Server connector's `SqlServerConnectorTask`,
`SqlServerChangeEventSourceCoordinator`, `SqlServerStreamingChangeEventSource` and `SqlServerPartition`; the PostgreSQL connector's
`PostgresStreamingChangeEventSource`; and the sources of the two connectors' documentation
(`documentation/modules/ROOT/pages/connectors/sqlserver.adoc` and `postgresql.adoc`: the heartbeat properties, PostgreSQL's *WAL disk space
consumption*), not the rendered site. Nothing of it was run.

* **One heartbeat topic per connector.** `heartbeat.interval.ms` (0: off, the default) sends to `<topic.heartbeat.prefix>.<topic.prefix>`, by default
  `__debezium-heartbeat.<topic.prefix>`, or to `topic.heartbeat.name`, which several connectors may share. The record's key is a struct with
  `serverName` (the `topic.prefix`), its value one with `ts_ms` (when it was made), in partition 0; besides, as every Kafka Connect source record, the
  source partition and offset it was made with (a SQL Server database's: `{server, database}`), which go to Kafka Connect's offsets, not into the
  message. It names no database and no position for a consumer.
* **A timer, looked at from the connector's loop.** `emitWithDelay` makes one when the interval has passed since the last one, and none while there is
  no offset yet; it is put into the queue of change events, behind those read before it. The SQL Server connector asks after a poll that found no
  change, after a query of the change tables that returned nothing, and after every change event it dispatches; its documentation says heartbeats come
  only with polls (`poll.interval.ms`). The PostgreSQL connector asks after a read of the replication stream that returned nothing and after every
  transaction's commit message. The timer is one per task: the SQL Server coordinator polls the databases of a task (`database.names`) in turn with
  one dispatcher, so after an interval the heartbeat goes to whichever database asks first, not to each (read from the code). A heartbeat is made when
  the connector has *read* something, not when the destination acknowledged it.
* **What it is for**, in their documentation: to move the offset. SQL Server: a database whose captured tables do not change for long has its offset
  in Kafka committed rarely, and a restart sends many change events again. PostgreSQL: with changes only outside the captured tables no offset is
  committed and the replication slot's confirmed LSN does not move, so WAL is kept; a heartbeat lets the connector send the newest LSN to the
  database. How Kafka Connect commits those offsets: not read.
* **The action query** (`heartbeat.action.query`) runs right after a heartbeat (`CompositeHeartbeat`), on a JDBC connection the connector gives it
  (`DatabaseHeartbeatImpl`; the SQL Server connector a new one): a statement that writes to a heartbeat table, so that a low-traffic database has a
  change of its own whose LSN the connector receives and acknowledges (PostgreSQL: a low-traffic database next to a busy one on the same server, whose
  WAL the slot otherwise holds; the table must be in the publication). A failure goes to the connector's handler and is then logged; the SQL Server
  connector's handler throws a `DebeziumException` ("Could not execute heartbeat action query"), before the log line. What the task does then, and in
  which database the statement runs when one task captures several: not read.

Where logminer differs, on purpose:

* **Per database, on the database's own subject.** Every heartbeat names its database, incarnation and position (`source.lsn`, `last_commit_lsn`,
  `read_at`), so a consumer can tell a quiet database from a stuck one, and a dead man's switch is a subscription per database or per server
  ([nats.md](nats.md#heartbeats)); `logminer_heartbeat_stale_databases` counts those that went silent. With 1,200 databases one heartbeat per
  connector could not say which one stopped, and one timer per task would not reach each of them every interval.
* **Made from the pump after acknowledgements, not from a timer after reads.** Debezium's heartbeat moves an offset; logminer's is a statement to
  consumers: every change committed at or before its LSN that is published at all is in the stream before it. That can only be made after the
  destination acknowledged those changes, at the end of a read that reached the end of the log, which is also what makes a stuck or faulted stream
  fall silent by itself. Its acknowledgement moves no position (above): positions are saved from the acknowledgements of changes, and the log is
  released from those.
* **Never through a spool with `AckOn=Spooled`.** There an acknowledgement means "on this host's disk", and the claim would be false at the
  destination; heartbeats are off, and a spool that holds such records refuses them until those are delivered. Debezium's heartbeat goes into the
  queue with the change events and claims nothing about them.
* **The action query** runs in every captured database once per interval (Debezium: one statement per heartbeat, on one connection), in the database's
  context with its identity checked, with a timeout, and is never fatal: failures are counted (`logminer_heartbeat_action_failures_total`,
  [LogMinerHeartbeatActionFailing](monitoring.md#logminerheartbeatactionfailing)) and logged, and it never leaves a transaction open. Its purpose is
  the one Debezium's PostgreSQL documentation gives it, on SQL Server: a quiet database gets a captured change, so its position and its bookmark move
  and the hold check can release its log (*Bounded*, above). It is not needed for a heartbeat: logminer sends those for quiet databases too.

## 4. Historical loads (snapshots)

Watermark chunking, as in Netflix DBLog, run inside each database's ordered stream. No long transaction, no second pipeline, and no
table lock, except for a chunk read again three times in a row (below):

1. One round trip reads the log end **L**, then `TOP (n)` rows after the last key `WITH (READCOMMITTEDLOCK)`, then the log
   end again (**H**).
2. While the stream decodes transactions committed in **[L, H)**, chunk rows whose key they touch are dropped. The stream
   carries a newer image of those rows.
3. When the stream reaches H (the first transaction committed at or after H, or the end of the log), the remaining rows are
   emitted as `op: "r"` events in stream order.

A load is announced and concluded in the stream, on the table's subject, by events `op: "l"` with no key and no images:
`"load": {"id", "phase": "begin" | "end", "rows"}`. The begin comes before the first chunk is read, so **every row the table has at the end was
loaded or changed between the markers**: what a consumer holds besides does not exist any more (deletes that were lost in a gap). `rows` counts the
loaded rows; when fewer different keys arrived, the load is not whole and says nothing. A chunk whose acknowledgement was lost is read again, also
behind the end. A load that starts over (restart, fault) begins again with the same id. Consumers ignore operations they do not know.

**Why it is exact:** a row read at time *t* reflects every commit completed before *t*. A key with no commit in [L, H) has the
same value at H. A key with a commit in [L, H) is superseded by that commit's event. Locking read committed is forced because
an RCSI version can lag a commit whose log record is already written. Fully durable commits are required as well.

* **Resume and failure:** the resume key advances only after the sink acknowledges a chunk's rows. Any fault re-reads the
  chunk, and snapshot rows are idempotent upserts. Snapshot rows never move the stream checkpoint.
* **Read again where the changes cannot say which row stays:** when a transaction in [L, H) brought a row onto a key and a row left that key later
  in it, the chunk is read again (as for a change whose key is not known). On a heap, two rows alike that exchange their keys publish what one row
  moved there and back publishes, an alike shift what one row moved on twice, a `MERGE` that inserts (or moves) a row alike the one it deletes what an
  insert (a move) deleted again: a consumer whose copy lacked the rows ended without one, and nothing said so (a review of heapkey; before, the
  consumer recipe said only the alike exchange could not be told). Read again, the chunk's rows come after those changes. Where the key is the
  clustered index (`sys.indexes`: the key's index is index 1) only where the key is among the chunk's rows, or the transaction shows a key that is not
  the clustered index (a `u` that moves a row, or a second row arriving on a key before one left it): two rows never share a clustered key and a scan
  in key order meets each key once, so inserts and deletes of keys the chunk did not read never hold a load up. Where it is not (a heap, a table
  clustered on other columns), for every such transaction in [L, H), whatever the chunk read: the row that comes onto a key and the row that leaves
  it are two rows at two places, and a scan in physical order (a table scan and a sort, an ordinary plan for `TOP (n) ... ORDER BY` on a heap) can
  pass the place of the one before the transaction and reach the place of the other after it, meeting neither, so the chunk lacks a key the table
  had all along. Found by a review of 40ff5e8 (by reading, and a model of the scan); *measured* on the lab (CU28 on Linux,
  `LoadReadAgainTests.A_chunk_whose_scan_met_neither_row_of_a_key_a_MERGE_replaced_is_read_again_and_the_copy_has_the_row`): a `MERGE` on a heap
  inserts a row 2 alike the row 2 it deletes, logged insert first; the new row lands in a free slot of a page the scan has passed, the scan waits for
  a lock on the next row of that page, the old row is on the next page and gone when the scan comes to it. The chunk had 302 rows and no key 2, the
  table 303; on 6b33963 the chunk's rows went out and the docs' consumer, whose copy began empty, ended without row 2, without a word. Now the chunk
  is read again and the copy has it. Before, such a chunk was read again only where it held the key (`LoadChunkTests`; *measured* in
  `KeyChangeTests`: the first loads of the heap and of the table clustered on another column are read again, those of the clustered key and of the
  unique column not, as now).
* **A chunk read again too often:** a table where such transactions commit during every reading would not get on, and since a database loads one
  table at a time, neither would the tables queued behind it, nor the loads of later gaps; a restart starts the load over and meets the same table.
  Before, nothing said so: each reading was discarded and the chunk read again at once, with nothing to see but a request staying `running` (a review
  of 40ff5e8; `A_load_ends_when_its_chunks_are_read_again_at_every_reading_that_does_not_lock_the_table` fails on 6b33963: the load did not end in
  10 s). Now the first reading discarded is read again at once, the second after the retry delay (1 s), and after three in a row the chunk is read
  under a shared lock on the table, taken before L is read and held until after H (`TABLOCK, HOLDLOCK` in a transaction, `DEADLOCK_PRIORITY LOW`):
  every transaction that changed the table committed before L, none commits before H, and nothing makes that reading be read again. Its cost: the
  table's writers wait for one chunk's reading. The lock waits 1 s at most (a request that waits holds up the writers that ask after it); one that
  times out fails the reading as any failure does, with the backoff, and after about half an hour of them the table's load fails, the request ends
  `partial` (or `failed`, when no table of it was loaded), and the log says so (an error). No row is given up on the way: a chunk is emitted only
  from a reading nothing voided. After a fault (the destination down, say) the chunk is read again without the lock the first time, and locked
  again only if that reading is discarded too: before, the count survived the fault and every retry took the lock for a chunk nothing
  acknowledged (a review; `After_a_fault_a_chunk_is_read_without_the_table_lock_before_it_takes_it_again`). What an operator sees:
  `logminer_load_chunks_read_again_total` and `logminer_load_chunks_read_locked_total` move, and the log has warnings naming the database, the
  load and the table: a chunk read again, at most one line a minute per load and table; the first chunk of a load read under the lock, once per
  load and table; and a reading that fails, the first time in a row and every tenth, with the error and whether it waited for the lock
  (monitoring.md, *Historical loads*). Before, the limit was per database, nothing said a chunk was read under the lock, and a failed reading said
  nothing at all: a locked reading that waited behind a long transaction held the writers up at every attempt for half an hour, the counters
  standing still (a review; `A_chunk_read_under_the_table_lock_and_a_reading_that_fails_are_said_in_the_log`). Nothing to do for a load that gets
  on; a table whose writers cannot spare the lock is loaded when it is quieter (request it again).
* **Errors:** a failing chunk read (lock timeout, dropped table) never faults the stream. The load retries with backoff and
  fails on its own after 5 consecutive failures (about half an hour of what the server reports: locks, deadlocks, maintenance). A load that
  did not deliver everything is an error in the log, not information.
* **Keys:** of any type, also nullable (unique clustered index), in any code page, with half surrogate pairs: sent to the server as stored, and
  compared exactly (a key compared without its fraction of a second used to drop untouched rows). A table with a row-level security filter, or
  masked columns the login may not see, is refused: the stream has every row.
* **Requests:** `logminer.dbo.snapshot_requests` (one table, every table, or `'*'` databases), with progress and status
  written back. `CaptureEngine.RequestSnapshot` does the same from code.
* **Identical encoding:** snapshot values are converted to the CLR types the log decoder produces. `money` keeps scale 4 on
  both paths, and text is read as bytes and decoded like the log's. A real-engine test asserts that every snapshot row is byte-identical, as
  JSON, to the row's stream image. Off-row LOBs, `xml` and legacy LOBs are values in a load and unavailable in the stream.

### Comparing tables with the stream
`logminer-verify` (`src/LogMiner.Verify`) reads the stream as a consumer would, and nothing else: no SQL Server, nothing written, no acknowledgements.
* **Chain:** the before image of every update and delete must be the row as the stream left it; an inserted key must not be there.
* **Load:** every row of a historical load must be the row the stream has built, what the load does not mention must not be there, and its count must
  arrive. So requesting a load compares the whole table with the stream, at its place in the stream, without stopping the writers.
* Rows are kept as hashes (100-260 bytes each in that test), exit code 1 for any difference. Before a table's first load has ended, so are the keys
  the stream emptied (below): 36.8 bytes per key (*measured*, a million `int` keys deleted while the first load ran), at most `--emptied-keys` per
  table (1,000,000 by default: about 37 MB) and `--emptied-keys-total` for all tables together (10,000,000 by default: about 370 MB). A table whose
  last load is older than the stream (`MaxAgeDays`, 7 days by default: the usual case in a stream that is not new) keeps them for the whole run, so
  per table alone the memory had no bound: 1,200 databases with a queue-like table each and a million deletes each in the stream would hold about
  44 GB, in the capture pod's memory when run there (a review of fix4, by reading; the total is not measured across tables). `kubectl exec` runs
  it inside the pod's memory limit: give the total room there, or run it elsewhere.
* *Measured* end to end (`StreamVerificationTests`: SQL Server, engine, NATS; writers, key changes of clustered keys, rollbacks, a column added, a
  restart, three loads): 5,507 messages, all three tables verified; **600 of 600** events taken away one at a time are noticed.
* *Measured* on the streams of `KeyChangeTests` (the capture and the encoder over SQL Server with TDE on; the stream as handed to the sink, not
  through NATS): key changes of a heap and of a table clustered on another column, each with a nonclustered primary key (`u` with two keys: one row,
  two rows exchanging keys, two alike rows doing so, a key changed and changed back, an insert whose key changes, a shift; a `MERGE` that moves a
  row onto, or inserts one on, the key of a row it deletes), beside the same on a clustered key, a unique column that is not the key and off-row
  values. Every table verified, no difference: from a copy built through the stream, from rows the stream never saw changed before the first load,
  and changed while the first load read them; each of the 58 changes of the first taken away one at a time is noticed. Two false differences were
  found on these streams. With the "may not be there" state below taken out (9baae53 reverted for one run), the stream of the last gives a false
  `LoadRowNotInStream` for the row that alike rows exchanged onto, on the heap and on the other table: that state is what keeps it clean. And the
  `MERGE` that inserts a row onto key 2 before it deletes the row that had it (a hash join) gave, on rows the stream never saw, a false `BeforeImage`
  for that delete and then a false `LoadRowNotInStream` for row 2: the verifier allowed for a row that may be there unseen only after a `u` onto a
  key nothing was known about, not after a `c` (138aaa9; tests in `StreamVerifierTests` that fail before).
* About 120,000 messages/s from a local NATS server and 82 bytes per row of five columns (*measured*, a million rows). Remembering emptied keys
  changed neither (*measured* alternately with the version before, six runs each: 124,000-144,000 messages/s before, 129,000-138,000 after, 81.7
  bytes per row both); a delete of a million rows the stream never showed, while the table's first load runs, goes at 1.00-1.04 million deletes/s
  instead of 1.13-1.15 million and holds 36.7 bytes per key.
* It cannot tell: what happened before a table's first whole load (on a clustered key too: a change lost between an insert and the next change of
  its row in one transaction shows when the load that ran meanwhile ends, or with no load running at the end of the first one, as a
  `RowNotInLoad`, not at once as at 826b5bd, since the stream does not say the key is the clustered index and a heap's `MERGE` logs its insert
  first; before a review of fix4 it showed only at the next load or at a later insert there, and with one load never, on the stop rule's "unless"
  side; `A_change_lost_between_an_insert_and_the_next_change_of_its_row_during_a_load_is_told_when_it_ends`. Told at once, as at 826b5bd, for the
  tables named with `--clustered-keys` (`A_change_lost_after_an_insert_on_a_key_the_verifier_is_told_is_clustered_is_told_at_once`): the
  envelope stays as it is, so the operator says which tables those are; a heap named there gets the false difference of that `MERGE`), tables
  without a key, a lost update that a later one hides in columns that are
  unavailable or were retyped in between, a delete that is missing at the very end of the stream (reported as undecided until the next message), a
  change lost on a key it emptied while a table that emptied more keys before its first load ended than it remembers was not fully checked (it
  says so, below). A load whose begin marker is not in the stream (lost, or begun before the stream's first message: it cannot tell which) compares
  nothing at its end and makes no state complete, as nats.md's recipe ignores such an end; its rows are still compared with the rows the state has,
  so a delete it would have shown waits for the next whole load: a comparison is lost, not an event (the report counts such ends,
  `loads_without_begin`; `A_load_whose_begin_is_lost_compares_nothing_at_its_end_and_the_next_load_does`). A begin lost when a load starts over
  leaves the first begin of that load open, and its end compares since then, which takes in more than the lost begin would have. Nor,
  before a table's first whole load has ended, whether a row stays on a key that a row moved onto while a row with the same values left it in the
  same transaction: two rows that exchange their keys in one statement, and one row that moves there and on in two, publish the same changes
  (*measured*, `KeyChangeTests`). That one row is kept as one that may not be there until a load reads its key, a change says which, or a load
  ends; a lost delete or insert of it in between shows only if a value differs. A load that ran while the transaction committed says which when
  it ends: the miner reads a chunk again where a transaction committed while it was read brought a row onto a key and a row left that key
  (section 4, since d706328), so the load reads such a key after the transaction, or read it before, when the row was there already and so not
  unseen; a row in doubt that this load did not read was not there, and goes. So the doubt never outlasts the load it arose in, and after a
  table's first load none is left but a row that load's end reported (below) (a review of fix4, on the stop rule's "unless" side: before, it outlasted the first load until the next one
  ended, a lost insert of a row alike on the key in that time, then that row's delete or the next load's row of it, passed, and the table could
  end verified, where 826b5bd reported a `RowNotThere` or a `LoadRowNotInStream`, also where no history publishes the stream at all, as
  `u2y>1y u3y>2y u1y>2y u2y>3y` on rows the stream never showed, where a statement must end between the two changes of one row;
  `Whether_a_row_stays_where_a_row_came_and_left_as_itself_during_a_load_is_told_when_it_ends`). The same holds for a row inserted (or moved)
  onto a key nothing was known about that stays only because the row unlike it that left the key in its transaction was taken for one there
  unseen (the `MERGE` below): a load that ran meanwhile and did not read it says the table does not have it, or the arrival of the row that left
  is missing; its end reports a `RowNotInLoad` and keeps the row as one that may not be there, so the next load tells which without a second
  difference. The property's generator (`Sim`) reads a chunk again after such a transaction whatever the chunk read, the miner's rule for a key
  that is not the clustered index (its tables move rows and `MERGE` as heaps do; the clustered rule, no second reading where the chunk lacks the
  key, is not generated), and its oracle takes the same knowledge from a load's end; but the generator rarely makes these shapes (in 88,500
  damaged histories of a differential, scratch: the supposition once, the doubt that outlasted a load never), so `Nothing_is_missed` hardly asks
  for them: the stories of `StreamVerifierTests` do (mutants of either rule die only there). This rests on the miner, and the miners differ:
  master (31aad1e) reads a chunk again only for a change whose key is not known, 40ff5e8 also where the chunk holds a key such a transaction
  brought a row onto and took one from, d706328 for every such transaction on a key that is not the clustered index. On a stream from master,
  every alike exchange or `MERGE` that inserts first, on a heap, that commits while the chunk of its key is read during a load gives a false
  `RowNotInLoad` (the supposition) or a false `LoadRowNotInStream` at the next load (the doubt); from 40ff5e8 on, only where the scan met neither
  row (section 4); from d706328 on, none. A stream keeps 7 days (`MaxAgeDays`), so for that long after the miner is upgraded from master a
  verifier of this version can report such a false difference on the part an older miner wrote (before this change it said nothing there: no
  false difference, and no loss told). The doubt arises once for each row that comes onto the key: a further row that leaves it, a row that comes and leaves as
  itself, and a before image of neither row show as they did before. (Before, the row was taken for gone and the next load's row reported as a
  missing insert: found by the property tests. A review then found that every row leaving the key raised the doubt again, and that a row coming
  onto such a key was taken for one onto a key nothing was known about, so a loss there passed without a word; the property's oracle did the same.)
  A row inserted onto a key nothing was known about may have a row there unseen whose own change follows in the transaction (a `MERGE` on a heap
  logs that insert first: 138aaa9), but a row alike that leaves is the one inserted, not one that may not be there: a `MERGE` that deletes a row
  alike the one it inserts on its key is reported as a missing insert at the next load, or at once (a `BeforeImage` or a `RowNotThere`) when the
  transaction changes the row it inserted again (false differences, chosen over the loss that keeping the row hid). *Measured* once, in
  `KeyChangeTests` with the first load reading while that `MERGE` committed on rows the stream never saw, before a load read such a chunk again: a
  false `LoadRowNotInStream` for the row at the next load, on the heap and on the other table; with the chunk read again the first load reads the
  row while the state is not complete, and nothing is reported. And once the
  stream has said who was on such a key in a transaction (the row unseen left, also before any row came; the row that came left as itself; or the
  row the stream had there left), nothing unseen is supposed there again in it, and while no row is on it the key is empty: a before image of a row
  there is a `RowNotThere`, as in a complete state. That costs an entry per key a row left until the transaction ends, only while the state is not
  complete (71 bytes per key, *measured*: a delete of a million rows the stream never showed holds 68 MB until its transaction ends; before, a
  complete state held them too, where they change nothing: a review, `Rows_moved_in_one_transaction_hold_nothing_per_row_in_a_complete_state`, 77
  bytes per row moved before, none now). Not in the first transaction of a database in the stream when nothing of the database came before it: its
  beginning may be gone (the stream's head cut inside it), and a row may have come onto such a key in the part that is gone. A load's marker (or
  row) inside that transaction does not end that: a capture that starts again publishes the begin of a running load, then the transaction again
  (before, the marker ended it, and a correct stream gave a `RowNotThere`: a review;
  `A_load_marker_inside_the_first_transaction_does_not_end_what_its_beginning_may_lack`, the property's oracle the same). It may report too much in that
  transaction: a row coming onto a key the stream saw emptied there, then a row unlike it leaving, is a `BeforeImage`, though the part that is
  gone may have brought that row (found by the property's generator once it cut heads inside transactions: "d2q c2a d2b" where the cut part
  inserted 2b and a heap's `MERGE` inserts 2a and deletes 2b; pinned,
  `A_row_coming_onto_a_key_emptied_in_a_database_s_first_transaction_and_another_leaving_is_reported_though_the_head_may_be_gone`). Withholding
  it was tried and undone: on a clustered key the same messages are a lost update that 826b5bd reported (the stop rule), and the property's
  oracle saw the lost insert of such a stream pass. The generator does not cut a head where its cut part and the rest bring rows onto the same
  key. What remains besides: a
  load's marker that is the database's first message in the stream makes the transaction after it count as whole, though it may sit inside it
  (a capture that starts again publishes the begin of a running load before the transaction it had published in part, and the destination's
  duplicate window drops the part that comes again, while the first copy of that part went with the stream's head): a false difference, in a
  stream that begins exactly there; taking every first transaction for one that may lack its beginning made 21 of the verifier's tests fail
  (stories that begin with a load's marker, and told a loss in the transaction after it), so it is not done. (The first two were found with the merge of 138aaa9 into the
  corrections above, the second for a move too: a before image of no row that can be there passed, or showed only at the next load as another
  kind, and a lost insert on a key that can hold no row passed without a word. A review of heapkey found the same where the row unseen left before
  a row came, and that a before image on a key the transaction had emptied passed, or with the first load running was settled by the next load's
  row; `StreamVerifierTests`.) A key the stream emptied stays known to be empty after its transaction, until a row comes there or a load of the
  table ends (the state is then complete): a change of a row on it is a `RowNotThere`, a load's row there a `LoadRowNotInStream`, and a row that
  comes onto it has no row unseen beside it (the owner's decision of 2026-12-08; before, such a key was taken for one nothing is known about, so a
  change lost on it before a row was inserted or moved there passed, and with a load running was settled by the next load's row;
  `A_change_lost_on_a_key_emptied_in_an_earlier_transaction_is_told_before_a_first_load_ends`). Not where it was emptied in the first transaction
  of a database in the stream, as above; nor where a row inserted onto a key nothing was known about left again with its values in the
  transaction, since a row unseen alike may have left instead (the `MERGE` above) and the table then keeps the row it inserted (*measured*: on the
  real streams of `KeyChangeTests`, where the first load reads that chunk again after the `MERGE`, remembering such a key gave a false
  `LoadRowNotInStream` on the heap and on the other table), so a change lost on such a key in a later transaction, before a load ends, may pass,
  on a clustered key too, where an insert and a delete of a row in one transaction are ordinary (a documented limit, on the stop rule's
  documented side: 826b5bd did not tell it either; `A_key_where_a_row_inserted_left_with_its_values_is_not_remembered_as_emptied`), except for a
  table named with `--clustered-keys`, where no row can be unseen on a key a row is inserted onto and such a key is remembered. That memory is
  bounded per table (`--emptied-keys`, 1,000,000 by default) and for all tables together (`--emptied-keys-total`, 10,000,000; the memory above).
  A table that would remember more keeps those it has, remembers no more until a load of it ends, and says so at once (a note, on standard error
  too); its verdict is `cannot be verified`, "not fully checked from stream sequence X to Y", for the rest of the run, also after loads that
  compared clean, since a change lost on a key emptied in that part may never show; `--strict` exits 3 for it, as for a table without a key, and
  without `--strict` the exit code is 0 as for any table that is not verified. (Before a review of fix4 such a table dropped the keys it had as
  well, so a change lost on one emptied before X passed though the note named only the part from X on;
  `Keys_remembered_before_the_limit_is_reached_stay_checked`, `Keys_emptied_are_remembered_up_to_a_limit_for_all_tables_together`.) It may
  report too much: for the `MERGE`
  above, when the first message the stream still holds is in the middle of a replay, for DDL that changes a value's text but not its JSON kind,
  for a column dropped and added again. A renamed table is another table.
* **Measured** (open until now: the verifier and its tests took an update that moves a row to another key, a `u` with two keys, for something the
  stream carries, while [nats.md](nats.md#operations) said a key change arrives as a delete and an insert, measured for a clustered key only): a
  change of a primary key that is not the clustered index is a `u` with two keys. SQL Server logs it as one `LOP_MODIFY_ROW` of the whole row in
  place (offset 0, both images; the primary key's index gets a ghost delete and an insert), which `TransactionAssembler` makes a `u`
  (`experiments/43-heap-key-change.sql`: CU28 on Linux, TDE off, CDC's capture job running). `KeyChangeTests` runs the cases through the capture with
  TDE on (CU28 on Linux) and asserts every message: on a heap and on a table clustered on another column, one row is `u 1>5`; two rows exchanging
  their keys in one statement are `u 1>2` while row 2 is still there, then `u 2>1`; two rows alike in every other column the same; a key changed and
  changed back in two statements of one transaction the same messages; an insert whose key changes `c 3, u 3>6`; a shift `u 1>2, u 2>3, u 3>4`. A
  clustered key gives `d 1, c 5` for one row, and for an exchange two `u` that keep their keys (with equal images for alike rows). Nothing stopped
  the capture or failed to decode. A consumer that followed nats.md (`u: upsert after`) kept the row under its old key too; nats.md now gives a rule
  that the test shows right in every case on a copy that holds the table's rows, also written as the tests' `DocsConsumer`, and, with the load
  reading a chunk again where a row came onto a key and left it, on a copy that lacked them once the load has ended. (A review found that the rule
  gave a row inserted, or moved where nothing was taken away, the off-row values of the row under its key; that more than the alike exchange cannot
  be told before a copy is whole; that a stale row a gap left stayed through its load when a row alike was inserted and deleted on its key; and that
  its comparison needs like with like. Fixed with tests that fail before: `DocsConsumerTests`, `LoadChunkTests`, the alike and off-row cases of
  `KeyChangeTests`.) The other form 46e1d8a considered, an insert onto a key whose row is still there and leaves later in the
  transaction, did not come from the key changes; it does from a `MERGE` on a heap that inserts first (a hash join:
  `experiments/43b-merge-onto-a-deleted-rows-key.sql`; `c 2, d 2` in `KeyChangeTests`), and the blind spot 46e1d8a described for a `c` was real:
  fixed in 138aaa9 (above).

## 5. Self-test: is this SQL Server build understood?
The log's format is not a documented interface. Before capturing, the service proves once per (SQL Server version, miner build) that it
still works here: in a scratch database it checks every type, rollbacks and savepoints, heaps with forwarded rows, DDL while the capture is
down, the release bookmark, and that historical loads encode rows exactly like the stream, between their markers (2 s). The result is kept in
`logminer.dbo.self_tests`. A failure stops the service before it captures anything (`SelfTest`: `Require` | `Warn` | `Off`); the log is
retained meanwhile. Before patching: `logminer.exe --self-test "<connection string of a test server with the CU>"` (exit code 0 or 4).

## 6. Tests

Property-based with [Hegel](https://hegel.dev) (C# 0.4.1). Check the number of tests that ran, not only that none failed: a test run that is
killed (a `timeout` around it) says "Test host process crashed" and reports the tests that finished before. Hegel takes synchronous bodies
only; `tests/Shared/Blocking.cs` is the one place that blocks on asynchronous code.

| Test | Proves |
|---|---|
| `LsnProperties` | text/binary round trips, ordering = byte order |
| `RowDecoderProperties` | random layouts × values decode exactly; arbitrary bytes only raise decoder exceptions |
| `TransactionAssemblerProperties` (stateful) | interleaved transactions, savepoints, aborts → exactly the committed effects, commit order, restart LSN |
| `SpoolProperties` (stateful) | sends, replays, remote failures (stored / not stored / half / throw), **asynchronous outcomes reported late**, restarts, **crashes before fsync with torn tails + garbage** → no phantoms, per-stream order, every acknowledged message delivered |
| `CapturePipelineProperties` (stateful) | the capture + checkpoint coordinator (± spool) against a simulated log with replication-accurate truncation and error-9005 behaviour, faulty sink, crashes, saves interleaved with pumps, **`Latest` starts over existing history, historical loads with commits, updates and deletes landing inside chunk windows, a row brought onto a key and taken away inside them (chunks read again, then under the table's lock: coverage `chunk-read-again`, `chunk-read-locked`, `load-ended-after-reading-again`; a load whose every unlocked reading is voided ends, which it did not on 6b33963), failing chunk reads and lost chunk sends, DDL (rebuilds, new physical columns; inside transactions, rolled back, racing the catalog read), undo of changes that were never captured, log released by someone else** → gaps are never silent and never invented; every committed change delivered once (after dedupe), correct images, commit order, no gap once a stream has started; a replica built from stream + snapshot events equals the committed table; `sp_repldone` never beyond the durable checkpoint, **and only at a commit (the simulated server refuses another position beyond what is released, as SQL Server does)** |
| `EngineRoundTripProperties` (integration) | **the real engine as oracle**: random DML over every supported type on fresh TDE + CDC databases; a replica rebuilt from the published JSON equals `SELECT *` after every step, across log backups, `sp_repldone`, key changes and restarts; **historical loads emit every row once, byte-identical to its stream image** |
| `HistoricalLoadTests` (integration) | `Latest` start over 300 existing rows + 3 concurrent writers (insert / update / delete) during a load with chunks of 1, 3 and 17 rows → the replica built from all events equals the table |
| `SchemaEvolutionProperties` (integration) | **the real engine as oracle for DDL**: random add / drop / alter column, rebuilds, re-clustering, rolled-back DDL and row changes, while the miner lags, restarts, loses its sink and truncates the log; heaps, non-unique clustered keys, row versioning, accelerated database recovery → every change is delivered once, in order, with exactly the columns and values the row had at that moment |
| `SchemaEvolutionTests` (integration) | every DDL kind both while the miner is down and live; one transaction mixing DDL and row changes; savepoint rollback of DDL; dropped tables; CDC disabled meanwhile; writers during online rebuilds; catalog page splits; a DDL storm racing the pump; LOB work undone to a savepoint |
| `GapTests` (integration) | the bookmark keeps its log; foreign `sp_repldone` and CDC disabled → gap recorded once, capture goes on; full release → later truncation reported; foreign release reported live; CDC off and on for one table and tables captured later are reported, replacing a capture instance without a break is not; **a change published before its position was saved, then a fault or a new process, and the log released by someone else and backed up → a gap (on the code before: the delete lost without one); ordinary log backups → none**; a table enabled while the miner is down after a read from the start point caught up is captured later, tables enabled after the start point are not, also while the destination does not answer |
| `LogFlushDecoderProperties` | generated packets decode in order; damaged or arbitrary ones are refused as a whole; fields are found by the column list; recorded packets of the real engine account for every byte written |
| `LogWriteAuditProperties` | writes, late, early and lost events in any order: a lost one is found by the next poll, a pushed one is not read again; outages; stalls |
| `DoorbellTests` (integration) | commits pushed within milliseconds with their log block; session dropped, stopped, robbed of its event, stream or dispatcher killed → still noticed, and the push comes back; missing permission; stuck reader; prompt stop; **stateful: with the sweep off the doorbell alone must wake the capture while all of that happens** |
| `StartPointTests` | which tables a stream that begins at a start point counts as captured later: none at the first layouts from it (also again after a restart from it); one enabled after a read from it caught up, for `Latest` and `Earliest` |
| `CapturePipelineProperties` (more) | **an `Earliest` start that published before its first position was saved, then a fault, a new process or half a batch stored, and the log released by someone else (a gap) or backed up ordinarily (none); nothing is handed over before a position is durable (an invariant); an `Earliest` start publishes what SQL Server holds**; a checkpoint taken while a transaction is being prepared, then a fault or a crash; a transaction that cannot be decoded holds back what follows and nothing else; a restart position moved anywhere later loses nothing; read and batch sizes are drawn; **power failures of the destination (what it had acknowledged and not synced is gone), with the release interval, also before there is a safe position; a destination restored from an older backup (what it had on disk too, also before the safe position), with and without the log backed up meanwhile, and restored again from an older one before anything new was acknowledged, and the log released again after it without a new transaction; log blocks, and the log beginning inside the block of the position; a consumer that uses load markers: behind gaps, too, its replica equals the table; at every restart the comparison with the destination (`Reconciliation`), never taking it for a server that went back**; **a start point the log was truncated past is one gap however often reading starts again, once the position after it is saved; a process that ends before that save records it once more (a pin)** |
| `CapturePipelineProperties` (whole-server restore) | the simulated server put back to a copy of its disks (log, rows, open transactions, replication state; ids, values and commit times go on), with the positions on it or kept elsewhere, the engine outliving it (the run ends when SQL Server started again) or the process starting again after the applications wrote; the same copy put back twice; a position kept elsewhere after a transaction that published nothing (also with the same work again), and one whose bookmark was released with its restart point beyond the copy; a copy put back while the destination's last stored change is an older one sent again (found with the model: the change written after the restore at a lost one's position was never delivered; present before this work too); **the destination keeps every change sent again and answers as JetStream does, read back from its last message (`NewestChangeScan`), not by looking at everything it holds**; sink failures, crashes, log backups; the real `Reconciliation` and `DatabaseCapture`: **no message id for two changes; a change is handed over only under the identity of the durable position (a new generation is durable before anything is published under it, and nothing is published under the old one after it); every change of the database's history is delivered**; never a gap of a restore without one |
| `CapturePipelineProperties` (heartbeats) | heartbeats at every pump that may send one or once per interval of the model's clock, directly or past a spool that acknowledges on delivery, with `Latest` starts that catch up silently: **whenever one is sent, the read before it reached the end of the log at the record it names, a `Latest` start point was durable, and every committed change up to that record that is published at all was acknowledged before it**; never a receipt; on a key no change has, with none unanswered before it; a sink that fails them (not stored, stored and unacknowledged, refused at once, never answered) faults nothing, holds up no pump and loses nothing, also when it orders by key alone |
| `EventProperties` | message ids are equal for the same change only (any names, servers, incarnations, readings); any nvarchar value as JSON, any varchar bytes in 17 code pages, numbers bit by bit; headers, destinations, oversized events; keys equal exactly when their values are |
| `DurabilityProperties` | spool records and their damage; spool directories with files flipped, cut, zeroed, deleted, renamed: everything acknowledged is delivered or it refuses to start; checkpoint files; event files |
| `StreamIntegrityTests` (integration) | a commit that is not on disk is not published; a start that is not in the log is refused; every kind of partial rollback under RCSI and ADR, with SQL Server's own record counts; undone transactions are released; ordinary truncation is not a gap |
| `DatabaseIdentityTests` (integration) | names swapped, ids reused, restored over itself, not openable; **stateful: random renames, restores, drops, detach/attach, offline while rows are written → a row is only published under a name its database had, and none is missing** |
| `HistoricalLoadKeyTests` (integration) | 16 kinds of key (fractions of a second, NULLs, Cyrillic, UTF-8, Japanese, Turkish, half surrogate pairs, 38 digits, CLR …): every row once for every chunk size, the stream's JSON, no row dropped because of another |
| `UnloggedChangeTests` (integration) | SWITCH in and out, live and while down, is a gap once; rebuild, split, merge are not; converting DDL is reported; large rebuilds and drops; a DDL transaction whose beginning is truncated |
| `PostgresSinkTests` (integration) | a real Postgres: order per key with 16 keys in parallel; sessions killed at random moments (a property) and a call killed in the middle of its insert and at its `COMMIT`: nothing partial, each message once, acknowledged only after the commit; a call of more than one statement; a `COMMIT` whose outcome is unknown; restarted; undurable commits refused, also a role's default; consumers' deletes and `TRUNCATE` are not losses, a schema created again is another destination, an older backup put back is lost (the identity as it was, and ahead as after a crash), an identity reset by hand is refused; heartbeats; a lone surrogate byte for byte; **with the real engine, an older backup put back while it runs: nothing released, published again by the next run, and no release refused after it**; one older than the safe position: published again from the newest change it still holds (before the fix: neither published again nor a gap, measured); the newest change of each stream, kept in `streams` (past rows of loads and heartbeats, with its receipt, which says Lost once a restore took it; none of a database it holds nothing of; told also after a consumer deleted the rows, and after a change sent again once a consumer deleted its row; cannot tell of a database with rows of loads only); a change of another identity stored after this one's |
| `PostgresSinkCustodyTests` (integration) | a synchronous standby that never answers: a COMMIT is not acknowledged by the command timeout, a disposal or a cancelled wait, and messages sent again wait for it; **a real streaming standby: what was acknowledged is on it**, and with both hosts named the sink uses the primary; a call sent again behind a COMMIT still running gets the newest receipt; the audit beside calls (26,928 and 25,110 audits in two runs, no false alarm) and on connections closed while idle; two keys of one stream commit in `seq` order; two miners refused in one schema; another sink's receipt is another destination; a message a trigger kept out faults; UNLOGGED tables refused; an identity moved forward accepted; a start beside a consumer's open transaction; roles with exactly the documented rights; a row key of 5,121 bytes |
| `PostgresServiceTests` (integration) | the real `logminer.exe` into Postgres: every change of three databases, in commit order per database; Postgres restarted and restored from an older backup under it: it comes back and publishes what was lost by itself; settings that cannot work: exit code 2 |
| `JetStreamSinkTests` (integration) | a real server stopped, restarted, purged, put back, its stream deleted, others answering: stored in order, nothing late, only its acknowledgement counts, the audit notices; **a power failure that takes acknowledged messages: published again by itself, also with heartbeats between them**; heartbeats rolled up to one per database with receipts and the audit unchanged, a heartbeat a power failure took is no loss, one the stream does not capture or rejects fails alone, **one nobody answers fails alone at its deadline while another database's changes go on over the same connection (also on the same key)**, what a stream that exists does with them is told; **a stream it creates allows roll-ups only when asked, and a roll-up of a table's subject is refused by default; an edit of the stream either way applies to the next heartbeats over the same connection; an audit while acknowledgements come in finds nothing missing; another kind of sink's receipt is another destination**; **the newest change of each database** (past heartbeats, also those the encoder makes since the heartbeat review, rolled up, and 5,000 rows of a load, with the receipt the stream has; none of a database it holds nothing of; two databases that share a subject: cannot tell for the one whose newest message is the other's, and the other's changes are passed over on the way back); **a message of another identity stored after this one's** (with and without the receipt, past a load of the other); a fetch that delivers nothing before the end of what it reads is no answer, never "none"; what a look back past a load of 101,000 rows costs (0.3-0.4 s, then: cannot tell); **a change sent again after the duplicate window, stored after a newer one, does not hide it from the comparison** (*measured*: the stream ends A, B, A; read back to the receipt, to the position, or all of it, the newest change is B; before, A); a load that a stream restored from before the safe position lost is requested again; **a stream put back to before the safe position: published again from its newest change, with the log backed up meanwhile a gap for what the log no longer has; restarts, clean and with the position behind the stream, never taken for a server that went back**; **a receipt whose sequence went to a heartbeat after the stream lost its tail, rolled up since, is lost** (*measured*: inside the stream's range, a 404); **a receipt removed from the middle is lost on a stream kept by its limits, and not checked on one that removes messages by itself (work-queue retention, a limit per subject), which the sink says from its connect, and after an edit of the stream from the next check** (a review: answered as gone for an ordinary reason, it was not compared without a word) |
| `HeartbeatTests` | the heartbeat as literals (id, headers, subject, payload), on a key no change has, subjects that could be a table's refused, a spool that passes them on (`Delivered`) or refuses them (`Spooled`), **and refuses them after a switch from `Spooled` until what that run left is delivered**; one the destination refuses holds up nothing |
| `HeartbeatEngineTests` (integration) | the real engine into a real stream: every database, quiet ones too and with no sweep, sends heartbeats on its subject, each behind every change up to its lsn, naming the newest; a faulted database goes silent while the other goes on; **heartbeats nobody answers (a subject the account may not publish to) leave the other databases' changes as fast as before, over one connection; a quiet database whose heartbeats go unanswered is read once per timeout, not at every tick**; the action query makes databases publish changes and counts where it fails; behind a spool |
| `HeartbeatScheduleTests` | databases whose heartbeats are due together are read spread over the interval: at most twice the rate that reaches each once per interval, every one within half an interval |
| `HeartbeatActionQueryTests` (integration) | an action query that fails or times out inside its transaction leaves nothing open: the next database's runs commit and publish every round, seen from a session of its own |
| `TakeOverTests` (integration) | the destination lost what it acknowledged, with no safe position, and one database cannot be looked at during the take-over: the others are taken over, that one is not (nothing written for it) and is taken over later, its gap recorded once; **a destination that lost what it acknowledged and cannot tell how much: back to the safe position, a gap, counted in the process's totals** (written with the merge of the reconciliation and the metrics); **a database the destination is slow about (held, asked about at every refresh) does not hold up the heartbeats of the others; a database switched to another destination is not left `NOT COMPARED`** (a review of the merge); **a receipt the destination cannot check (it removes messages by itself) leaves the database `NOT COMPARED`, going on from its position; one that is there does not** (a review; the destination holds a change matching the log, so the comparison alone would not list it); **such a database is named with that reason, whatever else is not compared** (a review: after five others it was only counted) |
| `ServiceTests` (integration) | the real `logminer.exe`: no NATS at boot, lease killed, NATS stopped, state database offline, a captured database offline, every session killed → the same process delivers everything; killed and started again; a standby takes over; heartbeats of every database, `/metrics`, a faulted database counted stale and named in the health line; heartbeats behind a spool, off with `AckOn=Spooled` |
| `SelfTestTests` (integration) | passes here, leaves nothing behind, never drops a database it did not create |
| `StreamVerificationTests` (integration) | tables against the stream, end to end, with `logminer-verify`: nothing differs, and every event that is taken away is noticed |
| `KeyChangeTests` (integration) | **key changes as published**, TDE on: a heap and a table clustered on another column, with a nonclustered primary key, publish a `u` with two keys (one row, an exchange, alike rows, changed and changed back, an insert whose key changes, a shift, also alike), a clustered key a delete and an insert, or `u`s that keep their keys; a `MERGE` on a heap can put a row on a key before the row there leaves (`c 2, d 2`, also alike; with a `varchar(max)` column a loop join does, a hash join deletes first); every message asserted. Each way of applying them to a copy against the table: only the rule of nats.md is right in every case on a whole copy (a row a `MERGE` inserts has its off-row value not known until a load; the other rules gave it the deleted row's); with the first load reading while the rows change, the heap's and the other table's chunks are read again and the rule is right at its end; `logminer-verify` finds no difference and every change taken away |
| `LoadChunkTests` | when a chunk of a load is read again: a row came onto a key and a row left it in one transaction committed while the chunk was read; where the key is not the clustered index whatever the chunk read (the alike `MERGE` a scan met neither row of, an insert deleted again: not read again on 6b33963), where it is only where the key is among the chunk's rows or the transaction moved a row (or brought two onto a key), never for inserts and deletes of keys the chunk did not read; readings discarded in a row: the first again at once, the second after the retry delay, then under the table's lock, the count starting again with a chunk acknowledged |
| `LoadReadAgainTests` (integration) | which keys are the clustered index (a clustered primary key, a unique clustered index, a heap, a table clustered on another column); writers committing a row that comes onto a key and leaves it while a heap is loaded: its chunks are read again, after three in a row under the table's lock; a load whose every reading takes the lock (ten chunks, also with RCSI) reads none again while the writers commit on; the replica of every event equals the table. And the scan that meets neither row of a key a `MERGE` replaced (above, *measured*): read again, the copy of the docs' consumer has the row (on 6b33963: one reading, the copy lacked it) |
| `DocsConsumerTests` (no server) | the consumer of nats.md on streams by hand: a value not in the log only from the row taken away; a stale row through its load when a row alike is inserted and deleted on its key; every row a row arrives on set aside; no value from a row the transaction wrote while a load runs; a typed store compares like with like |
| `StreamVerifierProperties` | the verifier against simulated tables, streams and losses; since a review of this round the generator also has a heap's `MERGE` that inserts first (rows that differ), a row deleted and another inserted on its key, and a stream whose head is cut inside a transaction, so that the properties reach the exception for a database's first transaction (the review's mutant without it passed them 2 of 2 times before, and fails them 2 of 2 times now; its mutant whose row unseen leaving a key does not spend it, which passed them at 411eae2, fails them since the emptied keys were merged, before this change and after) and a key a row unseen left; the oracle still models the verifier's doubt rules, not a search for a history that publishes the stream |
| `SqlStateStoreTests` (integration) | checkpoints round trip; standby takes over when the active instance dies; a fenced instance cannot overwrite |
| `FormatGoldenTests` | message ids, headers, the JSON envelope, spool records (of both layouts) and checkpoints as literal bytes and strings: taken before the sink and source seams were cut, unchanged since |
| `StreamPositionProperties` | positions are bytes: SQL Server's order as (commit LSN, sequence), read back exactly, compared as unsigned bytes |
| `MetricsTests` (no server) | `/metrics` as literal text for fixed states (taken from the version before the meter, then kept: the help texts of five counters changed with their meaning), every instrument through a `MeterListener` (kind, unit, description, labels), counters that count across runs and streams that end, the histogram only while collected |
| `OtlpTests` (no server) | the service's host sends the meter's and the runtime's metrics to an OTLP/HTTP receiver with its resource (`logminer.server`, the instance), honours the standard variables (`OTEL_RESOURCE_ATTRIBUTES` wins for `logminer.server` too), sends nothing and listens to nothing without an endpoint; wrong settings of the variables the metrics use are exit code 2, generic ones they do not use are not checked; where the metrics go and a failing export are in the log |
| `MonitoringTests` (integration) | the real service: log held by REPLICATION shows in size and age on the active instance and on a standby whose active instance is stuck (the lease held), and goes once the standby takes over and releases; a log backup resets the backup age; a gap the engine records itself (a database reverted to a snapshot) is counted in `/metrics` and the health line (it was not: failing test, then the fix); the standby names the held database in its own log; with push off by setting there is no doorbell gauge; **a position beyond the end of the log (a server that went back, the position kept elsewhere): the reconciliation's Broken gap is counted in `/metrics` and the health line, and the new generation goes on** (written with the merge); **a database that went quiet after a catch-up saved in one checkpoint: its log released without a new transaction** (it was held until the next captured change) |
| `LogHoldsTests` (integration) | the log's one statement with a database snapshot present (it threw for every database before), no backup age for a database that never had a backup, kept through a rename; one or two samples that miss are no break; a new process counts what is held from its first sample |
| `AvailabilityGroupTests` (integration; partly no server) | the check at the start of every run and every few minutes: each line once per process (every run of a process has the same check), the gauge of the last check; a check that throws, faults, does not answer within its timeout (also when it does not stop when told) or is cut short by the process stopping; a logger that throws; **a run asks again with the databases of the moment (one that came online, one that joined a group), and not after it ended; a check of a run that fails is tried again after the retry and said once until one answers** (found by a review); on the lab, a server without availability groups says nothing and counts 0, a run whose check the server refuses, or which does not come back, starts without waiting for it and publishes before and after, **an included database that is OFFLINE when the run begins is checked and counted, and a second run's gauge is its own (not known while its check does not answer)**; **one without CDC, also OFFLINE and in a group, is neither reported nor counted** (a review); with its harness, **a destination that removes messages by itself is an error at the run's start and in every health line, and one that keeps messages by its limits says nothing** (a review) |
| `MonitoringRulesTests` (no server) | the alert rules: the `PrometheusRule` has the rules file's groups word for word, every metric a rule names is reported, and with `LOGMINER_PROMTOOL` promtool checks the rules, runs their unit tests (`prometheus-rules.test.yaml`: every one of the 22 alerts fires in a case of its own with its labels and text and not a minute earlier or at its threshold, a healthy pair fires none; among them a crash loop, one instance gone among several, the log held across a rollout, the log not sampled, a stalled stream, an old gap after a hole in the samples, a database not opened across a takeover, a gap recorded by a process older than an hour; 68 mutants of the rules each failed them; they found `LogMinerRunsRestarting` firing on 3 runs, monitoring.md) and lints `/metrics` |
| `ReleaseLagTests` | the release lag: from when the oldest releasable position became so until it is released, never shorter, also when more waits than is remembered; what the miner has not made releasable (the bookmark) is not counted |
| `AvailabilityCheckTests` | what SQL Server's answer about availability groups and failover clustering means: an error per captured database or state database in a group (both counted, the state database once), a warning for a failover cluster instance, an information line when groups are enabled and nothing of logminer's is in one, each once per process; a check that could not be made is a warning and no gauge (section 3, *Availability groups and failover cluster instances*) |
| `PluginTests` (integration, no server) | a source and a sink of their own project, built against `LogMiner.Abstractions` alone, in the service's host: the standby does not touch the destination, order per stream, heartbeats not counted, a failed run started again, a source's exit code ending the process, probes, `/metrics` and the health line |
| `WholeServerRestoreTests` (integration, docker) | **a whole-server restore** (the lab container committed and run again from that image, the real service, NATS, a docs/nats.md consumer, `logminer-verify`), inside and outside JetStream's duplicate window: noticed before anything is sent, a gap with a load and a new stream; nothing lost, no id or position for two changes, the consumer's copy is the table after the load (before the fix: changes lost without a gap); a position that did not go back with the server (the real engine outliving the restore, the positions in a store elsewhere): its refused read ends the run, the next one notices, every row written after the restore is published (before: 30 of 60 lost); the same server restarted as it was loses nothing and is not taken for a restore; **the same backup restored twice** (the second time the state is from before the generation the first one made: noticed, nothing lost; before the fix 42 of 45 changes in no stored message, no gap); **SQL Server killed twice under writes**, a transaction open, heartbeats on: never taken for a restore; **a position kept elsewhere whose last transaction published nothing**, the applications writing past it before the service starts, with the same work again and without (before the fix: 10 and 70 rows never published, no gap); **a run that outlives SQL Server killed and started** ends before it reads again, and at the first login SQL Server lets in (asked inside the container) its start time is the new one already, tempdb's creation time not |
| `EngineLogHistoryTests` (integration) | what the comparison of a start asks of the log, against SQL Server with TDE: a captured commit between two positions (and not at the end of the range), a record at a position or none, a range from before where the log begins, the commit at a position |
| `ReconciliationTests` | the reconciliation case by case: a commit time whole quarter hours apart is the same commit (a changed time zone), a millisecond more is not; a later identity at the destination; a held position whose commit is not in the log, or began elsewhere; a released position with a captured commit before its restart point, or no record there; a newest change below the position compared; a failure while the new positions are saved decides again only those not saved; what was not compared is reported, what cannot be asked is not started; after a lost receipt: nothing held of a stream that began at its safe position, a destination that cannot tell, more than one key; the query is what the stream's messages carry; a spool that acknowledges on its disk answers with what it did not deliver, **also after a switch to `Delivered` with what the `Spooled` run left** (found with the merge: before, only a run with `Spooled` answered with it), **with the highest change of the stream, or the destination's when higher**; **the read back from a destination's last message (`NewestChangeScan`): a change sent again after a newer one does not hide it, the receipt bounds the read also after the stream went back below the position, an ordinary start reads one message;** every gap the reconciliation records is counted as it is recorded, also when its save fails; a spool forwards what its destination says of how it keeps messages (`UnsupportedRetention`) |
| `LogTruncationTests` (integration) | log backups to NUL and to a file, full backups copy-only or not, SIMPLE / CHECKPOINT / FULL, BULK_LOGGED (a bulk insert into a captured table, too), while the miner runs, lags and is down: the log never begins beyond SQL Server's oldest unreleased transaction; every change once, no gap |
| `LogFullTests` (integration) | a log full (9002) because nothing was released, in FULL and SIMPLE: the miner reads, publishes and releases on the full log, the next log backup (checkpoint) frees it, writes go on, every change once, no gap |
| `FailingLogBackupTests` (integration) | log backups failing for a long time: releases go on, the bookmark is not released while LOG_BACKUP holds the log, no gap once they work again |
| `SnapshotFreezeTests` (integration) | one database, and the whole server (the state database too), frozen for 5 s and for 40 s (longer than the state store's command timeout) while writers and the service run, thawed or recorded as a full backup (`METADATA_ONLY`): the consumer's copy is the table, no gap |
| `DatabaseRestoreTests` (integration) | a database restored to a point in time (STOPAT) with and without KEEP_CDC, and reverted to a database snapshot, while the service runs: a gap and a load, the consumer converges, `logminer-verify` verifies a later load; a copy restored under another name is another stream |
| `StateDatabaseTests` (integration) | the state database restored from an older backup: repetitions, or a gap with a load where the old position's log is gone; dropped and created again empty: resumes from SQL Server's oldest unreleased transaction; nothing lost |
| `TailLogBackupTests` (integration) | a tail-log backup leaves one database RESTORING: the others go on, `RESTORE ... WITH RECOVERY` brings it back (the same incarnation), nothing lost |
| `StandbyDuringBackupTests` (integration) | the standby takes over while the whole server is frozen; an active process that is suspended keeps its lease until it ends |

**Mutation-tested**: planted bugs that the tests must catch.
* **Stream and spool (8 of 8 caught):** checkpoint ignoring open transactions, release beyond the durable checkpoint,
  ignoring compensation records, acknowledging before the sink acks, skip-filter off-by-one, ack before fsync, no go-back
  after a failed batch, pipelined forwarder.
* **Historical loads (5 of 5 caught):** keeping rows changed inside [L, H), advancing the resume key before the ack,
  emitting a chunk before the stream reaches H, a finished load keeping its slot, and a snapshot `date` converted
  differently from the decoder (caught by the real-engine byte-identity check).
* **Start points (7 of 7 caught):** an `Earliest` start without a start point (the code before: 9 fixed cases), publishing not held for an `Earliest`
  start point (the invariant, 2 of 2), the model's `Earliest` start point at the end of the log (completeness, 2 of 2), a start point not taken as where
  the stream began after a destination's loss (2), the first layouts from a start point compared with it (2 Core, 5 on lmlab), a read that caught up
  kept at the start point as well (2), positions behind the first layouts saved (1 on lmlab).
* **`Latest` start (2 of 3 caught):** checkpoints during the catch-up and publishing before the start point is durable
  were caught. The third mutant, a reset that ignores the in-memory start point, is equivalent: nothing can fault while
  publishing is held, so that fallback is defensive only.
* **Layouts as of an LSN and undo (14 of 15 caught):** decoding with the current layout, skipping unknown rowsets, loading layouts without the
  open transactions, reloading after the DDL transaction or not at all, compensation cancelling the newest or one change too many, savepoint
  rollbacks or in-place changes of the catalog ignored, page splits taken for DDL, defaults of dropped rowsets, `date` defaults, tables no
  longer captured, collations as of now. The survivor (aborted DDL not excluded) is equivalent: the abort's undo records cancel it anyway.
* **Gaps and bookmark (9 of 9 caught):** truncation passed over silently, releasing the newest transaction, a full release not marked in the
  checkpoint or done while behind, cut transactions published or skipped without a record, gap not recorded, a table's CDC off/on not
  noticed, an additional capture instance taken for a break.
* **Self-test (3 of 3 caught):** compensation ignored, current layout used, `money` decoded differently.
* **Doorbell (32 of 33 caught):** audit, decoder, forced dispatch, fallback, restart, session handling, retention mode, repeated reads. The
  survivor (an explicit "nothing is attached any more" check) duplicates the error of the stream itself.
* **Position (5 of 5 caught):** moved back by re-reading or by a fault during a save; the cut marker not saved, not restored, not stored.
* **Backups and restores (11 of 13 caught):** the bookmark released whatever holds the log, no bookmark at all, a checkpoint of another incarnation
  applied, truncation taken as harmless, a start without a checkpoint that ignores SQL Server's replication state, message ids without database and
  incarnation (by the tail-log test, whose two databases have the same history; the copy's positions never lined up with the original's), a standby
  that looks for the lease every ten minutes, nothing released, a lost lease that ends the work, the first transaction after a restart passed over,
  a fault that waits an hour. Not caught, because none of these scenarios goes that way: a failed release that is never tried again (nothing becomes
  durable while a database is frozen, and a restored database gets a new capture), a database that went away and is not captured again (a RESTORING
  database does not go away: it faults and is tried again).
* **Postgres sink (10 of 12 caught, again after the review's fixes rewrote the call):** acknowledging before the commit, acknowledging a failed `COMMIT`, an audit, a call or a verification that
  ignores the receipts, durability checked at the start only, no de-duplication, no identity floor, heartbeats stored as data, the destination's row
  not checked. Survivors: the check that the identity follows the call's order (Postgres never numbered out of order: the check guards that) and the
  pool not cleared after a broken connection (Npgsql drops the broken connections of a restarted server itself). **The fixes of a review (21 of 21
  caught)**, each old behaviour put back on its own: a `COMMIT` cancelled by the command timeout or a disposal, a warning at `COMMIT` ignored, a call
  of messages stored before that writes nothing (no wait for a synchronous standby), the receipt read before the inserts, the owner of the schema not
  checked, the audit's expectation read after the receipts, no second try of the audit, no turns per stream, another sink's receipt taken as
  `Unknown`, `UNLOGGED` tables, Npgsql's `SslMode` for a whole connection string, DDL at every start, `RESTART WITH` refused, the index on the key
  itself, no `Target Session Attributes`, `Command Timeout=0`, no TCP keepalive, a message the insert did not store taken for a duplicate, a message
  without a stream, the owner not taken from the service's `ServerName` ([postgres.md](postgres.md#what-was-tested-and-what-was-not)).
* **Heartbeats, the pipeline model (5 of 5 caught):** sent before what was read is acknowledged, after a read that did not reach the end of the log,
  at the end of a silent `Latest` catch-up, not marked as a heartbeat (a destination takes it for a receipt), a failed heartbeat faulting the stream.
* **Heartbeats, `JetStreamSink` on a real server (4 of 4 caught):** a heartbeat taken for the receipt and what the audit looks for, taken for the
  newest message a new connection is checked against, sent without a roll-up, sent with a roll-up to a stream that does not allow it.
* **After a review of heartbeats (18 of 18 caught):** the pump waiting for a heartbeat's acknowledgement (the model: a pump waited 20 s for one nobody
  answers; the engine: changes waited 9 to 12 s behind such heartbeats although JetStream failed them alone), a heartbeat on its changes' key, a second
  heartbeat while one is unanswered, a database due for its heartbeat while one is unanswered (read 28 times in 10 s instead of 3), an unanswered
  heartbeat giving up the connection, one lane for a heartbeat and a change of the same key, `read_at` stamped when sent, `last_commit_lsn` set once,
  or taken from the position, due databases queued all at once, a spool that passes heartbeats while a `Spooled` run's records are undelivered (also
  found by the random model, with `AckOn` changed at restarts), every stream it creates allowing roll-ups, a refused roll-up not read again, an audit
  that does not read whether roll-ups are allowed, an audit that reads the stream before the acknowledgements (3,835 false losses in 3,223 audits),
  another sink's receipt taken for one nobody can tell about, the verifier calling replaced heartbeats gone, a database that a take-over left out (its
  log_min_lsn could not be read) captured all the same from its position. Every other test added with them failed on
  the code before its fix: the stream edited, the take-over with a database in single-user mode, the action query, the password in a connection
  string, the interval's bound.
* **A server or a destination that went back (10 of 11 caught):** the comparison off, the new identity saved after publishing, going on from the
  stored position, comparing beyond the position only, the generation not taken from the durable position, back to the safe position only, a
  destination that holds no change of the stream taken as one that cannot tell, the receipt of the newest change not kept (it fails the exact
  case the model had found), all by the models; a generation without its random tag, by a fixed test once the model let it live (it uses a
  backup once); a position beyond the end of the log not taken as going back, in the model by the coverage check only (the destination's newest
  change notices the same restores there), and by `WholeServerRestoreTests` with a destination that cannot tell (the restore was never noticed).
  The survivor (a position without a safe one going back to where the log begins although the destination holds all of it) loses nothing: it
  records a gap that was none and publishes again what was there.
* **What a review of that found (19 of 20 caught):** a later identity at the destination ignored; a newest change below the position not compared (by
  the model's same-work-again case too); a held position, and a released one, not checked against the log (the released one by the model too); commit
  times compared as text; the new positions saved at the end only; more than one key without a gap; a destination that cannot tell without a gap; a
  stream that began at its safe position started over; the spool answering with the destination only (by `ReconciliationTests` unless said otherwise);
  loads that a destination lost not requested again, the identity not told apart on JetStream, an empty fetch taken for the end of what was read
  (`JetStreamSinkTests`); no later identity told by Postgres, the newest change not kept apart from its rows (`PostgresSinkTests`); no check that SQL
  Server started again (`WholeServerRestoreTests`: the run read on and published), the start time taken from tempdb's creation time (the same test: at
  the first login after a start it was the old one); `streams` replaced by an older change sent again (`PostgresSinkTests`), the memory sink answering
  with the last change it stored (`ReconciliationTests`). The survivor (the start time checked on new connections only, not by
  every read) lives because in that test the client did not open the dropped connection again by itself: the check on every read is for when it does.
* **The merge of the reconciliation into the reviewed sinks and the metrics (6 of 6 caught):** the spool answering only with `AckOn=Spooled` (after a
  switch to `Delivered`), a gap of the reconciliation not counted, the engine not passing its totals to the reconciliation (caught once the test
  compared the counter with the gaps exactly: before, gaps recorded while the database was read from where its log begins made up the count), the gap
  of a destination that cannot tell how much it lost not counted, a heartbeat taken for a change by the JetStream look-back, a Postgres schema of four
  tables taken as complete (no `streams`). The gap of a database found restored, counted by the metrics review, is still caught after the merge
  rewrote the take-over.
* **A position without a transaction (3 of 3 caught):** the position written back to read a transaction again made releasable once more (the model's
  fixed case, at random as `Log_is_released_only_at_a_commit`, and `PostgresSinkTests`: the refusal in its log), no transaction taking its place (the
  model's fixed case, and `PostgresSinkTests`: nothing released before the next transaction), the transaction taking its place not required to be
  below the durable position (the model at random, once in its runs: `sp_repldone` beyond the durable checkpoint; now every time by the fixed case
  `What_takes_the_place_of_a_position_without_a_transaction_is_below_the_durable_position`: a `Latest` start point durable, two transactions
  acknowledged one by one while the next position is saved, no release interval; with one, the guard taken as at or below the durable position
  releases the bookmark, also caught).
* **A change stored again after a newer one (8 of 8 caught):** the read back from the last message ending at its first change (the answer before:
  `ReconciliationTests`, the model's fixed case, `JetStreamSinkTests`; the model's random rules did not catch it in 80 cases), the position bounding
  the read although there is a receipt (`ReconciliationTests`), JetStream reading each window forward, ignoring the receipt, trusting one whose
  sequence holds another message, or giving up at another database's change on a shared subject (`JetStreamSinkTests`), the spool answering with the
  last change it spooled, or passing over a higher one of the destination (`ReconciliationTests`).
* **After a review of the merge (9 of 9 caught):** behind a spool, a database handed over before its receipt was found lost not "cannot tell", the
  spool's records in the answer to a lost receipt, no hold at start, dropped records forwarded, de-duplicated against, or not written down before
  the answer, the ids of delivered records remembered after a restart, the records a `Delivered` run left forwarded (`ReconciliationTests`; every
  case of the review's probe fails on the spool before the fix, and so does the model's fixed case: out of order); a JetStream receipt whose sequence is inside the stream's range with nothing there
  taken as gone (`JetStreamSinkTests`, on a real server: a tail lost, the sequence given to a heartbeat and rolled up). The other tests added with
  them failed on the code before: a refresh inside the housekeeping loop (`TakeOverTests`: 5 heartbeats of a quiet database in 14 s at an interval
  of 1 s while another was asked about), a database switched to another destination left `NOT COMPARED`.
* Five of these survived the first run and were only caught after the tests were strengthened (a model that tolerated self-healing faults, no
  `DROP COLUMN` inside a transaction, no real mid-page split, no second capture instance created while down).

Bugs the tests found in the implementation: `decimal` scale > 28; overtaking after a synchronous send failure; overtaking
with pipelined batches; position-based dedupe dropping a never-spooled message; `money` stored as plain little-endian int64
(not the TDS layout); trailing zero-length variable columns are empty, not NULL; schema reload on the reader's busy
connection; pooled lease connection keeping the lock; doorbell `smallint` cast silently disabling the signal; a finished
historical load whose last chunk went out in a mid-pump batch kept its slot (the next load never started and the database
was re-pumped forever); a `Latest` start could leave a gap or deliver older history after newer events (checkpoint during the
catch-up, or a fault before the first checkpoint); **everything written before an index rebuild, a re-clustering or a `DROP TABLE` was
dropped silently when the log was read after it** (restart, sink outage, lagging), and `ALTER COLUMN` published NULLs; rolling DDL or LOB work
back to a savepoint cancelled unrelated earlier changes of the transaction; a log released by someone else was skipped silently; CDC switched
off and on for a table lost the changes in between silently; metadata-only `date` defaults came out as datetimes; a checkpoint written while
the log was re-read after a restart, or a sink failure during a checkpoint save, moved the durable position back (duplicates, and after a
truncation a gap that was none); a restart right after a truncated position forgot that transactions were cut and published the rest of one; when
the destination lost what it had acknowledged before there was a safe position, the gap that was recorded reached up to the lost position only, and
changes behind it that somebody else had released meanwhile were missing outside any recorded gap (the branch is hard to reach: a read of the engine
always returns the record it starts at, so a stream has a safe position from its first read on; the model reached it at the start of an empty log,
which SQL Server's never is, and now through a position written back after a destination's loss, which has none until two looks have passed);
while log backups failed, SQL Server still said REPLICATION and the hold check released the bookmark (nothing lost; a later truncation could not be verified); a gap the engine records itself (a
database found restored, a destination that lost what it acknowledged) was counted neither in `logminer_gaps_total` nor in the health line (recorded
and logged as critical all the same; an alert on the counter would not have fired); after a whole-server restore what was
written was published under ids and positions used before, and lost without a gap, and a destination restored from a backup older than the safe
position was published again from the safe position only, the rest neither published again nor recorded as a gap (both fixed: the destination is asked
for its newest change, section 3); going on from a position that did not go back with the server passed over changes written after the restore (found
with the model before the fix was done); a destination restored twice, the second time before anything new was acknowledged, lost what the second
restore took, since the position written back after the first had no receipt (found with the model; the position now keeps the receipt of the
destination's newest change); a review of that work found more ways to lose changes without a gap (the same backup restored twice, a position kept
elsewhere whose last transaction published nothing or whose bookmark was released, a spool that acknowledges on its disk, a JetStream fetch that delivers
nothing taken for the end of what it read, rows a consumer deleted from Postgres, a destination with more than one key per database that went back
further than the safe position) and ways it could not work (a changed time zone taken for a restore, a look back without its NATS permissions that never
returned, a Postgres query without an index at every start); and the restore model, once it could use a copy twice and ran longer, found that a capture
that outlived a restore read on from a position inside the restored log and published under its identity what the destination already had from the lost
history (stored, not acknowledged): the engine now ends the run when SQL Server started again (section 3).
**Open** (engine work, from the review of the metrics): the log stays held by REPLICATION until the next captured change for a database whose CDC
tables had no captured change yet since the miner took it on (it has acknowledged nothing there, so the hold check has nothing it may release).
*Measured* only at lab settings (`MaxHeldLogMb` 1, SIMPLE recovery: 14 MB for about 100 hold checks). The remedy until then is a captured change:
`Heartbeat:ActionQuery`; [monitoring.md](monitoring.md) describes it. A database that went quiet after a catch-up saved in one checkpoint (after a
takeover or a restart) was held the same way (3,600 transactions, about 30 MB, for minutes): only the previous saved position was made releasable,
never the newest transaction. Now the transaction acknowledged before the newest is made releasable when it is later (what positions saved after every
transaction would have made releasable; never the transaction being saved or one beyond it, also when more was acknowledged while it was saved), and the
newest stays the bookmark, which the hold check releases, as before, once it holds more than `MaxHeldLogMb` and the log begins in its VLF. *Measured*
for the transaction before the newest (`MonitoringTests.The_log_of_a_database_that_went_quiet_after_a_catch_up_is_released_without_a_new_transaction`:
1,000 rows of 4 KB in 50 transactions written while the service was stopped, SIMPLE recovery, checkpoints only after the catch-up): before, 9.2 MB held
by REPLICATION, still 6.6 MB 90 s after the catch-up; after, 0.4 MB 12 s after it, below `MaxHeldLogMb` (the bookmark's release did not come into it).
Still open (read from the code, not tested): what makes the catch-up releasable is the process's alone, in memory, and the release needs two looks and a
save of the new safe position after the catch-up's checkpoint (about 12 s here, longer while release is withheld or fails). A process that ends in that
window (a rollout that replaces the pod which just took over, a crash loop) leaves the next one the position and nothing releasable behind it: that
log stays held until the next captured change, as before, and the hold check's release of the bookmark frees it only where the log begins in the
bookmark's VLF. The remedy is the same: a captured change (`Heartbeat:ActionQuery`).
The model: `After_a_catch_up_saved_in_one_checkpoint_the_log_is_released_without_a_new_transaction` (fails on the code before), and its invariants
(nothing released beyond the durable position, only at a commit) over its random rules. Mutants (2 of 2 caught): the substitute only for a position that names no transaction (the code before:
by that fixed case), and the substitute not required to be below the durable position (by
`What_takes_the_place_of_a_position_without_a_transaction_is_below_the_durable_position`, 3 of 3 runs).
**Open**, read from the code and not tested: a release pass that began before SQL Server started again can still send `sp_repldone` after it. The release
loop asks whether SQL Server started again once per pass, before its audit, and `SqlLogReleaser` opens its connection again without asking (a pass over
many databases whose connections time out while the server is down can last until it is back). Beyond the end of the restored log SQL Server refuses
it (error 9003, *measured*). At a position that is a commit of the history written after the restore (the same positions come again) it would release
log the miner has not read; a log backup then truncates it, and the Broken gap with a load that the next run records covers those changes (recorded,
not silent; a database the destination cannot compare is as with any restore), but they are not published one by one. Checking SQL Server's start time in the release's own batch, as every read does, would close it.
**Fixed** (it was open): a change lost without a gap, found by the pipeline model's random rules in the last Core runs of the restore-model step, on the
code before it as well (9c55a92). A run without a durable position yet (an `Earliest` start, a load requested, a fault while a transaction was prepared,
sink failures that stored half a batch, DDL, log backups, then the log released by someone else and backed up before the first position was saved)
delivered the insert of a row whose delete was in the truncated log, and recorded no gap: the load the model runs at the end found the row in the
consumer's copy and not in the table ("load final2 mentions rows 14 neither as loaded nor as changed"); a second example behind a spool (a load, DDL, half
a batch stored, a power failure that lost nothing, the log released by someone else and backed up) failed the same way. **The cause is the engine's**:
an `Earliest` start published at once, from wherever the log began, and saved nothing before a change was acknowledged. A fault before its first
position was saved went back to wherever the log began by then (the first example), and a new process to wherever SQL Server said then (the second): the
read started at no position, so nothing was refused, and the released and truncated log was passed over without a word. SQL Server allows that: a
`sp_repldone @reset = 1` (or a CDC capture job, a Log Reader Agent) and a log backup do not ask whether the miner saved (*measured* on the lab, below).
Shrunk to three steps: an insert published and acknowledged before a position has it, its row deleted, then a fault (the sink fails, or stores half a
batch) or a new process, and the log released by somebody else and backed up. The simpler cases recorded earlier did not reproduce it only because the
model looked at the destination's copy when a load had been asked for (or after a gap, or behind a `Latest` start): the three steps alone lost the delete
just the same, and nothing looked; the model now compares the copy whenever log was gone before the first position. Now the start point (section 3,
*Starting without a checkpoint*: for `Earliest` SQL Server's oldest unreleased transaction) is durable before anything is published, and reading again
from it finds the log truncated: a gap with a load. What committed before that transaction was released already and is not published any more (the
model's completeness for `Earliest`: every transaction that was not released when the start without a position was made, recorded by the model itself).
Both blobs (`AXicnVVRVoNADMxAixarUv0o+mwrN/Es3ssreCTPIgJZJssGLPDo5m2GTDLJ0s9cBO0tZftIYZZuO2vXHwECpLU641mNE/pL6Hf+EmMNgTf90kDoDt5XZbsYPyFqRWz73e5J4ErFNbozLA5+o/hKjZqTv6pcU3DWLy9KI5M7QC/R9p+n68yXyR2mZozv7/9X6lErPKhxGyKCots9KwVjQ2CkaCPynecQMlL+wnsxNDhbFzh0PlfjGEmApBiLcmSptMj/rnyParwl+oCFTpiZ6MPcDOMwOwX5ZApyYrmO2ZR97wxzP8rf8TkOeewoFFs2ATGpgXoEM/tT1ZVPVUE0tDDFzDPH3Dxulp+VY77DwlSWcI8QdW4+Rj6e7wQQI7DyqEBHQj+7cXcQ6UJBIBNV7ZCc07TVQmFbzabgI8uJrUxL9bLsEagO+qYW5yvULHylQq8w2zQ+Z17TThrhDgJ4qLPneIJzcj5UaismJYQpwoR2HQ9cK9KY/frwG9I0jYj/luQXtM8RCw==` and `AXicnZELCoAgDIa3IoiKoIheREfp/sdKU+dzSVE65zf3z7kgAKKYGjFgVKZUBiUQ/+NcNqoSu/JDbclTeDOLMojwotoIObDg0RkIE6i5E5gq1eIPQLcCY+4Jdq5ysiCdYeJLzkWcwTaBIVW+36ZXvnOKs3QzN4fshRazGH68PWXpXUGmyyudSuWlsAPhBkxTBLc=`, on
`Every_committed_change_is_delivered_once_in_commit_order`) replay without a failure on the fix, and fail on the code before it with the model's other changes (replayed with
`Settings.ReproduceFailure` on the model without its new invariant: an invariant more changes how Hegel's draws are replayed, and the blobs end after
their first step). Two consequences came with it, each found on the way: compared with an `Earliest` start point every table enabled after it would be a
table captured later (section 3: the first layouts from a start point give the stream its tables, and positions read on from it are saved once a read
caught up or passed them), and a destination that lost everything of a stream whose safe position is its start point went back with a gap, which now goes
back to the start point without one (`Reconciliation.AfterLoss`).
*Proven by*: the model's fixed cases
`What_was_published_before_a_position_was_saved_and_then_released_by_someone_else_is_a_gap` (a fault, a new process, half a batch stored: a gap each; on
the code before, 3 of 3 lost a change without one: twice the delete, which the final load found in the consumer's copy, and with half a batch stored
the insert behind it, which only the count of gaps showed, since the final load brings its row) and
`What_was_published_before_a_position_was_saved_is_no_gap_after_an_ordinary_log_backup` (3 of 3 no gap),
`An_Earliest_start_without_a_position_publishes_what_SQL_Server_holds`, the invariant `Nothing_is_handed_over_before_a_position_is_durable`;
`StartPointTests` (the tables of a start point); `ReconciliationTests` (a start point as the safe position). On lmlab (`GapTests`):
`What_was_published_before_a_position_was_saved_and_then_released_by_someone_else_is_a_gap` (a database taken on as the engine does, a fault or a new
process, `sp_repldone @reset = 1` and log backups: on the code before 2 of 2 lost the delete without a gap, now 2 of 2 are one gap; with ordinary log
backups 2 of 2 no gap, before and after), `A_table_captured_while_the_miner_is_down_is_reported_when_nothing_was_acknowledged_since_the_start`,
`Tables_enabled_after_the_start_point_are_no_gap_while_the_destination_does_not_answer`. Mutants (7 of 7 caught, *Mutation-tested* below). *Measured* on
lmlab for the start point: `DBCC OPENTRAN`'s `REPL_NONDIST_OLD_LSN` was the captured transaction's own begin in 7 of 7 trials (with a checkpoint right
before it in 6), and `log_min_lsn` never passed it in 39 readings after log backups (it came to begin at that record); the first record a read without a position returned
was gone after the first backup.
*Runs* (Core, the Hegel database deleted first, 195 tests listed). On 4c3a42a, six runs: four passed whole; in one the main property stopped at
Hegel's TooSlow health check (8 inputs in 30 s: slow cases are older than this work, on c8546fa the same seeds' slowest cases took up to 51 s), in one
the coverage test met an order of delivery that is wrong (below). Hunting the random rules with seeds of their own (six of 300 cases) then found two
failures of the model's own after the fix (c05cdc5: Settle stopped at a pump that held for the start point, so a load asked for meanwhile never ran;
the heartbeats' check required what an `Earliest` start does not publish), and nothing in six more. On c05cdc5, six runs: four passed whole; in run 5
the test host ran the coverage test for 20 minutes at almost no processor time and was ended by hand, 188 of the 195 tests run and passed (a dump showed
a pump waiting for the spool's acknowledgement); in run 6 the coverage test failed within 73 s on an example the Hegel database held, most likely what
run 5 had found and was shrinking (a case of it takes minutes): the wrong order again. The coverage test met neither the open case nor a lost change.
**Open**, older than this work (each blob fails the same way on c8546fa, replayed there with the new invariant as a no-op so that the draws line up):
* `out of order: 00000001:00000001:0010/0 after (00000001:00000002:000A, 0)`: a change stored at the destination after a newer one, behind a spool
  whose `AckOn` is switched at restarts (Spooled, Delivered, Spooled, Delivered after a crash), with sends that fail and a destination restored from an
  older backup. It has the shape of the switch from `Delivered` to `Spooled` under *Not covered* (*Backups and restores*); not shown to be it. Met by the
  coverage test in the first series' run 4 (`00000001:00000001:0017/0 after (00000001:00000002:0010, 0)`, no blob kept) and in the second series'
  run 5 into run 6; the blob of that one is kept in the skipped fact `A_change_stored_after_a_newer_one_behind_a_spool_whose_AckOn_is_switched` (it
  replays only while the model's rules and invariants stay as they are). One replay on d4e500f did not reproduce it. A fixed case that failed about
  1 run in 30 there in the same way (`A_destination_restored_while_the_spool_holds_what_a_Spooled_run_left_gets_everything_again_in_order`: `out of
  order: 00000001:00000001:0007/0 after (00000001:00000001:0013, 0)`) was the model's own: its destination stored, once it was up again, what a
  spool that had already ended had handed over again after the restore, so it was behind the restored end before what the next process sent again
  (*tested*: forced, 15 of 15 runs failed; fixed in `FaultySink`, a client's buffer while the destination is down goes with the client). Replays of
  this blob on d4e500f store what a crashed process had handed over after the next one began to take over, too (three rows of
  `00000001:00000002:000A`, the newer change of the open case's pair): the same kind of thing, with the destination up and the process crashed
  rather than ended; that the open case is this is not shown.
* Closed: a row missing from the docs' replica after Settle (fix5's final Core run, behind a spool whose `AckOn` is switched, kept a day as a
  skipped fact; and a four-step one with `AckOn=Delivered` that the final run found: chunk readings that fail twice, a release by someone else, a
  crash, a load) was the model's. Settle ended once the stream had caught up while a load waited for the retry of a failed chunk reading, and checked
  the replica without the load; it now waits while a load is active or queued (the blob failed 2 of 2 replays before, and did not reproduce in 3
  after). In the service the load goes on, a little later: a database whose load waits for a retry is read again only when something wakes it (log
  writes, a heartbeat that is due, the sweep: `SweepInterval`, 30 s by default, spread over the databases), so on a quiet database a failed chunk
  reading is tried again up to a sweep after its own pause (`DatabaseCapture`'s `snapshotWork`: latency, not a loss; read from the code).
* The final run on e20763a had Core red in 4 of 6 runs, every one the model's: the fixed spool case above; Hegel's TooSlow check on the main property
  (9 inputs in 30.6 s on an idle machine, no blob); and the coverage test missing a rare scenario in a run of 160 cases (`load-ended-after-reading-again`
  0, 8, 9, 17, 10, 18 times in the six runs; `lost-receipt(spool)` 46, 12, 12, 0, 16, 27). The property now runs its 80 cases with that health check
  off, as the coverage test did, and the coverage test goes on with another 160 cases while a scenario is missing, up to 480; every scenario must still
  be reached.
* A run that ends with more log than its stream reads in 10 s (Settle's limit: four rows a pump behind a spool that acknowledges on delivery, the
  capture still reading and idle between pumps) is taken for 24 changes never delivered; and a final load that has 11 loads queued before it is
  taken for one that did not finish in 30 s. The first is the model's limit of time, not a loss (the pumps were still reading when it ran out); the
  second was not looked into further. Both were found by hunting under load. Met again in a Core run of 2026-12-08 (the main property and the
  coverage test, 8 and 12 changes never delivered, the capture idle, no load, the spool delivered): given 90 s, the two examples delivered everything
  in 12.4 and 12.6 s, so Settle's limit is now 30 s (both pass, 2 of 2 replays each).
Also open: the model's completeness still excuses what was truncated before the first position was saved (`GoneBeforeStart`), although the engine
now records a gap there (the fixed cases assert that gap; the random rules do not); and a start point whose LSN has slot 0 (not seen: `DBCC OPENTRAN`
named slot 1 in every measurement) takes the start point itself, which no test reaches.
Still open (read from the code, not tested): a restart from a stored start point is given no start point of its own, so the first transaction it
acknowledges is held as the bookmark even when it began before SQL Server's oldest unreleased transaction (released before the start, spanning it): a
later truncation would then be reported as a release by someone else (a false `Broken` gap). It needs a transaction that was released while one that
began during it was not, at the very start of a stream.

## 7. Measured end-to-end (lab host, 1,200 databases, 200 transactions/s spread over all of them)

The numbers of this section up to the end of *Off the database host* were written down between 2026-11-24 and 2026-11-26 (`git blame`), on .NET 10:
the tree targeted `net10.0` (SDK 10.0.101, the container image on `runtime:10.0`) until the move to .NET 11 on 2026-12-06. The latency and CPU
tables are of the Windows instance on this host, the lab host of the heading (SQL Server on Windows, 1,200 databases); the failover and the repeated
reads are the lab container's (SQL Server on Linux). None of them was measured again on .NET 11 on the Windows instance; what was measured on .NET 11,
on the lab, is [below](#latency-and-cpu-before-and-after-this-round-and-net-10-against-net-11-2026-12-08).

Again on 2026-11-25, with everything since (held reads, names and layouts as of the change, receipts, safe positions), log release on, 60 s after the start
(`--warm-s 60`: the first 45-60 s with 1,200 databases are start-up), 12,001 of 12,001 events and 0 duplicates in every run, versions in turn:

| | 2026-11-24 version (51c9240), 4 runs | now, 6 runs |
|---|---|---|
| p50 | 3.8-3.9 ms | 3.9-4.1 ms |
| p99 | 6.9-14.1 ms | 7.2-9.2 ms |
| p99.9 | 11-22 ms | 16-19 ms (one run 113 ms: the host stood still, an application insert took 208 ms) |
| CPU of `logminer.exe` / of its SQL sessions (one core) | 11.5-15.9 % / 4.7-8.8 % | 12.0-15.7 % / 5.0-5.9 % |

The table below is from before, with log release off.

`lab service`: `logminer.exe`, the load and the consumer are three processes, 40 s of load after start-up. Latency is from the application
issuing the insert to the consumer receiving the event from JetStream.

| | push, 4 ms (default) | push, 2 ms | poll only (100 ms) |
|---|---|---|---|
| events | 8,001 / 8,001, 0 duplicates | 8,001 / 8,001, 0 duplicates | 8,001 / 8,001, 0 duplicates |
| p50 | **3.7 ms** | 2.6 ms | 6.2 ms |
| p90 | **5.4 ms** | 3.8 ms | 69.9 ms |
| p99 (three runs) | **6.7, 6.7, 7.3 ms** | 4.8 ms | 105.6 ms |
| p99.9 | 13–19 ms | 16 ms | 111 ms |
| max | 26–30 ms | 28 ms | 112 ms |
| events over 20 ms | 2–5 | 3 | 1,828 |
| CPU of its SQL sessions (one core) | 3.3–4.4 % | 5.6 % | 6.7 % |
| CPU of `logminer.exe` (one core) | 14–15 % | 16 % | 12 % |
| memory of `logminer.exe` | 156 MB | 166 MB | 163 MB |

* 8 ms dispatch (`lab e2e`): p50 5.7, p99 10.3 ms. 1,000 tx/s at 4 ms: p50 3.7, p99 6.3, p99.9 16.4 ms.
* Of the latency, 0.7 ms (p99 1.3 ms) is encode → JetStream → consumer.
* Earlier tables (p99 28–106 ms) came from a benchmark whose load generator opened a connection per insert in the miner's own process; the
  poll column above is the fair comparison.
* First start (`Latest`), 1,200 databases: 23–29 s.
* **Under that load, event session dropped at 10 s, `logminer.exe` killed at 20 s and restarted:** 8,001 of 8,001 events, 0 duplicates. After
  the restart every database reloads its layouts: the first ones are current within a second or two, the last after ~18 s.

### Off the database host (a container, Kubernetes)
The service is managed code and runs as a Linux container as it is (`Dockerfile`, 235 MB as `docker images` shows it on .NET 11, about 70 MB compressed, no shell, not root, read-only root file system; `infra/k8s`). Position,
gaps, requests and the lease are in SQL Server, so a pod has no volume. It is configured by environment variables alone; how to deploy it, every setting:
[kubernetes.md](kubernetes.md). *Measured* on one machine (the Windows instance, 1,200 databases, 200 tx/s, one run each
after 60 s; run to run, p99 varies between 7 and 14 ms):

| | p50 | p99 | CPU of `logminer` | of its SQL sessions |
|---|---|---|---|---|
| on the host, shared memory (Windows, 1,200 databases, 200 tx/s) | 4.0 ms | 7.5-10 ms | 14.5 % of a core | 5.8 % |
| TCP with encryption | 4.1 ms | 18 ms | 16 % | 6.3 % |
| TCP with encryption, SqlClient's managed network layer (the only one on Linux) | 4.7 ms | 15 ms | 21 % | 5.5 % |

* A network adds about two round trips per event (the push and the read), three with the collection of the push. That is an *estimate* (well under 1-2 ms
  within a data centre); with emulated delay the lab could not show it, because its commits take 20 ms and SQL Server on Linux makes the miner wait for the disk.
  Across regions it is not what this is for.
* **Not run:** a Linux pod against a Windows SQL Server with 1,200 databases (the pod ran against the lab, SQL Server on Linux, 5 databases), and the manifest on a
  real cluster (the containers ran under docker with the manifest's restrictions).
* **Failover** (two pods, the lease in SQL Server; lab, 5 databases under load): `SIGTERM` 0.7-1.5 s, `SIGKILL` 0.6 s, network of the active pod cut **41-43 s**
  (SQL Server's TCP keep-alive, 30 s by default, has to notice; a setting of the instance). The cut-off pod cannot write a position any more and ends its process.
  Over all of these and a NATS restart: 34,176 messages, all tables verified by `logminer-verify`, no gap. With 1,200 databases the last one is current
  ~20 s after a takeover (layouts are read again).
* **What it needs:** ICU and time zone data in the image (log times are in the server's zone, by its Windows name); TCP enabled; a login. `fn_full_dblog` asks for
  **`sysadmin`, or `db_owner` in `master`** (`CONTROL SERVER` is not enough, *measured*); without `sysadmin`: `db_owner` in master, in every captured database
  and in the state database, `VIEW SERVER STATE`, `ALTER ANY EVENT SESSION` (`infra/sqlserver/create-login.sql`). The self-test needs `sysadmin`: it
  enables CDC in a scratch database, and `sp_cdc_enable_db` asks for it (*measured* 2026-11-26: with `dbcreator` it fails, "Sysadmin privileges are
  required"); without `sysadmin`, `SelfTest: Off` and `--self-test` run by a sysadmin. That is a credential worth protecting: Kerberos, a vault, or a
  network policy that lets only these pods to the instance.
* **What goes over the network** is the content of every captured table: `Encrypt=true` with a certificate that is checked.
* **What it costs to be off the host:** the round trips; and SQL Server keeps its log while the network is away (as it does while the miner is down).
  What it gains: the miner's CPU and memory are not the database's, and SQL Server, NATS and the miner do not lose power together.
* SQL Server *on Linux* announces a block before it is on disk: reads are repeated until it is (section 2), which costs CPU in proportion to how slow its disk is
  (lab, 20 ms per commit: four reads per event, 65 % of a core at 200 tx/s). On Windows there are none.
* Memory: `MaxBufferedMb` is per database (what its open transactions hold); several large transactions in several databases at once can together exceed the
  pod's limit, and the pod is then restarted again and again until it is raised (512 MB and 2 GiB in `infra/k8s`: allow for that).
* Probes and metrics: `HealthPort` (`/livez`, `/readyz`, `/metrics`). The standby is ready, too. Liveness fails only for a run that neither works nor ends: what can
  be started over is started over inside the process.

### Latency and CPU before and after this round, and .NET 10 against .NET 11 (2026-12-08)

*This round*: the commits on `next` after master 31aad1e.

Measured on a lab, not on the Windows instance of the numbers above: SQL Server 2022 CU28 on Linux in a Docker container in WSL2
(8 CPUs, 12 GB, max server memory 10.5 GB), 1,200 databases lmbench_0001..1200 (TDE, FULL with a full backup, CDC tables customers and
orders, CDC jobs dropped), NATS 2 with JetStream in WSL2, logminer.exe on Windows reaching both through WSL2's localhost forwarding.
`lab service --also none --release true`: the service captures, polls and checks all 1,200 databases; the load is 50 tx/s for 60 s into
100 of them (one insert per transaction into dbo.orders, stamped with the time the application issued it). Every build framework-dependent,
Release, from `git archive` of its commit; the harness the same binary for every run; runs alternating, nothing else running.

Why not the 200 tx/s over 1,200 databases of the numbers above: on this lab the inserts themselves take 8 ms (31 ms at 200 tx/s: commits on
the WSL2 disk), SQL Server on Linux announces log blocks before they are on disk so reads are repeated (section 2: thousands of "early reads
repeated" per run), and at 200 tx/s over 1,200 databases its per-database reads fell behind (master delivered 664 of 3,001 events within the
drain window, neither logminer.exe nor its SQL sessions saturated). The load generator could also not hold more than about 100 connections
open through WSL2's forwarding. These numbers compare builds with each other; they are not comparable with the Windows instance's.

| build | runtime | runs | events delivered | commit -> consumed p50 | p99 (Linux's repeated reads) | logminer.exe, % of one core |
|---|---|---|---|---|---|---|
| master 31aad1e | .NET 10.0.1 | 3 | all, no duplicate | 3.1 ms | 3.3 s | 15.1 |
| this round, adcfe9e | .NET 10.0.1 | 3 (+5) | all, no duplicate | 2.9 ms | 3.3 s | 14.0 (13.4 - 17.3 in the later runs) |
| this round on .NET 11, 99c7511 | .NET 11.0.0 | 3 (+5) | all, no duplicate | 2.6 ms | 4.5 s (range 3.3 s: noise) | 24.8 (21.9 - 23.7 in the later runs) |
| adcfe9e rolled forward onto .NET 11 | .NET 11.0.0 | 3 | all, no duplicate | 3.2 ms | 4.7 s | 27.2 |
| 99c7511 with DOTNET_ThreadPool_UnfairSemaphoreSpinLimit=0 | .NET 11.0.0 | 2 | all, no duplicate | 2.9 ms | 4.6 s | 14.9 |
| adcfe9e with the same | .NET 10.0.1 | 2 | all, no duplicate | 2.7 ms | 2.9 s | 12.2 |
| next with the spin limit in its runtime configuration (the shipped form) | .NET 11.0.0 | 3, against 99c7511 x3 alternating | all, no duplicate | 2.9 ms (99c7511: 3.1) | 2.1 s (3.5) | 13.5 (99c7511: 31.1 in the same session) |

- The round's work did not make the miner slower or costlier: master and adcfe9e are the same within noise (latency and CPU).
- .NET 11 did not change the latency; it costs about 9 points of a core more at this load, and it is the runtime, not the code: adcfe9e's own
  binaries on the .NET 11 runtime cost the same. Idle thread-pool workers spin longer before they sleep on .NET 11, and the service wakes every
  few milliseconds (dispatch 4 ms, hot polls 5 ms); with the spin limit at 0 the cost is back at .NET 10's, the latency the same. The service
  now sets `System.Threading.ThreadPool.UnfairSemaphoreSpinLimit` to 0 in its runtime configuration (LogMiner.Service.csproj; it lands in
  `logminer.runtimeconfig.json`, which the image's `dotnet logminer.dll` reads). Measured with logminer.exe on Windows only, two or three runs a
  build, the same build 22-31 % of a core from one session to the next: the Linux container the pod runs was not measured with and without the
  setting, nor bursts or tails (a review asked for one such pair; not done in this round).
- The p99 on this lab is Linux's repeated early reads (seconds), the same path in every build, and noisy run to run (one build's three runs
  spread 3.3 s); it says nothing about Windows, where section 7's p99 was 7-9 ms.

### One active pod and a standby, or several active ones?

One pod captures an instance; the other waits. Spreading the databases over several active pods is possible, but at the load measured here it buys
nothing and costs safety:

* **The work does not need it.** 1,200 databases at 200 tx/s take 12-16 % of one core in `logminer` and 5-6 % in its SQL sessions (*measured* on .NET 10,
  section 7); 1,000 tx/s kept p50 at 3.7 ms (*measured*, `lab e2e`). What one database can push is one round trip per message, whichever pod
  reads it. CPU at 1,000 tx/s and beyond, and one pod's ceiling, were **not measured**.
* **Scaling out does not make SQL Server's share smaller.** Every change is read once whoever reads it, and each active pod adds what a miner
  costs whatever it captures: an event session whose forced dispatch is server-wide (section 2), its readers' connections, the audit of every log
  file, the bookmark check, a lease. That overhead per pod was **not measured**.
* **A database must have exactly one reader.** Releasing log is per database (`sp_repldone`), and the bookmark that makes gaps visible is "the
  newest transaction the miner holds back". Two miners in one database release log behind each other's backs: that is a lost change, not a
  slowdown. So active pods would have to split the databases, with one owner per database at every moment.
* **Ways to split, and what each needs.**
  * *Static, by configuration (works today):* several deployments, each with its own `ServerName` and its own `Databases` patterns. Each has its
    own lease, positions and event session. But `ServerName` is also in subjects, `source.server` and message ids, so a database that moves to
    another deployment arrives as a new stream (it resumes from SQL Server's own oldest unreleased transaction, nothing lost, but consumers see it
    under another server name), and patterns that overlap put two readers in one database. Not recommended without the guard below.
  * *Static shards with one logical server (needs code):* a lease per shard (`logminer:<server>:<shard>`), a per-database ownership check that
    fences position saves and releases (so overlapping patterns are refused instead of losing changes), an event session per shard. Positions stay
    keyed by database, so a database can move between shards while both are stopped.
  * *Dynamic rebalancing, as Kafka Connect does with group heartbeats (needs much more code):* per-database leases and a hand-over (stop, save,
    release, take over) on every membership change. That puts new code into the chain of custody (section 3), where every guarantee was found
    the hard way. Not worth it at this load.
* **What a second active pod would improve:** a smaller blast radius per pod, less to catch up after a takeover (with 1,200 databases the last one
  is current ~20 s after one, because layouts are read again, *measured*), and room for several large transactions at once (`MaxBufferedMb` is per
  database).
* **What decides failover time instead.** A stopped or killed pod is replaced in 0.6-1.5 s; a pod cut off from the network holds its lease until
  SQL Server's TCP keep-alive drops its session, 41-43 s (*measured*). The keep-alive is a setting of the instance (SQL Server Configuration
  Manager, TCP/IP, *Keep Alive*, 30,000 ms by default); a shorter one should shorten that case, **not measured**. A pod that is frozen but still
  connected keeps the lease until it is killed: Kubernetes' liveness probe does that (`/livez`).

So: one active pod and a hot standby per instance, and one deployment per instance. Revisit only when one instance's change rate approaches what one
pod can read (not measured yet), or when the ~20 s catch-up after a takeover matters; then static shards with a per-database ownership check.

## 8. Operations

* `max text repl size = -1`; CDC enabled per captured table; capture/cleanup jobs dropped (`infra/sqlserver`).
* State database `logminer` (`infra/sqlserver/setup-logminer-db.sql`); back it up with the instance.
* The push needs `ALTER ANY EVENT SESSION` (and `VIEW SERVER STATE`, which polling needs too; `experiments/23`). Without it the service polls.
* Event session `logminer_doorbell_<ServerName>`: created on start, dropped on stop, replaced after a crash. Nothing is written to disk.
* Instance sizing at 1,200 databases (*measured*: 8 GB ran out at ~1,030 databases with Query Store on; not the miner).
* Monitor: faulted streams, untracked tables, sink health, rows in `logminer.dbo.gaps`, foreign releases, and the *size* of log held
  (`sys.dm_db_log_stats.active_log_size_mb` where `log_reuse_wait_desc = REPLICATION`). The wait reason alone is normal: the bookmark holds
  the newest captured transaction. The miner being down retains log by design: alert on it, and do **not** run `sp_repldone` to free it. All of it is in
  `/metrics` and over OTLP (one meter, the same names on both ways; the standby reports the log too, by the same statement as the hold check), with
  example alert rules and a runbook per alert: [monitoring.md](monitoring.md). Besides the size, how long a database has held more than `MaxHeldLogMb`
  (sampled; the alert takes the hour from Prometheus' history, which a restart of both pods does not start over) and how long a position the miner
  made releasable has waited for `sp_repldone` (normally up to two release intervals) tell a log held *too long*. One state keeps log until a
  database's next captured change, by the bookmark's design: no captured change yet. Quiet after a catch-up saved in one checkpoint is released by the
  process that caught up, if it lives the few seconds that takes; otherwise it is held the same way (section 6, Open). `Heartbeat:ActionQuery` makes
  the change ([monitoring.md](monitoring.md#the-log-of-the-sql-server-instance-every-phase)).
* A stream that stops with `UndecodableChangeException` (a layout that cannot be derived) keeps its log. To give up the undecodable part:
  stop the service, `EXEC sp_repldone NULL, NULL, 0, 0, 1; EXEC sp_replflush` in that database, delete its row in `logminer.dbo.checkpoints`,
  start the service, request a historical load.
* JetStream: R1 loses on a NATS host power loss what was acknowledged since the last sync. `sync_interval: always` is not the answer: *measured*
  p50 6.5 s at 200 events/s (every message is synced on its own), `100ms` +0.8 ms, `1s` nothing measurable. Instead a change stays in SQL
  Server's log for `ReleaseIntervalMs` (10 s) after its checkpoint, however many follow, so with a shorter `sync_interval` what NATS lost is
  still there, and is published again by itself (section 3). Consumers see it as a repetition. R3 (three hosts) has no such window.
* Check the stream against the tables: request a load (README) and run `logminer-verify`.
* **Backups and restores** (Veeam and others; section 3, *Backups and restores*, all *measured*):
  * **A whole-server restore** (VM restore, Instant Recovery, a snapshot of the disks put back) is noticed at the next start, before anything is
    sent: per database a gap ("put back to an earlier state without a restore"), a load, and a new `source.incarnation`; consumers that keep a
    position per incarnation (nats.md) need nothing else. A run that outlives it ends when SQL Server is back ("SQL Server started again"), and the next
    one compares. It is not noticed for a database without a position from before it, or when the destination says nothing it can be compared with
    (it cannot tell, or the lost history is gone from it: logged at every start as `NOT COMPARED`, and counted in `logminer_databases_not_compared`; section 3). A
    JetStream account needs the consumer permissions of kubernetes.md for it.
  * Log backups (Veeam's "truncate logs", its periodic log backups, native ones), full backups, SIMPLE and back, BULK_LOGGED never take log the miner
    has not released. Alert on the **size** of a captured database's log and on log-backup jobs that fail (the wait reason then goes from REPLICATION
    to LOG_BACKUP), not on REPLICATION as such.
  * **A full log** (9002, "full due to REPLICATION") means the miner or NATS is down: start them; the miner releases on a full log and the next log
    backup frees it. To free it sooner, give the log room: `ALTER DATABASE ... MODIFY FILE (NAME = ..., SIZE = ...)` or `ADD LOG FILE` (a change of
    `MAXSIZE`/`FILEGROWTH` is refused on a full log). **Never** `sp_repldone @reset = 1` and never switching CDC off: both give up what was not read.
  * Restoring one database (also to a point in time, also a snapshot revert): a gap and a load follow by themselves. Under another name CDC stays only
    with KEEP_CDC (on another server: not measured); without it, enable CDC again and drop its jobs (until then the database is listed as not
    capturable).
  * A tail-log backup (`WITH NORECOVERY`) of a captured database: it is RESTORING (faults in the log, tried again) until `RESTORE ... WITH RECOVERY`;
    then it goes on by itself.
  * The state database restored from an older backup: repetitions, or a gap with a load (whose reason says "someone else released the log" and that a
    state database restored from an older backup looks the same: then it was the miner itself, before the restore). Lost: create it again, empty; the
    service resumes from SQL Server's own replication state.
  * Snapshot freezes: nothing to do. One that holds the whole server longer than 30 s restarts the service's run (critical lines in its log, then
    repetitions). Measured with SQL Server 2022's `SUSPEND_FOR_SNAPSHOT_BACKUP` on Linux (section 3, *Snapshot freezes*), not with a Windows VSS
    writer: that was not run.
  * An active process that is suspended (not its host) keeps its lease: the standby waits until it ends. Liveness probes or a watchdog end it; SQL
    Server does not.
