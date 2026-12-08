# The NATS stream: subjects, message format, ordering, delivery guarantees

What a consumer of logminer's JetStream stream gets, and what it can rely on. Each captured row change is one JSON message. This
page describes the format and the guarantees, and gives a recipe for a consumer that applies the changes correctly. Why the guarantees hold is in
[design.md](design.md#3-durability--chain-of-custody), section 3.

All examples on this page are real messages, from a scratch database `lm_doc_sample` captured as server `sql01` (those of `dbo.h`, from
`KeyChangeTests`); `...` marks where they are shortened.

## In short

| | |
|---|---|
| **Completeness** | Every committed row change of a captured table that is in the log is published. Uncommitted and rolled-back work never is. Some events can make changes go missing: someone else released the log, a restore, CDC switched off and on for a table, a renamed table, `ALTER TABLE ... SWITCH`. Each is recorded in `logminer.dbo.gaps` before the stream goes on. By default the affected tables are then loaded again into the stream ([historical loads](#historical-loads-in-the-stream)). DDL that gives existing rows a value without writing them only produces a warning in logminer's log ([schema changes](#schema-changes)). |
| **Start** | The stream begins where capture began (`StartPosition`). Rows that existed before that reach a consumer only through a historical load, so a new consumer starts with one. |
| **Delivery** | At least once. JetStream drops a message sent again with the same `Nats-Msg-Id` within the stream's duplicate window (10 minutes). After the window, a duplicate is stored again. |
| **Order** | Per database (default): the stream holds a database's events in commit order, and within a transaction in `seq` order. There is no order between databases. |
| **Transactions** | The events of a transaction are consecutive in their database's order and share `commit_lsn`; `txn_size` says how many there are. NATS does not deliver them atomically: a reader can see the first before the last has arrived. |
| **Durability** | SQL Server is allowed to truncate log only behind events that JetStream acknowledged, whose position is durable, and that the stream was checked to still hold. Until then, everything can be published again from the log. |
| **Retention** | The stream logminer creates keeps messages for 7 days (`MaxAgeDays`). A consumer that is further behind has lost messages. It must catch up from a [historical load](#historical-loads-in-the-stream). |
| **Heartbeats** | Off by default. When on, every database says how far its log was read, also when nothing of it changes, and goes silent when its stream is stuck ([heartbeats](#heartbeats)). |

## Stream and subjects

logminer creates the stream when it is missing (`ManageStream`, default `true`), and never changes one that exists. The stream it creates:

| | |
|---|---|
| name | `LOGMINER` (`LogMiner:Sink:NatsJetStream:Stream`) |
| subjects | `cdc.>` (`Subjects`) |
| storage, retention | file; limits, oldest discarded first |
| age | 7 days (`MaxAgeDays`) |
| duplicate window | 10 minutes (`DuplicateWindowMinutes`) |
| replicas | 1 (`Replicas`; 3 on a three-server cluster) |
| largest message | 8 MiB, but never more than the server's `max_payload` (1 MiB by default) |
| roll-ups | not allowed, unless `AllowRollup` (see [heartbeats](#heartbeats)) |

A stream you manage yourself (`ManageStream=false`) must keep messages the same way: retention `limits`, and no limit per subject. A stream that removes
messages by itself (interest or work-queue retention: what its consumers acknowledged; `max_msgs_per_subject`: the older messages of a subject) is not
supported. logminer says so at every start and in every health line, as an error (`the stream ... removes messages by itself (...), which logminer does
not support: ...`); it reads how the stream keeps messages at every connect, audit and check of receipts, so an edit of the
stream is noticed. It cannot keep its promises on such a stream:

- What the stream removes of what logminer acknowledged cannot be told from what it lost. At a start, a database whose receipt's message is not there any
  more goes on from its position and is not compared (`NOT COMPARED` in the log, `logminer_databases_not_compared`): a loss of the stream's, such as its
  tail after a power failure, is not noticed for it. (On a stream kept by limits that is a loss: the database goes back and publishes again.) A database
  whose receipt's message is still there is compared as on any stream.
- Before the log is released, the audit looks at the newest message logminer acknowledged of each database, and only at that one. A limit per subject
  keeps the newest of a subject, so the log is released as on any stream, and what the limit removed is gone without a line: the error above is the only
  sign. With interest or work-queue retention the release is refused (`THE LOG OF n DATABASE(S) IS NOT RELEASED`) whenever that newest message was
  consumed already, which with consumers that keep up is most passes; while no consumer has taken it yet, the log is released.

A message's subject is rendered from `LogMiner:Routing:DestinationTemplate`, by default `cdc.{server}.{db}.{schema}.{table}`; `{op}` is
available too. For example: `cdc.sql01.lm_doc_sample.dbo.orders`. `{server}` is `LogMiner:ServerName`, the same for every instance that captures
one SQL Server.

- **Filtering:** one table of every database is `cdc.sql01.*.dbo.orders`; one database is `cdc.sql01.tenant_0042.>`.
- **A subject is not an identity.** Each token keeps `A-Z a-z 0-9 _ -`, and every other character becomes `_` (`.` and spaces, too, so the
  subject stays valid). Tables `order.items` and `order_items` therefore share a subject. Identify a message by its payload (`source.db`,
  `source.schema`, `source.table`) or headers, not by the subject.

## A message

### Headers

```
Nats-Msg-Id: sql01:lm_doc_sample:608E0A435D99:0000003D:00000558:0046:0
Nats-Expected-Stream: LOGMINER
Content-Type: application/json
lm-db: lm_doc_sample
lm-table: dbo.orders
lm-op: c
lm-commit-lsn: 0000003D:00000558:0046
```

| Header | |
|---|---|
| `Nats-Msg-Id` | Deterministic id: identical when the same change is published again, and never that of another change of another server, database or incarnation. JetStream uses it to drop duplicates in its window. A change: `server:db:incarnation:commit_lsn:seq`. A row of a load: `server:db:incarnation:snap:<reading>:<n>`, plus `:begin` and `:end` for its markers. Names are percent-escaped, ASCII. |
| `Nats-Expected-Stream` | The stream the message was published for. A server that would store it in another stream refuses it instead. |
| `lm-db`, `lm-table`, `lm-op` | Database, `schema.table` and operation, so a consumer can route or filter without parsing the payload. Control characters, `%`, and spaces at the ends are percent-encoded. A heartbeat has no `lm-table`. |
| `lm-commit-lsn` | The transaction's commit position (changes only, not rows of a load, not heartbeats). |

### Payload

An insert, the first of two in one transaction:

```json
{
  "op": "c",
  "key": { "id": 1 },
  "before": null,
  "after": { "id": 1, "customer": "Ada", "amount": "120.50", "placed": "2026-11-26T10:15:00.2500000", "paid": false, "ref": "c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11" },
  "source": {
    "server": "sql01", "db": "lm_doc_sample", "incarnation": "608E0A435D99", "schema": "dbo", "table": "orders",
    "lsn": "0000003D:00000558:0044", "commit_lsn": "0000003D:00000558:0046", "begin_lsn": "0000003D:00000558:0029",
    "xid": "0000:00000457", "seq": 0, "txn_size": 2, "commit_time": "2026-11-26T09:38:23.487Z"
  },
  "ts_ms": 1795685903506
}
```

| Field | |
|---|---|
| `op` | `c` insert, `u` update, `d` delete, `r` a row of a historical load, `l` a load's marker, `h` a [heartbeat](#heartbeats). Consumers ignore operations they do not know. |
| `key` | The primary key (or unique clustered index) columns of the row, from `after` (from `before` for a delete). `null` for a table without one, and for load markers. A `u` can have another key in `before`: the row moved there ([operations](#operations)). |
| `before` | The whole row before the change: `u` and `d`. Otherwise `null`. |
| `after` | The whole row after the change: `c`, `u` and `r`. Otherwise `null`. |
| `load` | Only on `l`: `{"id", "phase": "begin" \| "end", "rows"}` (`rows` at the end). |
| `source.server` | `LogMiner:ServerName`. |
| `source.db`, `.schema`, `.table` | Where the row is: the names the table had **when the change was made**. |
| `source.incarnation` | The database's incarnation (its recovery fork and creation time). It changes when the database is restored or re-created. Positions can only be compared within one incarnation. |
| `source.lsn` | The log position of this row's change. |
| `source.commit_lsn` | The transaction's commit position: its place in the database's commit order. Absent on rows and markers of a load. |
| `source.begin_lsn` | Where the transaction began. |
| `source.xid` | SQL Server's transaction id (as `fn_dblog` shows it). |
| `source.seq` | The change's place in its transaction: ascending from 0. Numbers can be skipped when the transaction also changed replicated rows that are not captured. Absent on a load's rows and markers. |
| `source.txn_size` | How many events the transaction has. On a row of a load: the rows of its chunk. |
| `source.commit_time` | When the transaction committed, in UTC (SQL Server logs local time; logminer converts it with the server's time zone rules), to the millisecond. |
| `source.snapshot` | Only on `r` and `l`: the load's id. |
| `ts_ms` | When logminer encoded the message (its own clock, Unix milliseconds). It says nothing about order. |

**Positions** (`lsn`, `commit_lsn`, `begin_lsn`) are three fixed-width upper-case hex numbers, `VLF:block:slot`. Compared as strings, they are in
log order, so `(commit_lsn, seq)` orders a database's changes (within one incarnation).

### Operations

An update carries both images:

```json
{ "op": "u", "key": { "id": 1 },
  "before": { "id": 1, "customer": "Ada", "amount": "120.50", "placed": "2026-11-26T10:15:00.2500000", "paid": false, "ref": "c4b1a6f0-..." },
  "after":  { "id": 1, "customer": "Ada", "amount": "118.00", "placed": "2026-11-26T10:15:00.2500000", "paid": true,  "ref": "c4b1a6f0-..." },
  "source": { ..., "commit_lsn": "0000003D:00000570:0003", "seq": 0, "txn_size": 1 } }
```

**An update that changes the key** arrives as SQL Server logs it, and that depends on whether the primary key is the clustered index (*measured*,
SQL Server 2022 CU28: `experiments/43-heap-key-change.sql`, and through logminer with TDE on, `KeyChangeTests`):

- **The primary key is the clustered index** (as in `dbo.orders`): a delete and an insert of the same transaction
  (`UPDATE dbo.orders SET id = 3 WHERE id = 2`):

  ```json
  { "op": "d", "key": { "id": 2 }, "before": { "id": 2, "customer": "Grace", ... }, "after": null, "source": { ..., "commit_lsn": "0000003D:00000578:0005", "seq": 0, "txn_size": 2 } }
  { "op": "c", "key": { "id": 3 }, "before": null, "after": { "id": 3, "customer": "Grace", ... }, "source": { ..., "commit_lsn": "0000003D:00000578:0005", "seq": 1, "txn_size": 2 } }
  ```

- **The primary key is not the clustered index** (a heap, or a table clustered on other columns, with a nonclustered primary key): SQL Server changes
  the row where it is, and the change is a `u` whose `before` has the old key and whose `after`, and `key`, have the new one. From a heap
  `dbo.h (id int NOT NULL PRIMARY KEY NONCLUSTERED, v varchar(10) NOT NULL)` (a real message of `KeyChangeTests`, shortened),
  `UPDATE dbo.h SET id = 105 WHERE id = 101`:

  ```json
  { "op": "u", "key": { "id": 105 }, "before": { "id": 101, "v": "a" }, "after": { "id": 105, "v": "a" }, "source": { ..., "table": "h", "commit_lsn": "0000002E:00000268:0006", "seq": 0, "txn_size": 1 } }
  ```

**Rows that exchange their keys in one statement** are one `u` per row, in the order SQL Server changes them, and between the two, two rows have the
same key. `UPDATE dbo.h SET id = CASE id WHEN 201 THEN 202 ELSE 201 END WHERE id IN (201, 202)` moves row `(201, a)` onto key 202 while row
`(202, b)` is still there, then that row onto key 201:

```json
{ "op": "u", "key": { "id": 202 }, "before": { "id": 201, "v": "a" }, "after": { "id": 202, "v": "a" }, "source": { ..., "commit_lsn": "0000002E:00000270:0008", "seq": 0, "txn_size": 2 } }
{ "op": "u", "key": { "id": 201 }, "before": { "id": 202, "v": "b" }, "after": { "id": 201, "v": "b" }, "source": { ..., "commit_lsn": "0000002E:00000270:0008", "seq": 1, "txn_size": 2 } }
```

With a clustered primary key the same statement is two `u` that keep their keys and exchange the other values (`(201, a)` to `(201, b)`, `(202, b)`
to `(202, a)`; for two rows alike in every other column, two `u` whose `before` and `after` are the same). Rows shifted onto each other's keys
(`SET id = id + 1` over keys 1 to 3) are, with a nonclustered primary key, a `u` per row onto the key of the row that follows; with a clustered one,
a `d` of key 1, a `u` that keeps its key for keys 2 and 3, and a `c` of key 4. A `MERGE` that moves a row onto a key, or inserts one there, and
deletes the row that had it can log the move or the insert first: on a heap, `u (1, a) to (2, a)` or `c (2, m)` while row `(2, b)` is still
there, then `d (2, b)` (the insert first with a hash join; on a heap with a `varchar(max)` column with a loop join, where a hash join deleted
first: the order is the plan's); on a clustered key, the deletes first.

A `u` is the change of one row: the row that was `before` is now `after`. When the keys differ, the row has left `before`'s key, and a row that is
still under `after`'s key leaves it later in the same statement. Upserting `after` alone keeps the row under its old key as well;
[Writing a consumer](#writing-a-consumer) applies it so that the copy ends with the table's rows.

A transaction that is rolled back (or the part of one undone by a savepoint rollback) publishes nothing.

### Values

| SQL Server | JSON | Example |
|---|---|---|
| `bit` | boolean | `true` |
| `tinyint`, `smallint`, `int`, `bigint` | number | `42` (beyond 2^53, a `bigint` loses precision in JavaScript's `JSON.parse`) |
| `real`, `float` | number | `0.25` |
| `decimal`, `numeric`, `money`, `smallmoney` | string, exact, with the column's scale | `"120.50"` |
| `date` | string | `"2026-11-26"` |
| `time` | string | `"10:15:00.0000000"` |
| `datetime`, `datetime2`, `smalldatetime` | string, without a zone (as stored) | `"2026-11-26T10:15:00.2500000"` |
| `datetimeoffset` | string with offset | `"2026-11-26T10:15:00.0000000+01:00"` |
| `char`, `varchar`, `nchar`, `nvarchar` | string | `"Ada"` |
| `uniqueidentifier` | string | `"c4b1a6f0-4f3e-4d2a-9b7e-2f0c5a1d9e11"` |
| `binary`, `varbinary`, `rowversion`, `hierarchyid`, `geometry`, `geography` | base64 of the stored bytes | `"AAAAAAAAB9E="` |
| `xml`, `sql_variant`, `text`, `ntext`, `image`, an off-row (`max`) value | not in the log: `{"unavailable": true}` | |
| `NULL` | `null` | |

- **`{"unavailable": true}` means "not known", not "empty".** A value that is not in the log (see the table), or that would make a message larger
  than the server accepts, comes like this, never in a key column. In a load the same columns have their values, except one that would make the
  load's message larger than the server accepts: that is unavailable there too, and a row of a load is upserted as it is (a value it lacks is not
  known afterwards, not the copy's, which a gap may have left stale). A consumer keeps what it had for that column of the row the change is of
  instead of overwriting it ([Writing a consumer](#writing-a-consumer) takes it from the row the change takes away); a row inserted has it
  unavailable until a load.
- `char`/`varchar` bytes that are not valid text in the column's code page come as `{"undecodable": "<base64>"}`. An `nvarchar` holding half a
  surrogate pair comes as a `\ud83d` escape, exactly as stored.

### Schema changes

There are no DDL messages. Each image has the columns its table had **at the moment of the change**. Changes made before a DDL statement keep
the old shape, even when they are published after it. Treat the set of columns as open. Measured on SQL Server 2022:

| DDL | What arrives |
|---|---|
| `ADD c ... NULL` | later images have `c` (`null` until a row is given a value) |
| `DROP COLUMN c` | later images do not have `c` |
| `ADD c ... NOT NULL DEFAULT x` | later images have `c`. The rows that existed get `x` **without being written**: nothing is published for them, no gap is recorded, no load is requested. A row's next change shows its value. logminer logs a warning: `column c was added with a value for the rows that existed` |
| `ALTER COLUMN` that converts values (`int` to `bigint`, ...) | later images have the new type. The existing rows are converted **without row changes in the log**: as above, with the warning `the values of column c were converted from ... to ...` |
| `sp_rename` of a column | refused by SQL Server on a CDC table (Msg 4928, `Cannot alter column ... because it is 'REPLICATED'`) |
| `sp_rename` of the table | later changes come under the new name, on the new subject. A gap `Renamed` is recorded, and by default a load of the table under its new name follows, because the consumer's rows are under the old one |

After either warning, a consumer that needs the existing rows' new values applies the DDL to its copy, or requests a load of the table. A table
that is dropped publishes nothing more.

## Ordering

- **Per database, in commit order** (`LogMiner:Routing:PartitionKey` = `Database`, the default). logminer publishes one database's messages one
  at a time: the next goes out only after JetStream acknowledged the one before. So a lost message is never overtaken by a later one, and the
  stream sequence of one database's messages follows `(commit_lsn, seq)`. Databases are independent: their messages interleave in no particular
  order.
- **Within a transaction**, in `seq` order (log order), and consecutive: no other transaction of the database comes in between.
- **A subject filter keeps the order.** A consumer of one table's subject sees that table's changes in commit order, but only part of each
  transaction, so `txn_size` counts events it will not see.
- **Rows of a load** come at their place in the database's order, between its transactions (see below).
- **`PartitionKey` `Table` or `RowKey`** orders per table or per row instead. One transaction's messages can then be stored in another order,
  and a consumer has to keep its position per table or row. The service logs a warning, and loads cannot be checked by `logminer-verify`.
- **Order to the consumer is the consumer's affair.** JetStream delivers a consumer's messages in stream order. A consumer with several messages
  in flight (`MaxAckPending` > 1 with parallel workers), or several consumers on one database, can apply them out of order. Apply one
  database's messages in order (for example, one ordered worker per database).

## Delivery guarantees

### The chain

1. The change is in SQL Server's log, and SQL Server keeps that log (CDC holds it for replication) until logminer releases it with
   `sp_repldone`.
2. logminer reads it only once it is on disk, publishes it, and waits for JetStream's acknowledgement (`PubAck`) from the configured stream. A
   subscriber that happens to answer does not count, and neither does another stream.
3. It saves its position, durably and fenced by its lease, in the state database on the instance.
4. It releases the log only behind such a position. Before that, it checks that the stream still holds the newest message it acknowledged, under
   its id. If the stream lost acknowledged messages (a NATS host lost power before its `sync_interval`), logminer goes back to a safe position
   and publishes them again by itself; further back, to the newest change the stream still holds, when it lost more (restored from an older
   backup), and what SQL Server no longer has is then a recorded gap. Until it can, it releases nothing, and the log says `THE LOG OF ... DATABASE(S)
   IS NOT RELEASED`.

So if logminer, NATS or the network fails at any point, the change is still in SQL Server's log and is published again.

### When a message comes more than once

- logminer restarted, or a failure rewound a database to its last durable position (at most about a checkpoint interval of messages). Within the
  duplicate window, JetStream drops these by `Nats-Msg-Id`.
- The resend comes later than the window: after an outage longer than 10 minutes, or when logminer republishes what a NATS server lost. Then
  the duplicate is stored again, *behind newer messages*.
- A chunk of a historical load is read again. Its rows get a new id (each reading is different), so they are stored again. They are upserts.
- The consumer's own redelivery: JetStream redelivers what a consumer did not acknowledge in time.

Never: a message that was not acknowledged and is skipped, or a later message of a database stored in front of an earlier one that was lost.

### When changes may be missing

Some changes cannot be published at all:
- log released by someone else (a CDC capture job, `sp_repldone` by hand)
- a database restored or re-created (a new `incarnation`)
- the whole server put back to an earlier state without a restore (a VM restore, Instant Recovery, a snapshot of the disks put back): its databases
  keep their incarnation, and what was published after the backup is not their history any more. Each such database goes on under a new
  `incarnation` (the same database: a generation of its incarnation), from where its log begins
- CDC disabled and enabled again on a table
- rows moved by `ALTER TABLE ... SWITCH`
- a renamed table

logminer records each in `logminer.dbo.gaps` before the stream goes on. With `OnGap: Resync` (the default) it requests a historical load of the
affected tables in the same transaction. The stream then carries a complete load, from which a consumer can correct its copy, deletes
included. The stream itself has no gap message: the load is the signal, and `logminer.dbo.gaps` says why.

**A database that goes on as a new generation** (the whole server put back, or a position beyond the end of its log). What a consumer sees: the same
subjects and `lm-db`, and from one message on a new `source.incarnation` (a new hash of 12 hex digits; the generation is in its input, not in the
JSON), so new message ids too, its changes from where the database's log begins now (some it has applied before, under the old `incarnation`), a load
of every captured table (`OnGap: Resync`), and its heartbeats under the new `source.incarnation` as well (their ids begin like its changes'). Nothing
of it is dropped as a duplicate or passed over by position: positions are compared within one `incarnation` only. What an operator sees: a `Broken`
gap in `logminer.dbo.gaps` whose reason begins with `the database was put back to an earlier state without a restore` and names the old and the new
identity (`<incarnation>~<n>.<tag>`: the generation `n` and a random tag, also in `logminer.dbo.checkpoints.incarnation`), the log's critical line
`IT WENT BACK TO AN EARLIER STATE`, `logminer_gaps_total` counting it, and the alert `LogMinerGapRecorded`
([monitoring.md](monitoring.md#logminergaprecorded)). A run that outlived the restore ends first (`SQL Server started again since this run began`, or
error 50004: `the log ends at ..., before ... which was read earlier`), which `logminer_runs_failed_total` counts.

## Historical loads in the stream

A load is requested in the state database (see the [README](../README.md#historical-loads)), or by a gap. It runs inside the database's live
stream, without locking the table except for a chunk read again three times in a row (below), and publishes on the table's subject:

```json
{ "op": "l", "key": null, "before": null, "after": null, "load": { "id": "req1.dbo.orders", "phase": "begin" },
  "source": { "server": "sql01", "db": "lm_doc_sample", "incarnation": "608E0A435D99", "schema": "dbo", "table": "orders", "lsn": "0000003D:00000580:0007", "snapshot": "req1.dbo.orders" } }
{ "op": "r", "key": { "id": 1 }, "before": null, "after": { "id": 1, "customer": "Ada", "amount": "118.00", ... },
  "source": { ..., "lsn": "0000003D:00000588:0001", "txn_size": 1, "snapshot": "req1.dbo.orders" } }
{ "op": "l", "key": null, "before": null, "after": null, "load": { "id": "req1.dbo.orders", "phase": "end", "rows": 1 },
  "source": { ..., "snapshot": "req1.dbo.orders" } }
```

- **Between `begin` and `end`, every row the table has at the end was either loaded (`r`) or changed (`c`/`u`).** A key the consumer holds that
  was neither does not exist any more: delete it. This is how deletes inside a gap are found.
- `rows` is the number of rows loaded. If fewer different keys arrived, the load is not whole: apply its rows, but delete nothing on its account.
- A load that starts over (a restart, a fault) begins again with the same `id`. Rows can arrive more than once; they are upserts.
- **`r` rows have no `commit_lsn` and no `seq`.** They have no place in the commit order. They neither move a consumer's position nor are
  compared with it. A consumer that did so dropped a change that came right behind a load.
- Rows a transaction changed while their chunk was read are left out of it: their changes carry them. So a value that is not in the log (off-row,
  `xml`) of such a row is what the copy had for it: wrong if a gap lost a change of it, until a load reads the row, and nothing says so. That
  includes a row updated twice in one transaction (it keeps its value, below): before a review of fix4 its value became `{"unavailable": true}`
  there, which said so; a model of the recipe (scratch, not in the repo) counted up to 21 more such stale values per 2,000 histories of a gap's
  load than before (31 to 120 in all, by kind of table and statements a transaction), none on a whole copy or in a first load. A chunk is read again when such a transaction brought a row onto a key and a row left that
  key in it ([Writing a consumer](#writing-a-consumer)).
- A table needs a primary key or a unique clustered index to be loaded.

## Heartbeats

Off by default. With `LogMiner:Heartbeat:IntervalSeconds` every captured database publishes a heartbeat at most that often, also when none of its
tables changes. Debezium's nearest setting is `heartbeat.interval.ms`, but its heartbeats go to one topic per connector (by default), are made by a
timer and are meant to move an offset; how they work and where these differ (per database, made after the acknowledgements, never through a spool with
`AckOn=Spooled`): [design.md](design.md#debeziums-heartbeats-and-where-logminer-differs). The format of logminer's heartbeat, as `HeartbeatTests` pins it
(this example is that test's, not a captured message; on a stream that allows roll-ups it carries `Nats-Rollup: sub` besides):

```
Nats-Msg-Id: sql01:tenant_0042:942A93C48466:hb:1796552100250
lm-db: tenant_0042
lm-op: h
```

```json
{ "op": "h", "key": null, "before": null, "after": null,
  "source": { "server": "sql01", "db": "tenant_0042", "incarnation": "942A93C48466", "lsn": "0000003D:000005A0:0003" },
  "heartbeat": { "read_at": "2026-12-06T10:15:00.125Z", "last_commit_lsn": "0000003D:00000558:0046", "interval_ms": 60000 },
  "ts_ms": 1796552100250 }
```

- **What it says:** the database's log was read through `source.lsn` by a read that began at `heartbeat.read_at`, and every change committed at or before
  `source.lsn` that is published at all was acknowledged by JetStream before this message, so it is in the stream ahead of it. That is a statement of
  progress, not of completeness: what is inside a recorded gap (`logminer.dbo.gaps`) is not published at all. A transaction whose commit had completed
  before `read_at` (logminer's clock) is at or before `source.lsn`.
- `heartbeat.last_commit_lsn` is the `commit_lsn` of the newest change of the database that was acknowledged before it, as far as this run of logminer
  knows (`null` after a start until a change is published). `interval_ms` is the setting, `ts_ms` when it was sent; `Nats-Msg-Id` is different for every
  heartbeat, so de-duplication never drops one.
- **Subject:** `LogMiner:Heartbeat:DestinationTemplate`, by default `cdc.{server}.{db}._heartbeat` (only `{server}` and `{db}`, and `{db}` must be in it).
  It has another number of parts than `Routing:DestinationTemplate` (the service does not start otherwise), so it is never a table's subject.
  `cdc.sql01.*._heartbeat` gets the heartbeats of a server, `cdc.sql01.tenant_0042._heartbeat` those of one database.
- **Order:** made only after every change it speaks of was acknowledged, so a consumer that applies a database's messages in stream order has seen every
  change up to `source.lsn` when it sees the heartbeat. A change behind it has a later commit, unless it is a repetition (a fault or a restart publishes
  again from the last saved position, as for any message). A change committed after `source.lsn` may also come before it: logminer does not wait for a
  heartbeat's acknowledgement before it publishes the next changes.
- **When:** only at the end of a read that reached the end of the database's log, with nothing published and not acknowledged, and once per interval at
  most. A database whose stream is stuck, faulted, behind (a long catch-up) or not captured any more sends none: **their absence is the alarm**. A
  `Latest` start sends none before its start point is saved. A heartbeat that fails, or that nobody answers (a subject the account may not publish to),
  is not repeated before the next interval and changes nothing else: the changes go on as before. A database has at most one heartbeat unanswered.
- **Kept:** a stream that does not allow roll-ups keeps every heartbeat until its limits: about 520 bytes each (*measured*, nats-server 2.15.3), so
  1,200 databases at one a minute take about 0.9 GB a day, 6.3 GB over the 7 days of the stream logminer creates. logminer says so at start, with the
  estimate for the databases it captures. A stream that allows roll-ups keeps only the newest heartbeat of each subject: heartbeats then carry
  `Nats-Rollup: sub`. That is a trade-off: a stream that allows roll-ups lets anybody who may publish to it purge a subject with one message
  (`Nats-Rollup: sub`), a table's too, or the whole stream (`Nats-Rollup: all`; measured on nats-server 2.15.3). So the stream logminer creates
  allows them only with `LogMiner:Sink:NatsJetStream:AllowRollup=true` (default `false`), and then only logminer may publish to it; a stream that exists
  is changed with `nats stream edit LOGMINER --allow-rollup` (natscli 0.5.2). logminer reads the stream again at every audit, about once a minute while
  it sends heartbeats, and when a roll-up is refused, so an edit either way applies to the next heartbeats, without a restart. A stream with
  `deny_purge` cannot allow roll-ups (nats-server 2.15 refuses the two together, and an edit cannot cancel `deny_purge`).
- **A subject is not an identity here either:** databases whose names become the same token (`tenant.1` and `tenant_1`) share a heartbeat subject, and a
  roll-up keeps only the newer of their heartbeats, so the one that went silent would not show there. Tell them apart by `source.db` (or `lm-db`);
  logminer's own `logminer_heartbeat_stale_databases` counts each database.
- **Not a change:** no `commit_lsn`, no `seq`, no `lm-commit-lsn`, no row. It neither moves a consumer's position nor is compared with it. Consumers ignore
  operations they do not know; `logminer-verify` passes over heartbeats. **Upgrade `logminer-verify` before switching heartbeats on:** one from before
  heartbeats counts each as a message it cannot read and reports `RESULT: DIFFERENT`. On a stream that allows roll-ups, where each heartbeat replaces
  the one before, it does not call the messages missing inside the stream gone: the server keeps no subject of what it removed (*measured*,
  nats-server 2.15.3), so a replaced heartbeat cannot be told from a deleted change there; a change that is missing is found by its comparisons.
- **As a dead man's switch:** per database, alert when its subject has had no message for a few intervals (by the message's time or `read_at`); per
  server, when `cdc.sql01.*._heartbeat` has had none. logminer's `/metrics` count the databases without a heartbeat for three intervals
  (`logminer_heartbeat_stale_databases`).
- **Quiet databases** publish heartbeats, but their position in SQL Server only moves with captured changes. `LogMiner:Heartbeat:ActionQuery` (Debezium's
  `heartbeat.action.query`) runs a statement in every captured database once per interval: an update of a CDC-enabled table then publishes a change, on
  that table's subject.
- With a spool that acknowledges what is on its own disk (`Sink:Spool:AckOn=Spooled`) there are no heartbeats: their claim would not be true at the
  destination. Nor after a switch to `AckOn=Delivered`, until what the spool still holds of the run with `AckOn=Spooled` is delivered.

## Writing a consumer

Per database incarnation `(source.server, source.db, source.incarnation)`, keep a **position**: the last `(commit_lsn, seq)` applied. Store it
together with what you applied (one transaction), so the two cannot disagree after a crash. Then:

```
for each message, in stream order (one database's messages in order):
    stream = (source.server, source.db, source.incarnation)
    switch op:
      c, u, d:
          pos = (source.commit_lsn, source.seq)          # strings compare in log order
          if pos <= position[stream]: acknowledge; continue    # a duplicate: applied before, changes nothing below
          if (source.incarnation, source.commit_lsn) != that of the table's previous change:   # per table, for one transaction
              aside = {}, written = {}, came = {}, left = {}, mine = {}
          load = the table's open load, if it has one
          u, d: take away the row before; b = its key (a d: key; a u: the key columns' values in before)
                if (a d, or a u whose b is not key) and aside[b] holds a row that is before:
                    taken = remove the first such row from aside[b]
                    left[b] += 1
                    if came[b] = left[b] and b in mine and rows has b and written[b] is before:
                        remove b from load's touched keys and from mine      # as many left as came: which stays, the load says
                elif written has b and written[b] is not before:  taken = none     # the copy never had it (below)
                else: taken = remove rows[b]
                      if written has b:                                # the row this transaction wrote there leaves
                          if a d, or a u whose b is not key: left[b] += 1
                          aside[b] = []                                # what is still set aside there is stale (below)
                          if came[b] >= 1 and there is a load: taken = none   # its values only: a row alike the copy lacks may have left
          c, u: if a c, or a u whose b is not key:          # a row came onto key
                    if rows has key: append rows[key] to aside[key]          # it leaves later in this transaction
                    came[key] += 1
                rows[key] = after, its columns that are {"unavailable": true} from taken (none taken: they stay so)
                written[key] = after, as it came
                if there is a load and key is not in its touched keys: add key to them, and to mine
          position[stream] = pos
      r:  upsert after                                  # position untouched
          if the table has an open load with this id: add key to its loaded keys (a set: a re-read chunk counts once)
          # an r after its load's end (a chunk read again) is only an upsert
      l:  begin: if a load with this id is open: start it over (both sets empty again)
                 else open it: loaded keys = {}, touched keys = {}
          end:   if no load with this id is open: ignore    # it began before you started reading (a load you lost: below)
                 if size(loaded keys) >= load.rows:        # the load is whole
                     delete every key of the table that is in neither set
                 # else: rows of the load are missing; delete nothing
                 close the load
      h:  ignore, or note that everything of the database up to source.lsn has arrived   # position untouched
      other: ignore
    acknowledge
```

A row *is* `before` when every column both have is equal; a value `{"unavailable": true}` on either side matches. Compare like with like:
`written` holds after images as they came, so compare them with `before` as it came; `aside` holds rows of your copy, so compare them with `before`
as your store would keep it. A store that keeps a value otherwise than it came (a `datetime2` with six digits, a `float` printed again, a
`decimal` with another scale, padded `char`, an `ALTER COLUMN` conversion you did not apply) gives back a row that is not the `before` of its own
next change: compared with that, the recipe keeps a row the table no longer has (an insert whose key changes, on a clustered key), and loses one of
two alike rows that exchange their keys on a heap (found by a review; `DocsConsumerTests`).

`aside`, `written`, `came`, `left` and `mine` are part of what was applied: store them with the position. A consumer that comes back between two changes of
a transaction without them takes the second for the delete of the row the first one wrote. So is every table's open load, its id, its loaded keys
and its touched keys: a consumer that comes back during a load without it takes the load's end for that of one that began before it started
reading, and ignores it, so the rows a gap deleted stay in the copy, and nothing says so (one that kept the load open but lost its sets deletes
nothing either: its loaded keys are short). One that lost them anyway does not delete on that load's end: it has the table loaded again (README,
*Historical loads*), and until that load has ended the copy may hold rows the table does not have (found by a review; not in the tests' consumer,
which never comes back). Applying a table's changes of one transaction as one unit
instead needs to know where they end: a consumer of the whole database collects `txn_size` changes with that `commit_lsn`, passing over a `seq` it
already has (a repeat that came after the duplicate window); a consumer of one table's subject cannot know (`txn_size` counts every table's changes,
and nothing marks a table's last), so it stores them.

`logminer-verify` (`src/LogMiner.Verify/StreamVerifier.cs`) follows a table's rows through key changes the same way, and keeps the row of a case
below that cannot be told as one that may not be there, until a load says ([design.md](design.md#comparing-tables-with-the-stream)).

**Why `aside`, `written`, `came`, `left` and `mine`.** A `u` is the change of one row: the row that was `before` is now `after`. With a clustered primary
key a `u` keeps its key, and on a copy that holds the table's rows nothing is set aside: there the recipe does what "upsert `after`; delete a `d`'s
key" does. With a nonclustered primary key (a heap, or a table clustered on other columns) a `u` can move its row to another key
([operations](#operations)), and of rows that exchange their keys in one statement the first arrives on a key whose row has not moved yet: that row
is set aside until its own change (a `u`, or the `d` of a `MERGE`) takes it away. A value that is not in the log comes from the row a change takes
away: an insert, or a row moved where nothing was taken away, has it unavailable until a load (before, it took that of the row under its key,
another row: found by a review). Each way was applied to the real stream of every case of `KeyChangeTests` (one row; two rows exchanging their keys;
two such rows alike in every other column; a key changed and changed back in one transaction; an inserted row whose key changes in its transaction;
three rows shifted onto the next key, also alike; a `MERGE` that moves a row onto, or inserts one on, the key of a row it deletes, also alike, and
with off-row values), from a copy that held the table's rows, and compared with the table (*measured*, SQL Server 2022 CU28 on Linux, TDE on):
- `u: upsert after` (this page before) keeps the row under its old key too: one row, changed and changed back, the insert, the shift. In an exchange
  it gives each row the other row's off-row values. After a `MERGE` that moves a row onto a key, or inserts one there, and deletes the row that had
  it, the delete takes the row that arrived.
- Delete before's key, then upsert `after`, message by message: in an exchange, a shift or such a `MERGE` it deletes the row the message before wrote
  there.
- Delete before's key only if the row there is `before`, then upsert `after`: loses one of two alike rows that exchange their keys or shift, and
  the row of such a `MERGE` of alike rows; leaves an off-row value unavailable in an exchange, and gives the row such a `MERGE` inserts the value of
  the row it deletes.
- The recipe above: right in every case, with a clustered primary key, a heap and a table clustered on another column; the row a `MERGE` inserts
  has its off-row value unavailable until a load (the next load gave it).

**Before the copy is whole** (a first load, when the stream began after rows were there; a gap's load), some histories publish the same changes:
two rows alike in every other column that exchange their keys in one statement, and one row moved onto the other key and back in two (`(1, x)` to
`(2, x)`, then `(2, x)` to `(1, x)`); alike rows shifted onto the next key, and one row moved on twice; a `MERGE` on a heap that inserts a row, or
moves one, onto the key of a row alike that it deletes, and an insert, or a move, deleted again. Rows that differ only in values that are not in the
log are alike too. A copy that has the rows tells them apart; one that lacks them takes them for the second, and lacks a row. So a load reads a chunk
again when a transaction committed while it was read brought a row onto a key and a row left that key later in it: for a table whose primary key is
not the clustered index every such transaction counts (a scan in physical order may meet neither the row that came nor the one that left: *measured*,
[design.md](design.md#4-historical-loads-snapshots)), for one whose primary key is the clustered index only where the key is among the chunk's rows
or the transaction shows a key that is not the clustered index (a `u` that moves a row, a second row arriving on a key before one left it). The
chunk's rows then come after those changes, and the load's end leaves the copy with the table's rows. A chunk read again three times in a row is read
under a lock on its table, so a busy table does not hold its load up for ever. *Measured* with the first load
reading the rows while they changed (`KeyChangeTests`): every way above was then right except `u: upsert after` (changed and changed back, the
insert whose key changed: its rows stay, as the load saw them changed). Before, with no second reading, the recipe lacked a row in each case
above (*measured*: two alike rows exchanging keys, an alike shift, both alike `MERGE`s, on the heap and on the other table), and nothing said so. A load that begins after the change reads the rows anyway. `written` is for such a copy too: a row that a
`u` moved onto a key the copy had nothing under is not taken away by the change of the row that was there unseen; and while a load runs, a row this
transaction wrote on a key a row came onto in it, that a change takes away again, gives no value that is not in the log (it may stand for a row
alike that the copy lacks: found by a model of the recipe). Where no row came onto the key the row under it is the same row all along: a row updated
twice in one transaction keeps its value (before, the rule took nothing there and the row's value became not known, on a clustered key too: found by
a review); after a gap that value may be the stale one, as for any row a transaction changed while its chunk was read (*Historical loads in the
stream*). A copy that holds a row the table no longer has (a gap, while its load runs), when a transaction inserts a row alike on its key
and deletes it again (or a clustered key changes there and back): the delete takes the stale row set aside, and the row inserted would stay as one
the load saw changed. `came`, `left` and `mine` leave such a key to the load: the row that came onto it in the transaction is `before` as well, as
many rows left it as came onto it (so what is there afterwards is what was there before the transaction: the copy's row, or none), and this
transaction made the key touched, so the load keeps it only if it reads it (found by a review; read from the recipe and its tests,
`DocsConsumerTests`, not measured on a server). `left` counts a row that leaves where it may be one that came: one taken from `aside`, or the row
this transaction wrote; not one the copy never had. A key that more rows came onto than left, or a key an earlier transaction of the load
touched, stays touched.
When the row this transaction wrote on a key leaves it again, a row that another one arrived on there had to leave in that statement (the key is
unique at a statement's end), so what is still set aside under it is a stale row of the copy: it goes, and a later arrival that leaves again does
not take it (before, it did, the row that arrived stayed and the load's end kept a row the table does not have: found by a review). For the same
reason a `u` that keeps its key is of the row under it, never of one set aside (before, an insert alike a stale row, then its update, took the stale
row's value that is not in the log). Until a review of fix4 the key was left to the load only where one row came onto it: a key that rows alike
came onto more than once in a transaction, on a stale row of the copy, kept a row the table does not have after the gap's load, on a clustered key
too, and nothing said so ("c 2y, d 2y, c 2y, d 2y" on a stale 2y; `DocsConsumerTests`). A model of the recipe (not in the repo) left such a row
after a gap's load in 66 of 104,000 such histories with up to four statements a transaction before `left`, in none with it, and in none of 624,000
histories (whole copies, first loads and gaps' loads, up to two and up to four statements) did `left` bring a row or a value wrong that was right
before.

A heartbeat's claim holds for the history it was read in. When the whole server is put back to an earlier state and nothing captured was published
after the backup (only other tables were written, and heartbeats went out), the database keeps its incarnation (nothing it published is reused by the
history that follows), and changes written after the restore come behind a heartbeat whose `source.lsn` is beyond their commit positions: a consumer
that took the heartbeat as a mark that nothing below it can come any more would drop them. Keep the position from changes only, as above (found by a
review, *measured*: 30 changes after such a restore behind a heartbeat that said the log was read through a later position; the consumer above lost
none of them).

- **One position per incarnation.** A restored database starts a new incarnation; positions of the old one mean nothing for it, and a load
  follows by default. So does a database after a whole-server restore: what it publishes afterwards would take positions (and message ids) that
  were published for other changes, so it goes on under a new incarnation, and what was published under the old one after the backup is another
  history, which the load that follows settles. Expect changes under the new incarnation that you have applied before (from where its log begins):
  applied again in commit order, they end where they were.
- **Transactions as a whole:** to apply them atomically, buffer a database's events until `txn_size` of them with the same `commit_lsn` have
  arrived (consecutive in the stream), passing over one whose `seq` you already have (a repeat). This works only when the consumer sees every table
  of the database.
- **With `PartitionKey` `Table` or `RowKey`:** keep the position per table, or per row, instead. With `RowKey`, a `u` that moves a row is in the
  order of its new key only, and a change of its old key, or of the other row of an exchange, can be stored before it; the recipe's sets also
  need a table's changes of a transaction in `seq` order. The recipe was measured with the default (`Database`), and is not shown right with
  `RowKey` for a table whose primary key is not the clustered index.
- **Too far behind:** if the consumer's position is older than what the stream still holds (`MaxAgeDays`), request a load of the tables
  instead of reading on.
- **Check it:** `logminer-verify` reads the stream as a consumer and reports every place where it does not match its tables (see the
  [README](../README.md#does-the-stream-match-the-tables)).

## What is not guaranteed

- **Exactly once.** Deduplicate by position, as above.
- **Order between databases**, and order between tables with `PartitionKey` `Table` or `RowKey`.
- **Atomic transactions** in NATS: a reader can see part of one.
- **Values that are not in the log** (`xml`, `sql_variant`, legacy and off-row LOBs) in changes: `{"unavailable": true}`. Loads have them.
- **A gap message in the stream.** The load that follows is the signal; `logminer.dbo.gaps` says what and why.
- **Rows that DDL changes without writing them** (`ADD ... NOT NULL DEFAULT`, an `ALTER COLUMN` that converts values): only a warning in
  logminer's log. Apply the DDL to your copy, or request a load.
- **Rows from before the capture began**: only a load brings them.
- **A stable subject per table.** A rename moves it, and different names can map to one subject.
