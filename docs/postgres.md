# The Postgres sink: tables, guarantees, how to consume

`LogMiner:Sink:Type` = `postgres` stores every message as a row of a Postgres table instead of publishing it to NATS. The payload is the same JSON
envelope that [nats.md](nats.md) describes (fields, values, operations, historical loads); this page is about the tables, what the sink guarantees,
and how a consumer reads them. The settings are in [kubernetes.md](kubernetes.md#postgres). It is a sink of its own project
(`src/LogMiner.Postgres`), plugged in as [extending.md](extending.md) describes.

## In short

| | |
|---|---|
| **Order** | Per key (by default per database): the rows of a key have ascending `seq` in the order the database committed them. The calls of one stream (database) are stored one at a time, so its rows commit in the order of `seq`. Across streams, `seq` order is *not* the order in which rows become visible: read per key, or delete what you processed ([consuming](#consuming)). |
| **De-duplication** | Exact while the row is in the table: `message_id` is unique, and a message sent again is not stored again. After a consumer deleted a row, a message sent again is stored again, behind newer rows. |
| **Durability** | A call is acknowledged when its `COMMIT` has returned without a warning. `COMMIT` is never cancelled and every transaction writes, so with a synchronous standby nothing is acknowledged that the standby has not confirmed, once Postgres has taken the standby up (not yet in the moment after `synchronous_standby_names` is set: [durability](#durability)). A Postgres with `synchronous_commit` or `fsync` off, and an `UNLOGGED` table, are refused, unless `AllowUndurableCommits`. |
| **Losses** | A Postgres restored from an older backup, or a standby that took over without the newest commits, is noticed through `receipts`: the miner stops releasing log and publishes again what SQL Server still has, from the newest change of the stream the destination still holds (kept in `streams`; from its safe position, `ReleaseIntervalMs` back, when that is newer); what SQL Server no longer has is a recorded gap. |
| **One miner per schema** | A schema belongs to the miner (`LogMiner__ServerName`) that made its destination's row; a sink of another miner is refused at the start ([why](#one-miner-per-schema)). |
| **Retention** | The consumer's: delete the rows you processed. The sink never deletes. |
| **Payload** | `bytea`, byte for byte as encoded. Not `json` or `jsonb`: see [Values](#values-and-names). |

## Tables

The sink creates what is missing in its schema (`Schema`, default `logminer`; `ManageSchema`, default `true`), with the index of a table it creates,
and never changes what exists:

```sql
CREATE TABLE logminer.events (
    seq          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id   text NOT NULL UNIQUE,   -- the message's deterministic id (nats.md, "Headers": Nats-Msg-Id)
    stream       text,                   -- the ordered stream: database#incarnation; NULL for rows of a historical load
    database     text,                   -- the source database
    position     bytea,                  -- the position in the stream (commit LSN and sequence, big endian); NULL for rows of a load
    destination  text NOT NULL,          -- the subject the NATS sink would publish it on (cdc.<server>.<db>.<schema>.<table>)
    key          text NOT NULL,          -- the order: the database, or database/schema.table, or the row's key (PartitionKey)
    content_type text,                   -- application/json
    headers      jsonb,                  -- {"lm-db": ..., "lm-table": ..., "lm-op": ..., "lm-commit-lsn": ...}
    payload      bytea NOT NULL,         -- the JSON envelope (nats.md, "Payload")
    stored_at    timestamptz NOT NULL DEFAULT now());
CREATE INDEX events_key_seq ON logminer.events (hashtextextended(key, 0), seq);  -- a hash: a key can be longer than a btree entry holds

CREATE TABLE logminer.destination (id uuid PRIMARY KEY, owner text NOT NULL, created timestamptz NOT NULL DEFAULT now());
CREATE UNIQUE INDEX destination_one_row ON logminer.destination ((true));  -- exactly one row: the destination's identity and its miner

CREATE TABLE logminer.receipts (        -- the newest message acknowledged of each stream, written by every call of the stream
    database text PRIMARY KEY, seq bigint NOT NULL, message_id text NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE logminer.heartbeats (      -- the newest heartbeat of each stream
    database text PRIMARY KEY, message_id text NOT NULL, destination text NOT NULL, payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE logminer.streams (         -- the newest change of each stream (database#incarnation), as its row has it
    stream text PRIMARY KEY, database text NOT NULL, seq bigint NOT NULL, message_id text NOT NULL, position bytea NOT NULL, headers jsonb,
    payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX streams_database_seq ON logminer.streams (database, seq);
```

- **`events`** holds the changes, rows of historical loads and their markers, one row per message, in the order of `seq` per key.
- **`destination`** has one row, made once by the first sink that starts: the destination's identity, in every receipt, and `owner`, the miner it
  belongs to ([one miner per schema](#one-miner-per-schema)). A schema that is dropped and created again is another destination, and the miner
  records a gap for every database (nothing that was published before is there).
- **`receipts`** has the newest acknowledged message of each stream, written in the same transaction as its rows by every call of the stream, also
  one whose messages were all stored before (`stored_at`: when a call last wrote it). It is the destination's memory of what it acknowledged, which
  a consumer's retention never touches ([losses](#when-postgres-goes-back)). Do not change it.
- **`heartbeats`**: a heartbeat says that a stream is alive and carries no data. It is upserted here, the newest per stream, and never stored in
  `events` or counted as a message of its stream.
- **`streams`** has the newest change of each stream (a database's incarnation, `events.stream`), with its payload, written in the same transaction
  as its row; only a higher position replaces it (a change sent again after a consumer deleted its row is stored again, and leaves it). The miner compares it with SQL Server at every start (a server put back to an earlier state, [design.md](design.md#backups-and-restores-veeam-and-others)),
  and goes back to it when the destination went back further than the safe position (below). A consumer's retention never touches it. Do not change it.

Tables made by somebody else (`ManageSchema` = `false`, or a script) are used as they are, if they have what the sink relies on, which it checks
at the start and refuses with what is missing: the columns above with these types, permanent tables (not `UNLOGGED`: Postgres empties one in a
crash, after it acknowledged its rows), a unique index on `events (message_id)` alone, on `receipts (database)`, on `heartbeats (database)` and on
`streams (stream)`, and an identity on `events.seq` that counts up by a positive step with a cache of 1 (with a cache, sessions hand out numbers out
of order). The sink inserts the destination's row when it is missing. With `ManageSchema` = `true` it looks first and creates only what is missing
(waiting at most 10 s for a lock): on a schema that has its five tables a start runs no DDL at all, so it takes no lock (it does not wait behind a
consumer's open transaction on `events`) and needs no right to create. A destination made before `streams` existed gets it, and nothing else, at the
next start with `ManageSchema` = `true` (*tested*: `A_destination_made_before_streams_gets_it_at_the_next_start`); with `false` the start is refused
until somebody creates it. Until a stream has stored a change since, the miner cannot compare it, and says so (`NOT COMPARED`).

**Rights.** On tables that are there, with either setting of `ManageSchema`: `USAGE` on the schema, `SELECT, INSERT` on `events` and `destination`,
`SELECT, INSERT, UPDATE` on `receipts`, `heartbeats` and `streams`, and `SELECT` on the identity's sequence (`events_seq_seq`). To let the sink
create what is missing: `CREATE` on the database when the schema is missing, `CREATE` on the schema when tables are missing (the role then owns what
it creates). *Tested* with roles that have exactly these rights (`A_role_with_the_documented_rights_works`: tables there, with and without
`ManageSchema`; a schema there whose tables the role creates).

## Guarantees

### Order

A call of the miner holds the messages of one database (the key) in commit order. The sink inserts them in one statement, in the call's order,
and Postgres numbers the rows as it inserts them; every call checks that the numbers it got ascend in its order (from what the insert returns) and
fails otherwise. The miner sends a key's next call only after the previous one was acknowledged, so a key's rows are numbered and committed in
its order. Calls of different streams run in parallel on pooled connections (`MaxConnections`, default 16).

**The calls of one stream run one at a time.** A stream's receipt is the newest `seq` acknowledged of it, and stands for every row of the stream
below it only if the stream's rows commit in the order of their numbers. Two calls of one stream with different keys (the sink contract allows them
at once; the miner sends one call per database at a time anyway) would not: one could take higher numbers and commit while the other, with lower
ones, had not, and a restore (or a standby's state) of that moment would lose the lower ones with the receipt not behind. So the sink starts a
transaction of a stream only after the previous one's `COMMIT` returned (*tested*: `Calls_of_one_stream_commit_in_the_order_of_their_numbers`,
which without it saw the second call commit first and a restore to that moment pass the audit).

**`seq` across keys is not commit order.** A row gets its number at the insert and becomes visible at the commit. While the transaction of one
database is committing, another database's transaction can take a higher number and commit first: a reader then sees the higher number before the
lower one (*measured*: `Seq_order_is_not_commit_order_across_keys_and_the_acknowledgement_follows_the_commit`). A reader with one cursor over all
keys (`WHERE seq > <the last seq read>`) passes over that row for good. Within a key it cannot happen.

### De-duplication

`INSERT ... ON CONFLICT (message_id) DO NOTHING`: a message the miner sends again (after a restart, or a failure that rewound a database) is not
stored again, however long after, while its row is in the table. A row a consumer has deleted is stored again when its message comes again; it
comes behind newer rows, and a consumer passes over it by its position as [nats.md](nats.md#writing-a-consumer) says. A message the insert did not
store is looked up in the same transaction, after the insert: it was there before, or a trigger or a rule on `events` kept it out, and then the
call faults and nothing of it is stored (*tested*: `A_message_the_insert_did_not_store_is_not_acknowledged`). Rows of a historical load have
an id of their own for every reading of a chunk (nats.md), so a chunk read again is stored again; they are upserts.

### Durability

The acknowledgement completes when `COMMIT` has returned. A call that fails in any way (the connection is lost, a statement fails, a `COMMIT` whose
outcome is unknown) faults, and nothing of it is visible unless it was committed whole; the miner sends it again, in order, and what was stored
already is not stored twice. A `COMMIT` that is on disk while Postgres waits for a synchronous standby, and whose session ends meanwhile, is such a
call: it faults although its rows are there, and sent again it stores nothing twice (*tested*).

**`COMMIT` is never cancelled, and has no timeout.** Npgsql's command timeout, and a disposal, would send Postgres a cancel, and Postgres ends a
cancelled wait for a synchronous standby by committing without the standby, with a warning (*the transaction has already committed locally, but
might not have been replicated*). So every statement of a call but `COMMIT` has the command timeout (`Command Timeout=0`, no limit, is refused),
and `COMMIT` waits as long as Postgres does: with a synchronous standby that does not answer, the call waits, unacknowledged, and SQL Server keeps
its log (*tested*: `A_commit_waiting_for_a_synchronous_standby_is_not_acknowledged_by_the_command_timeout`,
`A_disposal_does_not_acknowledge_a_commit_that_waits_for_the_standby`). A `COMMIT` that comes back with a warning (a cancel somebody else sent,
`pg_cancel_backend`) is not acknowledged: the call faults (*tested*: `A_commit_whose_wait_for_the_standby_was_cancelled_is_not_acknowledged`). A
`statement_timeout` of the role does not end the wait: Postgres turns it off before it commits (*measured*, with a control that the timeout cancels
a statement of the same sessions: `A_statement_timeout_does_not_end_the_wait_for_the_standby`). A network that goes away while `COMMIT` waits is noticed by TCP keepalive,
which the sink turns on unless the connection string sets it (`Tcp Keepalive Time=30`, `Tcp Keepalive Interval=10`: about two minutes; not tested).

**Every transaction writes.** Postgres waits for a synchronous standby only at the commit of a transaction that wrote (*measured* on Postgres 17.12:
a transaction that only took a transaction id, only read, or whose insert met only conflicts, committed at once while the standby was away; one
that updated a row to the same values waited). Every call writes the receipts of the streams it has data of, also when they do not move, and a call
of heartbeats writes them: so a call made only of messages stored before (sent again after its first attempt faulted, its commit on the primary
only) waits for the standby behind that commit, and is acknowledged once the standby has it (*tested*:
`Messages_sent_again_are_not_acknowledged_until_a_synchronous_standby_has_their_commit`). A message must therefore name its stream (`Database`):
one without is refused, as a heartbeat without one always was.

**What the receipts, the audit and `Present` vouch for.** They are read on the server the sink is connected to, the primary (with several hosts it
connects to the primary: `Target Session Attributes=read-write`, unless the connection string says otherwise): that it holds what was acknowledged.
With a synchronous standby, every commit the sink acknowledged was also confirmed by the standby, at the level `synchronous_commit` asks for (with
`on`, flushed to its disk), for the two reasons above, once Postgres has taken the standby up (next paragraph). The primary may hold more than the
standby (the commit of a call that faulted because its wait was cancelled), and the audit does not see that difference; the log is released only
behind acknowledged positions, which the standby has.
With an asynchronous standby nothing waits for it: a failover loses what it had not received, and the receipts show it afterwards
([next section](#when-postgres-goes-back)).

**The moment after the standby is named.** A `COMMIT` does not read `synchronous_standby_names`: it reads a flag that Postgres's checkpointer sets
once it has read the configuration again, after the postmaster has (PostgreSQL 17, `syncrep.c`). So when the setting goes from empty to a name, the
commits of that moment do not wait, although `pg_reload_conf()` has returned, a new session already shows the name and `pg_stat_replication` shows
the standby as `sync`, and the sink acknowledges them as any `COMMIT` that returned without a warning (*measured* on Postgres 17.12, the lab's:
under CPU load, 21 of 800 commits sent right after `pg_reload_conf()` did not wait, and 1 of 600 sent once a new session showed the name, where the
checkpointer took it up 58 ms after the reload; without load, 2 of 1,350 and 0 of 1,000; with the checkpointer stopped, every one; while a
`CHECKPOINT` ran, every one until it ended, after 0.2 to 1.2 s, *tested*:
`Until_Postgres_takes_up_a_standby_named_a_moment_ago_a_commit_does_not_wait_for_it`). What was acknowledged in that moment is on the standby only
if it streamed there, as with an asynchronous standby, and a failover that lost it is noticed through the receipts
([next section](#when-postgres-goes-back)). From one standby's name to another's there is no such moment: the flag stays set (*measured*: with the
checkpointer stopped across the switch, a commit waited for the new standby while it was paused, and it let one go once it ran again).

With `synchronous_commit = off`, Postgres acknowledges a commit before it is on disk and loses the last of them in a crash; with `fsync = off`, a
crash can lose anything. Either makes an acknowledgement a promise Postgres may forget, so the sink refuses it, at the start and in every
transaction (the setting can be a role's or a database's default, and is the session's): `LogMiner__Sink__Postgres__AllowUndurableCommits=true`
accepts it. An `UNLOGGED` table (made by somebody else, or `ALTER TABLE ... SET UNLOGGED` later) is the same: Postgres empties it in a crash while
the logged receipts stay, and the loss would look like a consumer's delete; it is refused at the start and in every call, unless
`AllowUndurableCommits` (*tested*: `An_unlogged_table_is_refused`). A refusal at the start ends the run with that message, and the service tries
again (1 s, doubling to 30 s), as it does when Postgres is not there; it is not exit code 2, because the settings are checked before the start
without touching the destination (a standby checks them too). What a crash took with `synchronous_commit = off` is noticed through the receipts like
any other loss (next section), and republished when it is within `ReleaseIntervalMs`; that was not measured.

### When Postgres goes back

A Postgres restored from an older backup, or a standby promoted without the newest commits (asynchronous replication), no longer has rows it had
acknowledged, and the miner may already have let SQL Server truncate the log behind them. The sink notices it through `receipts`: they are committed
with the rows, so they go back with them, while a consumer's deletes only touch `events`.

- **Every call** checks, before it commits, that the receipts of its streams (also of streams it has heartbeats of only: a position may move behind
  a heartbeat) are not behind what this sink knew was acknowledged, and that every number it got is above the highest one acknowledged before.
  **The audit** that the miner asks before it releases log checks the same for the databases it is about to release (a quiet stream, with nothing to
  release, is checked by its next call or at the next start). When the destination went
  back, the sink fails for good (the service starts the run again), stores nothing more, and nothing is released: newer rows would otherwise come
  before the repetition of the lost ones. The audit takes what it expects before it reads the receipts, so a call that commits meanwhile is never
  taken for a destination that went back (*tested*: `An_audit_beside_calls_of_its_streams_never_takes_them_for_a_go_back`: 26,928 and 25,110
  audits beside 4,067 and 3,092 calls in two runs); an audit whose connection broke (a pooled connection the server or the network closed while it was idle) asks again on a new one
  before it reports that Postgres cannot be asked (*tested*: `An_audit_on_a_connection_closed_while_idle_asks_again`).
- **A call sent again while an earlier attempt's `COMMIT` still runs** (it waits for a standby, or a slow disk) waits in its insert for that commit,
  and reads the receipts after it: what it acknowledges is the destination's newest receipt, never the one from before, so a later go-back behind
  that commit is noticed (*tested*: `Messages_sent_again_behind_a_commit_still_running_get_the_receipt_after_it`).
- **At every start** the miner shows the sink the receipts it saved with its positions: one whose stream the destination has behind it is `Lost`, and
  that database goes back to its safe position, whose log SQL Server still has, and publishes again by itself (further back when the destination lost
  more: below); another destination is a recorded gap.
  A receipt of another sink (the miner published to NATS and was switched to Postgres, its positions kept) is another destination too: what was
  acknowledged is not here (*tested* at the sink: `A_receipt_of_another_sink_is_another_destination`).
- **The identity is no witness.** After a crash Postgres sets an identity to the value it logged ahead: *measured* on Postgres 17.12 (`docker kill`),
  the next value was 39 with 8 the last committed (a clean restart: exact). A restore from a physical backup and a promoted standby carry the same.
  A restore within that margin would hand out numbers beyond everything acknowledged, so the numbers alone cannot tell; the receipts can.
- **An identity behind what is stored or acknowledged** (reset by hand, `TRUNCATE ... RESTART IDENTITY`, or rows restored without their receipts)
  is refused: a running sink fails at its next call, and a new one does not start while the identity is behind and says how to move it past them
  (`SELECT setval(pg_get_serial_sequence('logminer.events', 'seq'), <the highest>)`), once nothing is lost. Newer rows never get numbers below older
  ones; rows deleted by hand are deleted, as a consumer's are. An identity moved forward (`ALTER TABLE ... ALTER COLUMN seq RESTART WITH n`, whose
  next value is `n`) is not refused (*tested*: `An_identity_moved_forward_is_not_refused`).
- **A backup older than the safe position.** A receipt says that the destination went back, not how far. How far says the newest change the
  destination still holds of the stream (`NewestChangesAsync`: its row in `streams`, which went back with the rows): when it is older than the safe
  position, the miner goes back to that change's transaction, read again from its beginning, as neither acknowledged nor held (its tail may be what was
  lost), and requests again the loads that ended after it. What SQL Server has released and truncated since is a recorded gap (`Unknown`, with a load).
  (Before, it went back to the safe position only: the rows between were neither published again nor recorded as a gap, *measured*.) The position
  written back keeps that row's receipt, so a second restore, from an older backup still, before anything new was acknowledged is noticed, too. A
  consumer that deleted the rows takes nothing from it (before `streams`, the newest change was read from the rows: after such deletes the miner
  could not tell, and went back to the safe position only; found by a review). Of a stream that only rows of loads were stored of it cannot tell: the
  miner goes back to the safe position and records a gap. A standby's loss is its replication lag: keep `ReleaseIntervalMs` well above it.
- What a consumer deleted (any rows, also the newest of a stream, also all of them, `TRUNCATE`) is not a loss: the receipts are not behind, and the
  receipt's state is `Unknown`.

### One miner per schema

Receipts and heartbeats go by the name of a stream (the database), and two miners of two SQL Server instances may both have a database of that name:
one miner's newer receipt would hide that the destination went back for the other's. So a schema belongs to one miner: the destination's row
records its `owner`, the miner's `LogMiner__ServerName` (or `LogMiner__Sink__Postgres__Owner`, for another source), when the first sink makes it,
and a sink of another miner is refused at the start, with the name of the miner the schema belongs to. The pods of one miner share its name and its
schema. Give each miner a schema of its own (`LogMiner__Sink__Postgres__Schema`) (*tested*: `Two_miners_cannot_share_a_schema`).

### Heartbeats

A heartbeat is acknowledged like a message of its key and upserted in `heartbeats` (several of one stream in a call: the last). It is never a
row of `events`, never a receipt, and never what the audit looks for.

## Values and names

The payload is the JSON envelope as encoded, kept as `bytea` byte for byte. An `nvarchar` that holds half a surrogate pair comes as a `\ud83d` escape
(nats.md, "Values"). Postgres's `jsonb` refuses it, and its `json` takes it but fails to read it (`->`, `->>` and a cast to `jsonb` say *Unicode low
surrogate must follow a high surrogate*): *measured* on Postgres 17.12 (`A_lone_surrogate_is_kept_exactly_in_the_payload`). Read the payload with
`convert_from(payload, 'UTF8')::jsonb` where you know it has no such value, or parse it in the consumer.

`database`, `stream`, `key`, `destination`, `content_type` and `headers` are text, which holds neither a NUL nor half of a surrogate pair: such a
character becomes U+FFFD there (the payload keeps it). A message id that holds one is refused, because changed it could take another message's place
in the de-duplication; the miner's ids are ASCII.

## Consuming

Use the same rules as for the NATS stream ([nats.md](nats.md#writing-a-consumer)): per database incarnation keep a position, the last
`(commit_lsn, seq)` applied, store it with what you applied (and the recipe's state of the transaction it is in), and pass over what is at or
below it. What differs is how to read the rows:

- **Per key, a cursor per key.** With the default `PartitionKey` the key is the database:

  ```sql
  SELECT seq, payload FROM logminer.events
  WHERE hashtextextended(key, 0) = hashtextextended($1, 0) AND key = $1 AND seq > $2 ORDER BY seq LIMIT 1000;   -- $1: the key, $2: its last seq read
  ```

  (`events_key_seq` serves it. It holds a hash of the key, because a btree entry holds at most 2,704 bytes and a row's key (`PartitionKey`
  `RowKey`) can be longer: *tested* with a key of 5,121 bytes, `A_row_key_as_long_as_SQL_Server_allows_is_stored_and_read_by_its_key`.) Keys whose
  rows you have not seen yet: `SELECT DISTINCT key FROM logminer.events`, or the `receipts` table.
- **Or the table as the queue.** One worker for all keys (or one per key, with `WHERE key = $1`) reads what is there in `seq` order, applies it, and
  deletes it in the transaction that stores its positions; what commits later is still there at the next round:

  ```sql
  DELETE FROM logminer.events WHERE seq IN (SELECT seq FROM logminer.events ORDER BY seq LIMIT 1000) RETURNING seq, payload;   -- unordered: sort by seq
  ```

- **Not one cursor over all keys** (`WHERE seq > $last`): it passes over a row that becomes visible after a higher one ([order](#order)).
- `headers` has `lm-db`, `lm-table`, `lm-op` and, for changes, `lm-commit-lsn`, as the NATS headers do, so a consumer can route without parsing the
  payload: `WHERE headers->>'lm-table' = 'dbo.orders'`.

## Retention

The consumer's: the sink never deletes. Delete the rows you processed (in batches; autovacuum takes the space back), as the queue above does, or by
`seq` once every consumer is past it. Deleting rows never makes the miner think that Postgres lost them. `events` cannot be partitioned to drop old
partitions: Postgres requires a unique index of a partitioned table to contain its partition key, and the de-duplication needs one on `message_id`
alone, so the sink refuses such a table at the start.

## What was tested, and what was not

- *Tested* against Postgres 17.12 (`PostgresSinkTests`, `PostgresServiceTests`; `LOGMINER_PG_CS`, `LOGMINER_PG_RESTART`): order per key with calls
  of 16 keys in parallel; a call larger than one statement (12,000 rows, and 75 MiB of payload); each message once, also after sessions are killed at
  random moments (a property); a call killed in the middle of its insert
  and at its `COMMIT` leaves nothing and is acknowledged only after its commit; Postgres restarted under the sink and under the service; durable
  commits refused and allowed, also when a role's default changes; a `COMMIT` whose outcome is unknown (a synchronous standby that never answers,
  and the session killed; the call is sent once a probe's commit was seen waiting for that standby: sent right after `pg_reload_conf()`, its
  `COMMIT` now and then came before Postgres took the setting up, did not wait, and the test failed); the receipts: consumers' deletes,
  `TRUNCATE`, a schema created again, an older
  backup put back (with the identity as it was and 30 ahead), a stream whose first messages a restore took, another message under a receipt's number,
  an identity reset by hand; heartbeats; the lone surrogate; tables it cannot rely on, a partitioned `events` table among them; settings that cannot
  work stop the service with exit code 2; with
  the real engine, an older backup put back while the miner runs is noticed, nothing is released, and the next run publishes it again
  (`What_an_older_backup_lost_is_published_again`), also one older than the safe position (two tests), and the service does it by itself; the newest
  change of each stream (past rows of loads and heartbeats; none of a database it holds nothing of; cannot tell when a consumer deleted the rows).; a destination made before `streams` gets it at the next start, and nothing else of it
  changes (written with the merge of the reconciliation into the reviewed sink).
- *Tested* (`PostgresSinkCustodyTests`; a real standby with `LOGMINER_PG_STANDBY_CS`, `_NAME`, `_STOP` and `_START`): a synchronous standby that
  never answers (a name no standby has; each test goes on only once a probe's commit waits for it, and the real standby's test sets it before the
  standby's own name): a `COMMIT` is not acknowledged by the command timeout, by a disposal, or when its wait is cancelled, a
  `statement_timeout` does not end its wait, and messages sent again wait for it; in the moment after that name is set, while a `CHECKPOINT`
  keeps the checkpointer from taking it up, a call is acknowledged although no standby confirmed it; a real streaming standby (Postgres 17.12, stopped and started again): what was acknowledged is on it, and with
  both hosts named, the standby first, the sink writes to and audits the primary; a call sent again behind a `COMMIT` still running gets the receipt
  after it; the audit beside calls of its streams, and on connections the server closed while idle; two keys of one stream; two miners in one
  schema; a receipt of the NATS sink; a message a trigger kept out; a message without a stream; `UNLOGGED` tables at the start and under a running
  sink; an identity moved forward; a start beside a consumer's open transaction; roles with exactly the rights listed above; a row key of 5,121
  bytes. Each of these failed before its fix (*run* against the code before it), except a role with those rights and `ManageSchema` = `false`,
  which worked already, and the `statement_timeout` and the moment after the name is set, which are measurements.
- *Measured*: the identity after a crash (above); which transactions wait for a synchronous standby (above); after a restart of Postgres with eight
  idle pooled connections, one call failed, also when the sink does not clear the pool (Npgsql drops those connections itself; the sink clears it
  all the same, for connections a network loses without a word, which was not tested).
- *Mutation-tested*: 12 planted bugs, 10 caught (planted again after the review's fixes rewrote the call and its `COMMIT`: the same 10 caught, the
  same two survive): acknowledging before the commit, acknowledging a failed `COMMIT`, an audit, a call or a
  verification that ignores the receipts, durability checked at the start only, no de-duplication, no identity floor, heartbeats stored as data, the
  destination's row not checked. The two that survive: no check that the identity follows the call's order (Postgres numbered every row in order in
  every test: the check guards that it goes on doing so) and the pool not cleared (above). The fixes of a review, each old behaviour put back on its
  own: 21 planted bugs, 21 caught: a `COMMIT` cancelled by the command timeout or a disposal, a warning at `COMMIT` ignored, a call of messages
  stored before that writes nothing, the receipt read before the inserts, the owner not checked, the audit reading what it expects after the
  receipts, the audit not asking again, no turns per stream, another sink's receipt `Unknown`, `UNLOGGED` tables at the start and in a call, Npgsql's
  `SslMode` for a whole connection string, DDL at every start, the identity's start taken for its next value, the index on the key itself, no
  `Target Session Attributes`, `Command Timeout=0` accepted, no TCP keepalive, a message the insert did not store taken for a duplicate, a message
  without a stream, the owner not taken from `LogMiner:ServerName`.
- *Not tested*: `fsync = off` (the same check as `synchronous_commit`, but it needs the server's setting changed); TLS (`SslMode`, certificates); a
  physical restore or a promoted standby (a restore is played by putting back a copy of the tables, with the identity as a crash leaves it; the real
  standby was stopped and started, and what was acknowledged was found on it, but no failover was run); TCP keepalive on a network that loses packets
  (in the lab a relay answers for the server); the engine with `PartitionKey` `Table` or `RowKey` (the sink was tested with two keys of one stream,
  and with a long row key); the spool in front of the sink; another destination through the engine (its recorded gap; the sink's answer was
  tested); payloads near `MaxPayloadBytes` (25 MiB were); the container image; throughput with 1,200 databases, and the time the receipts' write and
  the lookup of messages stored before add to a call (the lookup is a second statement, only in a call that holds such messages).
