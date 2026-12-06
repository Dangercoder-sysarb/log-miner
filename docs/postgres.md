# The Postgres sink: tables, guarantees, how to consume

`LogMiner:Sink:Type` = `postgres` stores every message as a row of a Postgres table instead of publishing it to NATS. The payload is the same JSON
envelope that [nats.md](nats.md) describes (fields, values, operations, historical loads); this page is about the tables, what the sink guarantees,
and how a consumer reads them. The settings are in [kubernetes.md](kubernetes.md#postgres). It is a sink of its own project
(`src/LogMiner.Postgres`), plugged in as [extending.md](extending.md) describes.

## In short

| | |
|---|---|
| **Order** | Per key (by default per database): the rows of a key have ascending `seq` in the order the database committed them. Across keys, `seq` order is *not* the order in which rows become visible: read per key, or delete what you processed ([consuming](#consuming)). |
| **De-duplication** | Exact while the row is in the table: `message_id` is unique, and a message sent again is not stored again. After a consumer deleted a row, a message sent again is stored again, behind newer rows. |
| **Durability** | A call is acknowledged when its `COMMIT` has returned. A Postgres with `synchronous_commit` or `fsync` off is refused, unless `AllowUndurableCommits`. |
| **Losses** | A Postgres restored from an older backup, or a standby that took over without the newest commits, is noticed through `receipts`: the miner stops releasing log and publishes again what SQL Server still has, from the newest change of the stream the destination still holds (kept in `streams`; from its safe position, `ReleaseIntervalMs` back, when that is newer); what SQL Server no longer has is a recorded gap. |
| **Retention** | The consumer's: delete the rows you processed. The sink never deletes. |
| **Payload** | `bytea`, byte for byte as encoded. Not `json` or `jsonb`: see [Values](#values-and-names). |

## Tables

The sink creates what is missing in its schema (`Schema`, default `logminer`; `ManageSchema`, default `true`) and never changes what exists:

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
CREATE INDEX events_key_seq ON logminer.events (key, seq);

CREATE TABLE logminer.destination (id uuid PRIMARY KEY, created timestamptz NOT NULL DEFAULT now());
CREATE UNIQUE INDEX destination_one_row ON logminer.destination ((true));  -- exactly one row: the destination's identity

CREATE TABLE logminer.receipts (        -- the newest message acknowledged of each stream
    database text PRIMARY KEY, seq bigint NOT NULL, message_id text NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE logminer.heartbeats (      -- the newest heartbeat of each stream
    database text PRIMARY KEY, message_id text NOT NULL, destination text NOT NULL, payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());

CREATE TABLE logminer.streams (         -- the newest change of each stream (database#incarnation), as its row has it
    stream text PRIMARY KEY, database text NOT NULL, seq bigint NOT NULL, message_id text NOT NULL, position bytea NOT NULL, headers jsonb,
    payload bytea NOT NULL, stored_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX streams_database_seq ON logminer.streams (database, seq);
```

- **`events`** holds the changes, rows of historical loads and their markers, one row per message, in the order of `seq` per key.
- **`destination`** has one row, made once by the first sink that starts: the destination's identity, in every receipt. A schema that is dropped
  and created again is another destination, and the miner records a gap for every database (nothing that was published before is there).
- **`receipts`** has the newest acknowledged message of each stream, written in the same transaction as its rows. It is the destination's memory of
  what it acknowledged, which a consumer's retention never touches ([losses](#when-postgres-goes-back)). Do not change it.
- **`heartbeats`**: a heartbeat says that a stream is alive and carries no data. It is upserted here, the newest per stream, and never stored in
  `events` or counted as a message of its stream.
- **`streams`** has the newest change of each stream (a database's incarnation, `events.stream`), with its payload, written in the same transaction
  as its row; only a higher position replaces it (a change sent again after a consumer deleted its row is stored again, and leaves it). The miner compares it with SQL Server at every start (a server put back to an earlier state, [design.md](design.md#backups-and-restores-veeam-and-others)),
  and goes back to it when the destination went back further than the safe position (below). A consumer's retention never touches it. Do not change it.

Tables made by somebody else (`ManageSchema` = `false`, or a script) are used as they are, if they have what the sink relies on, which it checks
at the start and refuses with what is missing: the columns above with these types, a unique index on `events (message_id)` alone, on
`receipts (database)`, on `heartbeats (database)` and on `streams (stream)`, and an identity on `events.seq` that counts up by a positive step with a
cache of 1 (with a cache, sessions hand out numbers out of order). The sink inserts the destination's row when it is missing. Its role needs `USAGE`
on the schema, `SELECT, INSERT` on `events` and `destination`, `SELECT, INSERT, UPDATE` on `receipts`, `heartbeats` and `streams`, and `USAGE, SELECT`
on the identity's sequence (and `CREATE` on the database or schema to create them). A destination made before `streams` existed gets it at the next
start (`ManageSchema`); until a stream has stored a change since, the miner cannot compare it, and says so (`NOT COMPARED`).

## Guarantees

### Order

A call of the miner holds the messages of one database (the key) in commit order. The sink inserts them in one statement, in the call's order,
and Postgres numbers the rows as it inserts them; every call checks that the numbers it got ascend in its order (from what the insert returns) and
fails otherwise. The miner sends a key's next call only after the previous one was acknowledged, so a key's rows are numbered and committed in
its order. Calls of different keys run in parallel on pooled connections (`MaxConnections`, default 16).

**`seq` across keys is not commit order.** A row gets its number at the insert and becomes visible at the commit. While the transaction of one
database is committing, another database's transaction can take a higher number and commit first: a reader then sees the higher number before the
lower one (*measured*: `Seq_order_is_not_commit_order_across_keys_and_the_acknowledgement_follows_the_commit`). A reader with one cursor over all
keys (`WHERE seq > <the last seq read>`) passes over that row for good. Within a key it cannot happen.

### De-duplication

`INSERT ... ON CONFLICT (message_id) DO NOTHING`: a message the miner sends again (after a restart, or a failure that rewound a database) is not
stored again, however long after, while its row is in the table. A row a consumer has deleted is stored again when its message comes again; it
comes behind newer rows, and a consumer passes over it by its position as [nats.md](nats.md#writing-a-consumer) says. Rows of a historical load have
an id of their own for every reading of a chunk (nats.md), so a chunk read again is stored again; they are upserts.

### Durability

The acknowledgement completes when `COMMIT` has returned. A call that fails in any way (the connection is lost, a statement fails, a `COMMIT` whose
outcome is unknown) faults, and nothing of it is visible unless it was committed whole; the miner sends it again, in order, and what was stored
already is not stored twice. A `COMMIT` that is on disk while Postgres waits for a synchronous standby, and whose session ends meanwhile, is such a
call: it faults although its rows are there, and sent again it stores nothing twice (*tested*).

With `synchronous_commit = off`, Postgres acknowledges a commit before it is on disk and loses the last of them in a crash; with `fsync = off`, a
crash can lose anything. Either makes an acknowledgement a promise Postgres may forget, so the sink refuses it, at the start and in every
transaction (the setting can be a role's or a database's default, and is the session's): `LogMiner__Sink__Postgres__AllowUndurableCommits=true`
accepts it. A refusal at the start ends the run with that message, and the service tries again (1 s, doubling to 30 s), as it does when Postgres is
not there; it is not exit code 2, because the settings are checked before the start without touching the destination (a standby checks them too).
What a crash took with `synchronous_commit = off` is noticed through the receipts like any other loss (next section), and republished when it is
within `ReleaseIntervalMs`; that was not measured.

### When Postgres goes back

A Postgres restored from an older backup, or a standby promoted without the newest commits (asynchronous replication), no longer has rows it had
acknowledged, and the miner may already have let SQL Server truncate the log behind them. The sink notices it through `receipts`: they are committed
with the rows, so they go back with them, while a consumer's deletes only touch `events`.

- **Every call** checks, before it commits, that the receipts of its streams (also of streams it has heartbeats of only: a position may move behind
  a heartbeat) are not behind what this sink knew was acknowledged, and that every number it got is above the highest one acknowledged before.
  **The audit** that the miner asks before it releases log checks the same for the databases it is about to release (a quiet stream, with nothing to
  release, is checked by its next call or at the next start). When the destination went
  back, the sink fails for good (the service starts the run again), stores nothing more, and nothing is released: newer rows would otherwise come
  before the repetition of the lost ones.
- **At every start** the miner shows the sink the receipts it saved with its positions: one whose stream the destination has behind it is `Lost`, and
  that database goes back to its safe position, whose log SQL Server still has, and publishes again by itself (further back when the destination lost
  more: below); another destination is a recorded gap.
- **The identity is no witness.** After a crash Postgres sets an identity to the value it logged ahead: *measured* on Postgres 17.12 (`docker kill`),
  the next value was 39 with 8 the last committed (a clean restart: exact). A restore from a physical backup and a promoted standby carry the same.
  A restore within that margin would hand out numbers beyond everything acknowledged, so the numbers alone cannot tell; the receipts can.
- **An identity behind what is stored or acknowledged** (reset by hand, `TRUNCATE ... RESTART IDENTITY`, or rows restored without their receipts)
  is refused: a running sink fails at its next call, and a new one does not start while the identity is behind and says how to move it past them
  (`SELECT setval(pg_get_serial_sequence('logminer.events', 'seq'), <the highest>)`), once nothing is lost. Newer rows never get numbers below older
  ones; rows deleted by hand are deleted, as a consumer's are.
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
`(commit_lsn, seq)` applied, store it with what you applied, and pass over what is at or below it. What differs is how to read the rows:

- **Per key, a cursor per key.** With the default `PartitionKey` the key is the database:

  ```sql
  SELECT seq, payload FROM logminer.events WHERE key = $1 AND seq > $2 ORDER BY seq LIMIT 1000;   -- $2: the last seq read of this key
  ```

  (`events_key_seq` serves it). Keys whose rows you have not seen yet: `SELECT DISTINCT key FROM logminer.events`, or the `receipts` table.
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
  and the session killed); the receipts: consumers' deletes, `TRUNCATE`, a schema created again, an older
  backup put back (with the identity as it was and 30 ahead), a stream whose first messages a restore took, another message under a receipt's number,
  an identity reset by hand; heartbeats; the lone surrogate; tables it cannot rely on, a partitioned `events` table among them; settings that cannot
  work stop the service with exit code 2; with
  the real engine, an older backup put back while the miner runs is noticed, nothing is released, and the next run publishes it again
  (`What_an_older_backup_lost_is_published_again`), also one older than the safe position (two tests), and the service does it by itself; the newest
  change of each stream (past rows of loads and heartbeats; none of a database it holds nothing of; cannot tell when a consumer deleted the rows).
- *Measured*: the identity after a crash (above); after a restart of Postgres with eight idle pooled connections, one call failed, also when the
  sink does not clear the pool (Npgsql drops those connections itself; the sink clears it all the same, for connections a network loses without a word,
  which was not tested).
- *Mutation-tested*: 12 planted bugs, 10 caught: acknowledging before the commit, acknowledging a failed `COMMIT`, an audit, a call or a
  verification that ignores the receipts, durability checked at the start only, no de-duplication, no identity floor, heartbeats stored as data, the
  destination's row not checked. The two that survive: no check that the identity follows the call's order (Postgres numbered every row in order in
  every test: the check guards that it goes on doing so) and the pool not cleared (above).
- *Not tested*: `fsync = off` (the same check as `synchronous_commit`, but it needs the server's setting changed); TLS (`SslMode`, certificates); a
  physical restore or a promoted standby (a restore is played by putting back a copy of the tables, with the identity as a crash leaves it);
  `PartitionKey` `Table` or `RowKey` (several keys of one stream at a time); a role with only the rights listed above (the tests' roles own their
  schema); the spool in front of the sink; another destination through the engine (its recorded gap); payloads near `MaxPayloadBytes` (25 MiB were);
  the container image; throughput with 1,200 databases.
