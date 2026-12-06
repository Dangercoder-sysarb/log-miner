# A whole-VM restore: the database goes back in time without a RESTORE

What happens to a captured database when its server comes back from older disks (a whole-VM restore, Instant Recovery, a snapshot of the disks),
and is written to again? Nothing in SQL Server restores anything, so nothing in it changes but the contents: 2022 CU28 on Linux, a container
(`lmlab`) whose data lives in its own writable layer, 2026-12-06.

Steps (`docker` is in WSL; T-SQL with sqlcmd):

1. `41-whole-vm-restore.sql`, part 1: database `lm_vm_probe` (FULL, TDE, CDC on `dbo.t`, jobs dropped), five single-row inserts (phase 0).
2. `docker stop -t 30 lmlab; docker commit lmlab lmlab-probe:t0; docker start lmlab` - the snapshot (T0). The stop took 28 s (its exit code was not
   looked at; later stops with `-t 60` ended in a kill, exit code 137, so `WholeServerRestoreTests` shuts SQL Server down with `SHUTDOWN` instead).
3. Part 2: five more single-row inserts, other rows and values (phase 1).
4. `docker stop -t 60 lmlab; docker rename lmlab lmlab-probe-t1; docker run -d --name lmlab --hostname lmlab -p 127.0.0.1:14333:1433 --memory 6442450944
   --memory-swap 12884901888 --cpus 8 lmlab-probe:t0` - the restore: the same server from the T0 disks (the image keeps the container's environment).
5. Part 3: the table, then five more single-row inserts, other rows and values again (phase 2).

Replicated commits as `fn_dblog` shows them (`[Current LSN]`, `[Transaction ID]`, `[Transaction Begin]`):

| | phase 0 (before T0) | phase 1 (after T0) | phase 2 (after the restore to T0) |
|---|---|---|---|
| recovery fork, `create_date` | E6104AA6ED4AD24FB19A9563B75203B2, 2026-12-06 08:28:13.060 | the same | **the same** |
| rows in `dbo.t` afterwards | 1-5 | 1-10 | **1-5, 11-15** (6-10 are gone) |
| commits | 2C:A8:3 ... 2C:C0:3 (xid 438-43b) | 2C:D8:25, 2C:E0:3, 2C:E8:3, 2C:F0:3, 2C:F8:3 (xid 43c-440, begins 2C:D8:23, 2C:E0:1 ...) | **2C:D8:25, 2C:E0:3, 2C:E8:3, 2C:F0:3, 2C:F8:3 (xid 43c-440, the same begins)** |
| `log_end_lsn` afterwards | 2C:C8:1 | 2C:100:1 | 2C:100:1 |

Phase 2's transactions have exactly the positions, transaction ids and begin positions phase 1's had, with other rows in them. The incarnation
(recovery fork + creation time) does not change. A message id `server:db:incarnation:commit_lsn:seq` therefore names a phase-1 change and a phase-2
change alike: JetStream drops the second as a duplicate inside its window, and a consumer that keeps a high-water mark per incarnation passes over
every phase-2 change at or below the newest phase-1 position. Only the rows and the commit time (`[End Time]`) differ. A position, a transaction id
or a begin position cannot tell the two histories apart; the commit time and the contents can (the probe did not print `[End Time]`; the
messages `WholeServerRestoreTests` finds for one position show both: 10:34:03.480Z and 10:34:12.007Z), and only something that survived the restore
(the destination) still knows the first history.

With less regular work the positions after a restore do not coincide one for one, but they cover the same range: whatever is written after the
restore, up to the newest position published before it, is at or below positions that were published for other changes.

What the miner does about it (the destination's newest change compared with the log at its position, and a new identity for the stream):
[design.md](../docs/design.md#a-whole-server-restore-a-new-stream-for-every-database-that-went-back).
