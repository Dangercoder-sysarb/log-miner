# Running logminer in Kubernetes

This is the path from a fork of this repository to logminer capturing a SQL Server instance from a Kubernetes cluster and publishing to NATS
JetStream. Everything a pod needs comes from environment variables: no file to edit inside the image, and no volume.

```
 SQL Server instance ──TCP+TLS──▶ logminer pod (active)  ──▶ NATS JetStream (stream LOGMINER, subjects cdc.<server>.<db>.<schema>.<table>)
 (1 database per tenant,          logminer pod (standby: waits for the lease, takes over in ~1 s)
  state database `logminer`)
```

One Deployment per SQL Server instance, in a namespace of its own, with two pods. One holds the lease (an application lock in the instance's state
database) and captures. The other waits and takes over when the first one goes away. Positions, gaps and requests for historical loads are kept
in SQL Server, so a pod can be replaced at any time and nothing is lost. What changes when logminer runs off the database host (latency, the
login's rights, failover times) is measured in [design.md](design.md#off-the-database-host-a-container-kubernetes). More replicas do not spread the
work: a database must have exactly one reader, and one pod reads 1,200 databases with a fraction of a core; why, and what splitting the databases
over several active pods would take: [design.md](design.md#one-active-pod-and-a-standby-or-several-active-ones).

| Step | Once per |
|---|---|
| [1. Fork and build the image](#1-fork-and-build-the-image) | fork |
| [2. Prepare SQL Server](#2-prepare-sql-server) | SQL Server instance |
| [3. Prepare NATS](#3-prepare-nats) | NATS account |
| [4. Configure](#4-configure) and [5. deploy](#5-deploy-and-check) | SQL Server instance |

[Settings](#settings) lists every setting. [When something is wrong](#when-something-is-wrong) covers the common failures.

## 1. Fork and build the image

1. Fork the repository on GitHub. **A fork of a public repository is public.** `.gitignore` keeps secrets out of git (`secret.env`, `*.creds`,
   `*.pem`, `*.key`, `*.cer`, ...); never force them in. If even your host names must not be public, don't fork: import the repository into a
   private one (GitHub: *New repository → Import*).
2. Enable GitHub Actions in your fork (the *Actions* tab). [.github/workflows/container.yml](../.github/workflows/container.yml) builds the image
   and publishes it to your fork's GitHub Container Registry:

   | Event | Image |
   |---|---|
   | push to `master` | `ghcr.io/<owner>/<repository>:master`, `:latest`, `:sha-<commit>` |
   | tag `v1.2.3` | `ghcr.io/<owner>/<repository>:1.2.3` |
   | pull request | built, not published |

   GitHub writes the image name in lower case (`ghcr.io/your-name/log-miner`). The image is for `linux/amd64` nodes.
3. If the package is private, either make it public (the package's *Package settings*) or give the pods a pull secret:

   ```bash
   kubectl -n logminer-sql01 create secret docker-registry ghcr --docker-server=ghcr.io --docker-username=<user> --docker-password=<token with read:packages>
   # then add to infra/k8s/base/deployment.yaml, under the pod's spec:   imagePullSecrets: [ { name: ghcr } ]
   ```

Without GitHub Actions, build and push it yourself (235 MB, about 70 MB compressed, not root, read-only root file system):

```bash
docker build -t registry.example.com/logminer:1.0 .
docker push registry.example.com/logminer:1.0
```

## 2. Prepare SQL Server

Once per instance, as a sysadmin. SQL Server 2022, on Windows or Linux, with TCP enabled and reachable from the pods. A single instance: availability
groups and failover cluster instances are not supported yet ([design.md](design.md#availability-groups-and-failover-cluster-instances)).

1. **Capture.** Enable CDC on the tables to capture, then drop the CDC jobs, because logminer reads the log itself. See
   [Prepare a SQL Server](../README.md#prepare-a-sql-server) in the README.
2. **State database.** Run [`infra/sqlserver/setup-logminer-db.sql`](../infra/sqlserver/setup-logminer-db.sql). It creates `logminer`; back it up
   with the instance.
3. **Login.** Run [`infra/sqlserver/create-login.sql`](../infra/sqlserver/create-login.sql):

   ```bash
   sqlcmd -S sql01 -E -C -i infra/sqlserver/create-login.sql -v Login=logminer Password="<strong password>" Databases="tenant_%" StateDatabase=logminer Sysadmin=0
   ```

   Choose one of two logins:
   - **`Sysadmin=1`**: the simplest. The service verifies every new SQL Server build in a scratch database before it captures (`SelfTest:
     Require`, the default). That needs `sysadmin`, because the self-test enables CDC there and `sp_cdc_enable_db` asks for it (measured:
     `dbcreator` is not enough).
   - **`Sysadmin=0`**: what capturing needs, without `sysadmin` (measured; the script's header has the details):
     - `db_owner` in `master`, in every captured database and in the state database
     - `VIEW SERVER STATE`
     - `ALTER ANY EVENT SESSION`, so SQL Server pushes log flushes; without it the miner polls: p99 ~100 ms instead of ~7 ms

     This login cannot run the self-test. Set `LogMiner__SelfTest=Off` in `logminer.env`, or the service stops with exit code 4
     (`Sysadmin privileges are required`). Then run the self-test yourself as a sysadmin after every SQL Server update and every new logminer
     version (see [5. Deploy and check](#5-deploy-and-check)). A database created later needs the user too: run the script again (it is
     idempotent).
4. **Encryption.** The rows of every captured table cross this connection. By default it is encrypted (`Encrypt=Mandatory`) and the server's
   certificate is checked against the CAs the image trusts (the Ubuntu CA bundle). If that check fails:
   - The certificate is issued to another name than `LogMiner__Sql__Host` (an address, an alias, a Kubernetes Service): set
     `LogMiner__Sql__HostNameInCertificate`.
   - Nobody the image trusts signed it (self-signed, or an internal CA): pin the server's certificate itself with
     `LogMiner__Sql__ServerCertificate=/etc/logminer/files/sql01.cer`. Export it from the server, then mount it as described in step 4 of
     [4. Configure](#4-configure). This is SqlClient's `Server Certificate` option; it has not been tested here.
   - `LogMiner__Sql__TrustServerCertificate=true` accepts any certificate. Then anybody in between can read the stream, so use it only on a
     network nobody else is on.
5. **Network.** The instance's TCP keep-alive (30 s by default) decides how fast a standby takes over when the active pod's node loses its network:
   41-43 s measured. Takeover after a pod is stopped or killed takes about 1 s.

## 3. Prepare NATS

- **JetStream** must be enabled on the servers.
- Set **`sync_interval: 1s`** in the server configuration, or use a stream with 3 replicas. A NATS server acknowledges what is in memory and writes it
  to disk later (every 2 minutes by default). If its host loses power, what was acknowledged since the last sync is gone. logminer notices and
  publishes it again from SQL Server's log, which keeps changes for `ReleaseIntervalMs` (10 s) after they were acknowledged. That only works if the
  sync interval is shorter than that.
- **The stream.** logminer creates it when it is missing: `LOGMINER`, subjects `cdc.>`, file storage, 7 days, `Replicas` from the settings. It never
  changes a stream that already exists. To manage the stream yourself, set `LogMiner__Sink__NatsJetStream__ManageStream=false`; it must capture the
  subjects of `Routing:DestinationTemplate` and keep messages by limits (retention `limits`, no limit per subject): one that removes messages by itself
  (what its consumers acknowledged, or the older messages of a subject) is not supported, and logminer says so in an error at every start and in every
  health line ([nats.md](nats.md#stream-and-subjects): what it cannot notice there).
- **Credentials.** Choose one way to log in, and put its secret in `secret.env`. A file (a credentials file or an NKey seed) is mounted as described
  in step 4 of [4. Configure](#4-configure).

  | Login | Settings |
  |---|---|
  | user and password | `User` (logminer.env), `Password` (secret.env) |
  | token | `Token` (secret.env) |
  | NKey | `NKeySeedFile` (mounted file) |
  | JWT (operator mode) | `CredentialsFile` (mounted `.creds` file; not tested here) |
  | client certificate | `TlsCertFile` and `TlsKeyFile` (mounted files), with `TlsCaFile` for a CA of your own |

- **Permissions**, if the account restricts them. This example has stream `LOGMINER`; the publish subject is the destination template's. Both
  lists are what the tests run with (nats-server 2.15), and each subject in them is needed:

  ```
  # logminer (the service)
  publish:   [ "cdc.>", "$JS.API.STREAM.INFO.LOGMINER", "$JS.API.STREAM.CREATE.LOGMINER", "$JS.API.STREAM.MSG.GET.LOGMINER",
               "$JS.API.CONSUMER.CREATE.LOGMINER.>", "$JS.API.CONSUMER.MSG.NEXT.LOGMINER.>", "$JS.API.CONSUMER.DELETE.LOGMINER.>" ]
  subscribe: [ "_INBOX.>" ]
  # logminer-verify (reads the stream through an ephemeral ordered consumer; publishes nothing to it)
  publish:   [ "$JS.API.STREAM.INFO.LOGMINER", "$JS.API.CONSUMER.CREATE.LOGMINER.>", "$JS.API.CONSUMER.DELETE.LOGMINER.>",
               "$JS.API.CONSUMER.MSG.NEXT.LOGMINER.>" ]
  subscribe: [ "_INBOX.>" ]
  ```

  Without `ManageStream`, `$JS.API.STREAM.CREATE.LOGMINER` is not needed. The service reads the stream at every start, to compare each database with
  what the stream holds of it (design.md, a whole-server restore): one request per database (`STREAM.MSG.GET`), and further back through a consumer
  of its own, deleted after it (`CONSUMER.*`), when the newest message of a database is a row of a load or of another identity of it, or a change
  stored after the receipt saved with the position (after a crash between an acknowledgement and the next save: a change sent again after the
  duplicate window may hide a newer one). Without those three such a database is not started, and the log says why (*tested*, nats-server 2.15.3:
  before, such a start did not return, and the server logged a permissions violation every 10 s). Heartbeats (off by default) go to `cdc.<server>.<db>._heartbeat`, which
  `cdc.>` covers; with another `Heartbeat__DestinationTemplate`, publishing to it must be permitted, too. A publish that is not permitted gets no
  answer, only an error of the connection (nats-server 2.15.3, measured with natscli). A change that is not answered in time gives up the connection
  with everything in it, for every database; a heartbeat that is not answered fails alone and the changes go on as before (*measured*, see
  [design.md](design.md#heartbeats)), but no heartbeat arrives then. **Nobody else should publish to the stream**, and nobody else **may** when it
  allows roll-ups (`AllowRollup`, off by default): then one message with `Nats-Rollup: all` purges all of it (measured on nats-server 2.15.3).
- **TLS.** With a `tls://` URL, `TlsMode=Require`, a CA or a client certificate, the connection is encrypted. The server's certificate is checked
  against `TlsCaFile` if you set it, otherwise against the image's CAs.

## 4. Configure

The overlay [`infra/k8s/example`](../infra/k8s/example) holds the settings of one SQL Server instance. It uses
[kustomize](https://kubectl.docs.kubernetes.io/references/kustomize/), which is built into `kubectl`. Copy it once per instance:

```bash
cp -r infra/k8s/example infra/k8s/sql01
cd infra/k8s/sql01
cp secret.env.example secret.env        # git-ignored
```

1. **`kustomization.yaml` and `namespace.yaml`**: set the namespace (one per instance, e.g. `logminer-sql01`) and `images:`, your image and tag. Pin
   a tag such as `sha-1a2b3c4` or `1.2.3` in production, not `master`.
2. **`logminer.env`** holds the settings, a ConfigMap. It needs at least these:

   ```
   LogMiner__ServerName=sql01
   LogMiner__Sql__Host=sql01.example.internal
   LogMiner__Sql__User=logminer
   LogMiner__Databases__0=tenant_*
   LogMiner__Sink__NatsJetStream__Url=nats://nats.nats.svc.cluster.local:4222
   ```

   `ServerName` names the instance in the subjects, the lease and the positions. Both pods must have the same one, and it must never change. Write
   one `KEY=VALUE` per line, without quotes, with comments only on lines of their own.
3. **`secret.env`** holds the passwords, a Secret: `LogMiner__Sql__Password=...` and, for NATS, `LogMiner__Sink__NatsJetStream__Password=...` or
   `...__Token=...`. An empty value counts as not set.
4. **Files** (optional): a NATS `.creds` file, a NATS CA, or the SQL Server's certificate. Copy them into the overlay's directory (they are
   git-ignored), list them under the `logminer-files` generator in `kustomization.yaml`, and uncomment it and `patches`. They appear in the pods
   under `/etc/logminer/files/`, so point the settings there (`LogMiner__Sink__NatsJetStream__TlsCaFile=/etc/logminer/files/nats-ca.pem`).

If you'd rather make the Secret another way (sealed-secrets, External Secrets, Vault), remove `secretGenerator` and create a Secret named
`logminer-secret` in the namespace, with the same keys.

The settings can also be checked in a terminal before anything is deployed. The same environment variables work for `dotnet run --project
src/LogMiner.Service`, and the service exits with code 2 and names the setting if one is wrong.

## 5. Deploy and check

```bash
kubectl apply -k infra/k8s/sql01
kubectl -n logminer-sql01 get pods                      # two pods, both Ready (the standby is ready, too)
kubectl -n logminer-sql01 logs deploy/logminer
```

The active pod says where it connects (without passwords), that it holds the lease, and how many databases it captures:

```
SQL Server: tcp:sql01.example.internal,1433 as login 'logminer', encrypted (Mandatory), server certificate checked
sink nats-jetstream: stream LOGMINER on nats://nats.nats.svc.cluster.local:4222 as user 'logminer', TLS Auto
lease acquired: this instance is active
capturing 1200 databases
```

The other pod says `waiting for the lease logminer:sql01 (another instance may be active)`.

- **Probes and metrics** are served on port 8080: `/livez`, `/readyz` and `/metrics` (Prometheus; the pods carry `prometheus.io/*` annotations). With
  the Prometheus Operator, the overlay can add the alert rules as a `PrometheusRule` and a `PodMonitor` (`components:` in `kustomization.yaml`); OTLP
  is configured with the variables below. Every metric, the alerts and their runbook: [monitoring.md](monitoring.md).
- **A changed setting**: edit `logminer.env` or `secret.env`, then `kubectl apply -k` again. The ConfigMap's and Secret's names change with their
  content, so the Deployment rolls.
- **A new version**: set `newTag` in `kustomization.yaml` and apply. The standby takes over while the other pod is replaced.
- **Self-test** of the SQL Server build (exit code 0: verified, 4: not). With a `sysadmin` login the service runs it by itself before it
  captures, once per SQL Server build and logminer version. By hand in the pod (as the pod's login, so only if that is `sysadmin`):
  `kubectl -n logminer-sql01 exec deploy/logminer -- dotnet /app/logminer/logminer.dll --self-test`. With `SelfTest=Off`, run it as a sysadmin
  from anywhere that reaches the instance, with the password in your shell's environment:
  `docker run --rm -e LogMiner__Sql__Host=sql01.example.internal -e LogMiner__Sql__User=<sysadmin> -e LogMiner__Sql__Password <image> --self-test`,
  or `dotnet run --project src/LogMiner.Service -c Release -- --self-test` with the same variables.
- **Does the stream match the tables?** Run `logminer-verify`. It reads the same NATS variables as the service, and it needs the read
  permissions in [3. Prepare NATS](#3-prepare-nats), which the service's list does not have:
  - If the service's NATS user may also read: `kubectl -n logminer-sql01 exec deploy/logminer -- dotnet /app/verify/logminer-verify.dll`. It
    runs inside the pod's memory limit.
  - With a reader of its own, run it where you have that user's credentials:
    `docker run --rm -e LogMiner__Sink__NatsJetStream__Url=... -e LogMiner__Sink__NatsJetStream__Stream=LOGMINER -e LogMiner__Sink__NatsJetStream__User=logminer-verify -e LogMiner__Sink__NatsJetStream__Password --entrypoint dotnet <image> /app/verify/logminer-verify.dll`
    (or `dotnet run --project src/LogMiner.Verify -c Release` with the same variables).

  It must end with `RESULT: no difference` or `RESULT: verified`. See [the README](../README.md#does-the-stream-match-the-tables).

## Settings

Every setting is an environment variable. `__` separates levels, and lists are numbered (`__0`, `__1`, ...). The names follow the configuration
section `LogMiner` of [appsettings.json](../src/LogMiner.Service/appsettings.json), so `LogMiner:Sql:Host` is `LogMiner__Sql__Host`. An empty value
of a connection setting (`LogMiner__Sql__*`, `LogMiner__ConnectionString`, the NATS connection and login) counts as not set. Any other empty
value (`LogMiner__Workers=`) stops the service, so leave such a line out instead. A setting that cannot work stops the service at start with
exit code 2, and the log names the setting.

### Source and sink

| Variable | Default | |
|---|---|---|
| `LogMiner__Source__Type` | `sqlserver` | where changes are read from: SQL Server (the settings below), or a source added to the service ([extending.md](extending.md)), whose settings are `LogMiner__Source__<Type>__*` |
| `LogMiner__Sink__Type` | `nats-jetstream` | where they are published: `nats-jetstream`, `postgres` (rows of a table, [postgres.md](postgres.md)), `file`, `null` (discards everything, for measuring), or a sink added to the service |

### SQL Server

Set the parts below (what a container is given), **or** one whole connection string in `LogMiner__ConnectionString`, not both. With neither, the
service uses shared memory and its Windows account, which only works on the database host.

| Variable | Default | |
|---|---|---|
| `LogMiner__Sql__Host` | (required) | host name or address; `host\instance` for a named instance without `Port` |
| `LogMiner__Sql__Port` | 1433 | |
| `LogMiner__Sql__User` | | SQL login; empty: the pod's own identity (Kerberos, not tested here) |
| `LogMiner__Sql__Password` | | **secret**; goes together with `User` |
| `LogMiner__Sql__Encrypt` | `Mandatory` | `Mandatory`, `Strict` (TDS 8, SQL Server 2022) or `Optional` (not encrypted unless the server insists) |
| `LogMiner__Sql__TrustServerCertificate` | `false` | `true`: any certificate is accepted (anyone in between can read the stream) |
| `LogMiner__Sql__HostNameInCertificate` | | the name the server's certificate is issued to, if not `Host` |
| `LogMiner__Sql__ServerCertificate` | | file with the server's own certificate: pinned, whoever signed it (not tested here) |
| `LogMiner__Sql__ConnectTimeoutSeconds` | 15 | |
| `LogMiner__Sql__Options` | | more SqlClient keywords, e.g. `MultiSubnetFailover=true` (not the ones above) |
| `LogMiner__ConnectionString` | | instead of all of the above: a whole SqlClient connection string (**secret** if it holds a password) |
| `LogMiner__State__Database` | `logminer` | the state database on the instance |

### NATS JetStream

All of these start with `LogMiner__Sink__NatsJetStream__`. `logminer-verify` reads the same variables.

| Variable | Default | |
|---|---|---|
| `Url` | `nats://127.0.0.1:4222` | one server, or several separated by commas; `nats://`, `tls://`, `ws://`, `wss://` |
| `Stream` | `LOGMINER` | |
| `User` / `Password` | | user and password (**secret**) |
| `Token` | | **secret** |
| `NKeySeedFile` | | file with a user's NKey seed, as `nk -gen user` writes it (a line beginning with `SU`) |
| `CredentialsFile` | | `.creds` file (JWT and NKey seed, operator mode; not tested here) |
| `TlsMode` | `Auto` | `Auto` (TLS when the URL, a CA or a certificate asks for it, or the server does), `Require`, `Implicit`, `Prefer`, `Disable` |
| `TlsCaFile` | | PEM file of the CA that signed the server's certificate |
| `TlsCertFile` / `TlsKeyFile` | | client certificate and key (PEM), if the server checks clients by certificate |
| `TlsInsecureSkipVerify` | `false` | `true`: any server certificate is accepted (tests only) |
| `ManageStream` | `true` | create the stream when it is missing (never changes one that exists) |
| `AllowRollup` | `false` | a stream it creates allows roll-ups: it keeps only the newest heartbeat of each database, and anybody who may publish to it can purge a subject or all of it with one message |
| `Subjects__0` | `cdc.>` | subjects of a stream it creates |
| `Replicas` | 1 | replicas of a stream it creates |
| `MaxAgeDays` | 7 | age limit of a stream it creates |
| `DuplicateWindowMinutes` | 10 | de-duplication window of a stream it creates; well above the longest restart |
| `AckTimeoutSeconds` | 10 | how long a publish may wait for its acknowledgement |

Only one way to log in may be set. A file setting is checked at start: a missing file means the Secret is not mounted.

### Postgres

With `LogMiner__Sink__Type=postgres`. All of these start with `LogMiner__Sink__Postgres__`. Set the parts (what a container is given), **or** one
whole `ConnectionString`, not both. Tables, guarantees and how to consume: [postgres.md](postgres.md).

| Variable | Default | |
|---|---|---|
| `Host` | (required) | host name or address; several separated by commas (Npgsql tries them in turn) |
| `Port` | 5432 | |
| `Database` | the user's name | |
| `User` / `Password` | | the role; the password is a **secret** |
| `SslMode` | `VerifyFull` | `VerifyFull` (encrypted, the certificate and its name checked), `VerifyCA`, `Require` (encrypted, the certificate NOT checked), `Prefer`, `Allow`, `Disable`; `VerifyFull` also for a `ConnectionString` that does not name `SSL Mode` |
| `RootCertificate` | | PEM file of the CA that signed the server's certificate, when the system does not trust it |
| `ClientCertificate` / `ClientKey` | | client certificate and key, if the server checks clients by certificate (not tested here) |
| `ConnectTimeoutSeconds` | 15 | |
| `Options` | | more Npgsql keywords, e.g. `Keepalive=30;Target Session Attributes=primary` (not the ones above) |
| `ConnectionString` | | instead of all of the above: a whole Npgsql connection string (**secret** if it holds a password) |
| `Schema` | `logminer` | the schema of the tables; lower-case letters, digits and `_`. One per miner (`Owner`) |
| `Owner` | `LogMiner__ServerName` | the miner the schema belongs to, recorded in the destination's row when the first sink makes it; a sink of another miner is refused at the start, so give each miner a `Schema` of its own ([postgres.md](postgres.md#one-miner-per-schema)) |
| `ManageSchema` | `true` | create the schema and the tables when they are missing (never changes what exists; on a schema that has its tables a start runs no DDL) |
| `MaxConnections` | 16 | transactions at a time, each on a pooled connection (the pool has two more, for the audit and the start) |
| `MaxPayloadBytes` | 67108864 (64 MiB) | larger events come with their largest values marked as unavailable |
| `AllowUndurableCommits` | `false` | `true`: accept a Postgres with `synchronous_commit` or `fsync` off, which may lose what it acknowledged in a crash |

Whichever form is used, the sink adds what the connection string does not say itself: `SSL Mode=VerifyFull` (a `ConnectionString`; the parts
default to it too), `Target Session Attributes=read-write` when `Host` names several hosts (the audit must read the primary, not a standby that
lags; Npgsql takes none with one host), and TCP keepalive (`Tcp Keepalive Time=30`, `Tcp Keepalive Interval=10`: a `COMMIT` waits without a
timeout, and a network that goes away is noticed by TCP). `Command Timeout=0` (no limit) is refused, exit code 2: every statement but `COMMIT`
needs one.

A file setting is checked at start: a missing file means the Secret is not mounted. A Postgres that acknowledges commits it may lose (or an `UNLOGGED`
table), and a schema of another miner, are refused when a run starts (the log says why), and the service tries again.

### Capture

| Variable | Default | |
|---|---|---|
| `LogMiner__ServerName` | (required off Windows) | the instance's name in subjects, lease and positions; the same in both pods, never changed |
| `LogMiner__Databases__0`, `__1`, ... | every CDC-enabled database | names to capture, `*` and `?` as wildcards |
| `LogMiner__ExcludeDatabases__0`, ... | | names not to capture |
| `LogMiner__StartPosition` | `Auto` | a database without a position: `Auto` (where SQL Server's replication state says, else the end), `Earliest` (from SQL Server's oldest unreleased transaction, else the end: what the log has from before was released and is not published), `Latest`; nothing is published before that start point is saved |
| `LogMiner__OnGap` | `Resync` | when changes may be missing (log released by someone else, a restore): `Resync` loads the tables again, `Continue` goes on; always recorded in `logminer.dbo.gaps` |
| `LogMiner__SelfTest` | `Require` | verify a new SQL Server build in a scratch database before capturing: `Require`, `Warn`, `Off`. Needs `sysadmin` |
| `LogMiner__Workers` | 8 | databases read at the same time |
| `LogMiner__MaxBufferedMb` | 1024 | row images of open transactions per database; a larger transaction stops its database (the log is kept) |
| `LogMiner__MaxRowsPerRead` | 20000 | |
| `LogMiner__CheckpointIntervalMs` | 1000 | how often positions are saved |
| `LogMiner__ReleaseIntervalMs` | 10000 | how long SQL Server keeps a change after it was acknowledged; longer than NATS's `sync_interval` |
| `LogMiner__ReleaseLog` | `true` | let SQL Server truncate what was published (`sp_repldone`) |
| `LogMiner__MaxHeldLogMb` | 64 | log a quiet database may hold as a bookmark |
| `LogMiner__HoldCheckIntervalSeconds` | 60 | how often the log of the databases is sampled (who holds how much, for `/metrics`) and the bookmarks are checked; the standby samples as often |
| `LogMiner__SweepIntervalSeconds` | 30 | every database is read at least this often, pushed or not (a safety net) |
| `LogMiner__Routing__DestinationTemplate` | `cdc.{server}.{db}.{schema}.{table}` | the subject of an event |
| `LogMiner__Routing__PartitionKey` | `Database` | order per `Database`, `Table` or `RowKey` |

### Heartbeats

A message per database and interval that says how far its log was read, also when nothing of it changes; a database that is stuck or faulted goes
silent ([nats.md](nats.md#heartbeats)). Off by default. Switch them on after `logminer-verify` is of this version or later: an older one counts each
heartbeat as a message it cannot read and reports `RESULT: DIFFERENT`.

| Variable | Default | |
|---|---|---|
| `LogMiner__Heartbeat__IntervalSeconds` | 0 | a heartbeat per database at most this often, when its stream has caught up; 0: none; at most 3600 |
| `LogMiner__Heartbeat__DestinationTemplate` | `cdc.{server}.{db}._heartbeat` | their subject: `{server}` and `{db}` (required); another number of parts than `Routing__DestinationTemplate` |
| `LogMiner__Heartbeat__ActionQuery` | | a statement run in **every captured database** once per interval, e.g. `UPDATE dbo.lm_heartbeat SET beat = SYSUTCDATETIME() WHERE id = 1`; the table must exist there and be CDC-enabled for it to publish changes; failures are counted, never fatal; a transaction it leaves open is rolled back |
| `LogMiner__Heartbeat__ActionQueryTimeoutSeconds` | 10 | how long it may take in one database |

/metrics then has `logminer_heartbeats_total`, `logminer_heartbeat_failures_total`, `logminer_heartbeat_last_success_timestamp_seconds`,
`logminer_heartbeat_stale_databases` (no heartbeat for three intervals) and `logminer_heartbeat_action_failures_total` (with a spool that acknowledges
on its own disk there are no heartbeats, and only the last of these, when the action query is set). A stream that does not allow roll-ups (the default
for the stream logminer creates) keeps every heartbeat, about 520 bytes each: 1,200 databases at 60 s take about 0.9 GB a day, 6.3 GB over 7 days. One
that allows them keeps the newest of each database, and lets anybody who may publish to it purge it: `Sink__NatsJetStream__AllowRollup` (below).

### Push of log flushes (the doorbell)

| Variable | Default | |
|---|---|---|
| `LogMiner__Signal__Push` | `true` | SQL Server pushes log flushes through an extended-event session (needs `ALTER ANY EVENT SESSION`); otherwise it polls (and `logminer_doorbell_pushing` is not reported) |
| `LogMiner__Signal__EventSession` | `logminer_doorbell_<ServerName>` | |
| `LogMiner__Signal__DispatchIntervalMs` | 4 | |
| `LogMiner__Signal__AuditIntervalMs` | 1000 | |
| `LogMiner__Signal__FullPollIntervalMs` | 100 | |
| `LogMiner__Signal__HotPollIntervalMs` | 5 | |
| `LogMiner__Signal__HotWindowSeconds` | 10 | |

### The process

| Variable | Default | |
|---|---|---|
| `LogMiner__HealthPort` | 8080 in the image | `/livez`, `/readyz`, `/metrics`; 0: off |
| `LogMiner__HealthAddress` | every interface | the address the probe port listens on; `127.0.0.1` for this host only (outside a pod: Windows' firewall does not ask then) |
| `LogMiner__HealthLogIntervalSeconds` | 30 | a health line in the log |
| `Logging__LogLevel__Default` | `Information` | |
| `Logging__Console__FormatterName` | `simple` | `json` for log collectors |

The spool (`LogMiner__Sink__Spool__*`) and file positions (`LogMiner__State__Type=File`) need a durable disk on the host. They are not meant for a
pod. At start, what a run with `AckOn=Spooled` left in the spool undelivered is held until the source sends something, has checked its receipts, or
5 minutes have passed (not a setting): a destination that lost what it acknowledged is asked first. With `AckOn=Spooled` positions have no receipts of
their own, so there is usually nothing to check, and after a restart in a quiet period those records reach the destination up to 5 minutes late (read
from the code; not changed). This version writes `dropped.lmc` and fills
`spooled.lmc` in the spool's directory; an older version does not read them and would forward records that must not be (those dropped for a
destination that went back, those a `Delivered` run left behind a `Spooled` run). Do not roll back to an older version over a spool that is not empty.

### Metrics over OTLP

Off unless an endpoint is set; then the same metrics as `/metrics`, under the same names, and the runtime's. The standard OpenTelemetry variables
(without the `LogMiner__` prefix); all of them in [monitoring.md](monitoring.md#otlp).

| Variable | Default | |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | the collector, e.g. `http://otel-collector.monitoring:4318` (`/v1/metrics` is added) |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | | instead: the whole address, used as it is given |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` | or `grpc` |
| `OTEL_EXPORTER_OTLP_HEADERS` | | e.g. an API key (**secret**: put it in `secret.env`) |
| `OTEL_METRIC_EXPORT_INTERVAL` | 60000 | milliseconds |
| `OTEL_SERVICE_NAME` | `logminer` | |
| `OTEL_RESOURCE_ATTRIBUTES` | | more resource attributes; the service adds `logminer.server` (`ServerName`) and `service.instance.id` (the pod's name), and this wins over both |

## When something is wrong

| The log says | |
|---|---|
| `configuration: no SQL Server is configured` | set `LogMiner__Sql__Host` (or `LogMiner__ConnectionString`) |
| `configuration: ServerName is not set` | set `LogMiner__ServerName`, the same in both pods |
| `configuration: unknown source type '...'` or `unknown sink type '...'` | `LogMiner__Source__Type` or `LogMiner__Sink__Type` names one this image does not have |
| `configuration: ... go together` | a user without a password (or the other way round): is `secret.env` filled in and applied? |
| `configuration: ...: the file /etc/logminer/files/... is not there` | the `logminer-files` Secret is not mounted (`patches` in `kustomization.yaml`) |
| `Login failed for user 'logminer'` | wrong password, or the login does not exist (`create-login.sql`) |
| `The certificate chain was issued by an authority that is not trusted`, or the name does not match | see the encryption step of [2. Prepare SQL Server](#2-prepare-sql-server): `HostNameInCertificate`, `ServerCertificate` |
| `Authorization Violation` (NATS) | wrong NATS user, password, token or credentials |
| `Permissions Violation for Publish to ...` (NATS server log) | the account's permissions: see [3. Prepare NATS](#3-prepare-nats) |
| `self-test FAILED` ... `Sysadmin privileges are required`, exit code 4 | the login is not `sysadmin`: make it one, or set `LogMiner__SelfTest=Off` and run the self-test yourself ([2. Prepare SQL Server](#2-prepare-sql-server)) |
| `self-test FAILED` with anything else, exit code 4 | this SQL Server build changed something logminer relies on. It does not capture, and the log is kept. Open an issue with the log |
| `logminer-verify` does not end | its NATS user may not create or delete a consumer: the read permissions in [3. Prepare NATS](#3-prepare-nats) |
| `logminer-verify`: `RESULT: nothing to verify` although the stream has messages | its NATS user may not fetch (`$JS.API.CONSUMER.MSG.NEXT...`). The exit code is still 0 |
| `THE LOG OF <n> DATABASE(S) IS NOT RELEASED` | the stream does not hold what it acknowledged for them; see [the README](../README.md#missing-changes-are-never-silent) |
| `the OTLP export failed ...` | the collector at the address of the line `metrics over OTLP ... to ...` is not there, or the path is wrong (Prometheus' receiver: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://<prometheus>:9090/api/v1/otlp/v1/metrics`). Capturing goes on |
| `heartbeats: the stream LOGMINER does not allow roll-ups, so it keeps every heartbeat ...` | the default, with the storage it takes. To keep only the newest of each database: `AllowRollup` for a stream logminer creates, `nats stream edit LOGMINER --allow-rollup` (natscli 0.5.2) for one that exists (applies to the next heartbeats, no restart); then anybody who may publish to the stream can purge it. One with `deny_purge` cannot, its MaxAge decides |
| `health: N database(s) have sent no heartbeat for ...` | their streams are stuck, faulted (`faulted:` lines) or behind; or they wait for a destination that does not answer |

A pod in `CrashLoopBackOff` is usually a configuration problem (exit code 2): `kubectl -n logminer-sql01 logs deploy/logminer --previous`.
