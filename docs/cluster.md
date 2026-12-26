# Replicate a file transfer shard

Use this mode when several C, Go or Rust servers need to handle requests
for the same tenant. They authenticate against identical local manifests
and share a PostgreSQL writer. The wire protocol stays the same. Start
with an empty database. There is no automatic import from standalone mode.

The local test below exercises database processes on one machine. The
[four-guest drill](hosts.md) cuts network links, [fences the old writer](fencing.md)
and [restores a backup](restore.md) after running the [tenant workload](fleet.md).

## Try a writer failure

Use the [build toolchain](verification.md) with libpq headers, `promtool`,
HAProxy 3.2 with `+PROMEX` and PostgreSQL 16 through 18. Put `initdb`, `pg_ctl`,
`pg_basebackup` and `psql` from the same installation on `PATH`. Run as an
unprivileged user with a writable `/tmp`. The TLS run also needs NGINX with
the stream and stream TLS modules. See the [CI configuration](../.github/workflows/verify.yml)
for the Ubuntu setup. Testing a warning at login requires PostgreSQL 17
or later. PostgreSQL 16 runs the other commit interruption cases.

```sh
make verify-ha
python3 -B cluster/exercise.py --seconds 300 --rate 150
python3 -B cluster/exercise.py --tls --stall-seconds 30 --seconds 300 --rate 150
```

Each run creates a private socket directory, temporary credentials and
three database processes on one host. A sends WAL to its synchronous
standby B. B forwards it to C. The test can promote only B. C can lag
behind B until the promotion completes.

The [drill](../cluster/exercise.py) pauses replay twice. Each implementation
submits a write, a read and a request to abort a missing upload.
All nine calls must wait until B replays their transactions.
Then the drill pauses B with monitoring active. A connected standby that
stops applying changes must close every route. Direct requests during the
stall must fail without adding more blocked commits after the guard trips.

Next, the drill kills each application in turn. It waits for both the
monitor and HAProxy to remove it, checks reads through the survivors and
restarts the process.

During the writer change, each implementation sends distinct writes.
The drill stops A, checks that a write fails while A is fenced, promotes B
and waits for C to stream synchronously before moving the writer socket.
It checks each acknowledged write through another implementation and
counts inconclusive replies separately. It also requires fresh writes
through every backend and the proxy. Removing C must close every route.

The [timed traffic](../bench/sustain.md) starts after C rejoins. `--tls`
covers this last phase. HAProxy counters exclude setup and cleanup and must
match the number of requests sent by the driver. Pushes run a short TLS
check in CI. Start the Verify workflow manually for the five-minute trial.
The longer trial includes a 30-second replay stall before promotion.

## Local results

The new writer retained every acknowledged upload in the promotion
test. Of the 96 uploads, 72 received an acknowledgment and 24 had an
unknown outcome. None of the latter appeared on the new writer.

Four read probes failed during the switch. The first successful read
through the new writer completed 298 ms after the drill began stopping
the old writer. The drill required 35 consecutive successful reads
before declaring recovery.

After recovery, the driver scheduled 150 requests per second over TLS 1.3
for five minutes across 128 tenants. All 45,000 checks passed.

| C sessions | Go sessions | Rust sessions | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 15,000 | 15,000 | 15,000 | 3.85 ms | 5.83 ms | 8.61 ms |

Latency runs from the scheduled arrival through the complete reply.
Both services ran concurrently on one Mac over loopback. Each request
opened a fresh connection. The table excludes the writer interruption.

An earlier run overlapped with the standalone test suites. The driver
missed 265 arrivals. Its queue filled on 264 occasions and it woke up
late once.
Every request sent received the expected reply. The p99 for those
requests was 255.39 ms. That run failed the scheduling check.

The [raw results](../bench/replicated.json) include ten-second intervals,
the request mix and both runs. These observations cannot isolate the cause
of the delay. Measure capacity and recovery on the intended network.

## Configure the writer

Use a dedicated PostgreSQL cluster for each shard. Its roles are cluster-wide.
Keep `fsync` and `full_page_writes` enabled, provision persistent storage and
configure one named synchronous physical standby. Restrict replication access
to the expected host and identity. A standby name alone cannot establish
identity. Keep backups and enough WAL for recovery. Rehearse a restore into
an isolated cluster before admitting customer data.

Run [schema.sql](../cluster/schema.sql) once as the database administrator
in a fresh database named `file_transfer`. Then set the capacity per
tenant and grant the login access to the request function. The example
uses 128 entries per tenant.

```sql
INSERT INTO transfer.policy (max_entries) VALUES (128);
CREATE ROLE file_transfer LOGIN CONNECTION LIMIT 96 IN ROLE transfer_api;
```

The login lacks direct access to service tables but can submit requests
for any tenant, so give that login only to trusted application servers.
The function owner can read replication statistics. Keep the separate
[monitoring role](../ops/README.md#observe-database-replication) out of the
request path. Keep SQL parameters and credentials out of logs.

Use a private Unix socket to the writer or a trusted local proxy that
pins one database session per connection. Protect any remote hop separately.
Configure local authentication for the service account. Supply a clean
process environment and start each server under supervision.

```sh
make ha
export PGHOST=/run/file-transfer/writer PGPORT=5432
export PGDATABASE=file_transfer PGUSER=file_transfer
build/c-server-ha 9101 /run/file-transfer/accounts @postgres 128
```

Run `build/go-server-ha` on 9102 and `build/rust-server-ha` on 9103 with
the same remaining arguments. Check the manifest version on each host before
opening the [proxy](../ops/README.md). A mismatched limit returns `ERR IO`.
`READY` only confirms that the process bound its port. Require a successful
authenticated probe before routing traffic. Keep all plaintext listeners
inside a trusted namespace. Terminate client TLS before HAProxy.

## What a reply tells you

Each request runs as one autocommit statement. A tenant lock serializes
updates and quota decisions. Readers share the lock. The database must be
a writer with a streaming synchronous standby. The adapters request
[`remote_apply`](https://www.postgresql.org/docs/18/warm-standby.html#SYNCHRONOUS-REPLICATION)
and wait for the final transaction status. A successful change writes
to a logged table. Reads and valid commands that change nothing emit a
transactional WAL record. Both paths wait for replay before replying.
Budget for disk writes and replica latency on reads and probes.
The guard checks the writer’s settings. Verify the standby’s durability
settings separately. Keep the named standby fixed during normal operation.
Changing membership requires draining traffic and confirming the candidate
has replayed the last acknowledged transaction.

The request function checks for sessions waiting on synchronous replication.
When three requests from the service login have run for over two seconds
and are still waiting, it refuses new work with `ERR IO`. Concurrent requests
can pass that check together. The login limit protects capacity for other
accounts. Statement age includes lock waits and execution before commit.
Slow requests can trip the guard even on a healthy network. Check database
contention alongside replay latency before intervening.

Treat a lost reply or `ERR IO` after submission as an unknown outcome.
PostgreSQL can commit locally before the wait for replay ends. A canceled
wait can produce a warning after the result row. The adapters discard that
session and withhold success. They never replay a submitted command.

Run `STAT` for the intended digest before resuming an upload. If it returns
`DONE`, read and verify the published object. A partial upload records bytes
only. Keep the declared size and content fixed across retries. A failed
digest check discards the staged data. Coordinate writers before using
`ABORT` to reclaim a slot. Published objects occupy quota permanently.

PostgreSQL stores data in 64 KiB pages. A 1 MiB unaligned read touches up
to 17 pages. Final publication assembles the object and checks its SHA-256
digest. Allow memory for multiple copies of a 64 MiB object and temporary
disk space for aggregation. Two transactions at a time can finalize objects
larger than 4 MiB. Further attempts return `ERR BUSY`. Include indexes,
WAL, replicas and backups in the disk budget. The standalone filesystem
checker cannot inspect this database.

## Recover a failed writer

1. Close ingress and fence the old writer, including existing sessions.
   A failed health check cannot prove the old writer stopped. If fencing
   or the last synchronous standby's identity is uncertain, keep traffic closed.
2. Use the database manager to promote the confirmed synchronous standby.
   Check its timeline and attach a new synchronous peer. Rebuild any
   divergent nodes before allowing them to rejoin.
3. Move the writer endpoint, drain stale connections and verify the primary
   flag, synchronous standby count and replay backlog. Test a known record
   through each backend before reopening the proxy.
4. Reconcile interrupted requests and compare application results with
   [the proxy and database metrics](../ops/README.md). Keep administrator
   connections available. A stalled replay can hold database sessions even
   after application deadlines expire.

## Budget connections across both routes

Set `DB_SESSIONS` on each replicated server before startup. Use an integer
from 4 through 32 without leading zeros. Each server starts that many
request workers and defaults to 32. Go also applies the same limit to its
pgx connection pool. Each tenant can occupy a quarter of the worker count,
rounded down, including queued requests. Local storage builds ignore
this setting.

The [database tests](../tests/postgres_contract.py) hold reads on an
advisory lock with limits of 4, 8 and 11 workers. One tenant fills its
allowance first. The next request from that tenant must return `ERR BUSY`
while other tenants can still use the remaining workers. Once every
worker is busy, a new tenant can queue its allowance. The next read
must fail before the controller releases the lock.

The lab gives the service login 96 connections. Two ingress stacks with
three servers each could request 192. Setting `DB_SESSIONS=8` on all six
budgets 48 connections and leaves 48 for overlap. The setting bounds
client concurrency. PostgreSQL may still retain earlier sessions waiting
for replication after the client closes. Keep the database role limit
and reserve separate capacity for administrators and replication.

Run `make verify-ingress` with the [client fallback](client-failover.md)
dependencies installed. The drill freezes one monitor while NGINX still
accepts connections. The proxy must refuse a write with `ERR NOROUTE`.
A read must cross to the healthy route and find the key absent.
The drill then stops the refusal listener as well. A write that loses
its reply must stop with an unknown outcome.

Before pausing standby replay, the controller checks that each test
object is absent and starts all 36 clients. After the pause takes
effect, each server receives six writes for distinct tenants. Both
proxies must withdraw all routes. Every half second the controller
checks the 96-session ceiling. It must see all 36 tenant writes waiting
for replication at once. Exclusive tenant locks distinguish the writes
from readiness probes. Every write must return `ERR IO`. After replay
resumes, the controller verifies each write without resubmitting it.

Finally it stops the first stack between commands. Through the remaining
route, the client resumes at byte offset 65,535 and verifies
the full download.
The drill checks continuity for one client. Measure survivor capacity
under sustained traffic before sizing a deployment.

The automated fence can stop only a QEMU guest that this controller
started. Use a writer manager with authority over the actual hosts and
redundant ingress in a deployment. Rehearse storage loss and partitions
across independent failure domains and time the recovery there.
