# Route file transfers through HAProxy

Run the C, Go and Rust cluster builds on ports 9101–9103 in the same
trusted network namespace. All three must use `@postgres`, the same
credential manifest, quota and fenced database primary. Balancing requests
across separate local stores would split an upload between servers.

## Check readiness before admitting traffic

Reserve an empty tenant for probes. Give its only principal a separate
[token file](../docs/operations.md#provision-credentials) owned by the
monitor account with mode 0600. Keep this credential out of customer
workloads. The monitor reads it once at startup.

Run the monitor under a supervisor from the repository root.

```sh
python3 -B ops/monitor.py --token-file /run/file-transfer/probe.key \
  --c 9101 --go 9102 --rust 9103 --metrics 9110
```

Each second the monitor authenticates directly to each server and requests
`STAT` for the digest of 64 zeroes. It requires exactly `ERR MISSING` followed
by EOF within one second. This exercises the database replay barrier without
creating an object. A failed probe or a result older than 2.5 seconds returns
HTTP 503. `READY 9110` only means the HTTP listener has opened.

Upgrade [clients with a fallback](../docs/client-failover.md) before
changing the proxy. Older clients stop on an explicit route refusal,
even when another ingress could serve the read.

Start the [refusal listener](refuse.py) under its own supervisor in the
same trusted namespace as HAProxy. It needs no keys or database access.
Keep the listener on loopback. It receives the original request, including
the token, and discards it without logging it.

```sh
python3 -B ops/refuse.py --port 9113
```

Pass that port to the proxy generator with `--refusal`.
Run HAProxy under a separate supervisor. The example uses the built-in
Prometheus exporter (`+PROMEX` in `haproxy -vv`).

```sh
python3 -B ops/proxy.py --c 9101 --go 9102 --rust 9103 --metrics 9110 \
  --listen 9100 --refusal 9113 --prometheus 9111 > build/haproxy.cfg
haproxy -c -f build/haproxy.cfg
haproxy -db -f build/haproxy.cfg
```

HAProxy checks `/ready/c`, `/ready/go` and `/ready/rust` every 500 ms.
One failed check removes that server from rotation. One successful check
restores it. Losing the monitor removes all three. HAProxy 3.1 and later
start each application server down. Earlier versions assume health at startup. Keep
the [TLS listener](../deploy/nginx.conf) closed until the first checks
complete and verify the routes after each restart.

When all three servers leave rotation, HAProxy selects a backup that can
only return `ERR NOROUTE`. A complete refusal means no application
received that command. If the listener also fails, a client may still
lose the reply. Treat a lost write acknowledgment as uncertain.

The listener handles up to 128 requests at once and allows four seconds
per request. An incomplete frame, slow sender or saturated listener can
still lose a reply. Monitor the listener process directly. HAProxy skips
health checks for this backup so it can work if the monitor itself stops.
The lab checks the listener directly during measurements. Each probe
sends `probe` followed by LF on the refusal port and expects exactly
`ERR NOROUTE` followed by LF and EOF within one second. These direct
checks bypass HAProxy and leave its workload counters unchanged.

Check `haproxy_backend_active_servers` for the application pool.
The proxy can report the backend as up while only the refusal listener
remains. Count sessions with `server="refusal"` separately. A connection
to that listener alone cannot prove the client received its reply.

The proxy makes one connection attempt. If a reply is lost, check `STAT`
against the expected digest and offset before resuming the upload. A
successful probe cannot establish that a previous write committed.

## Observe database replication

Run [replication.py](replication.py) every five seconds against the writer
socket. Use a separate PostgreSQL login with `pg_read_all_stats` and database
access. That role can inspect other sessions. Keep it away from clients and
the service account. Set `PGHOST` to the trusted socket directory and supply
`PGPORT`, `PGDATABASE` and `PGUSER` to the scheduled process.

The command needs `psql`. Run it as the same OS account as node_exporter
with `--collector.textfile.directory` pointing at the output directory.
Bind node_exporter to `127.0.0.1:9112` for the scrape configuration below.

```sh
python3 -B ops/replication.py --output /run/node_exporter/file-transfer.prom
```

Each run atomically replaces its metrics file. On a failed query the script
exits with status 1 and publishes only `file_transfer_postgres_up 0` and
the collection time. A stopped scheduler or unwritable directory leaves a
stale timestamp. Alert rules check both cases.

* Check `file_transfer_postgres_sync_waiters` alongside
  `file_transfer_postgres_replay_backlog_bytes` before restarting a slow
  server. A growing backlog with waiting sessions suggests blocked replay.
  The backlog covers the slowest directly connected synchronous standby.
  Missing replay positions leave this gauge absent.
* The primary flag reflects recovery state. Verify old writer fencing
  separately. Standby counts exclude cascading connections beyond the
  first hop. Connection headroom estimates ordinary slots left across the
  database server after reserved slots and connected clients.

## Alert on lost routes

Scrape the three loopback endpoints from the same namespace. Load
[alerts.yml](alerts.yml) in Prometheus and keep these job names.

```yaml
scrape_configs:
  - job_name: file-transfer-probes
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:9110"]
  - job_name: file-transfer-proxy
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:9111"]
  - job_name: file-transfer-database
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:9112"]
```

* Compare `file_transfer_probe_start_delay_seconds` with probe duration.
  A late start means the monitor could not begin on time. A late reply
  can include time the monitor spent waiting to run again.
  `file_transfer_probe_late_replies_total` counts valid replies that
  missed the deadline. They still fail readiness.

* When a server drops out, inspect `file_transfer_probes_total` by
  `backend` and `result`. A reply failure can mean the wrong key was installed,
  the reserved digest exists or the database refused the request.
* If all routes disappear, check all scrape targets and the database
  primary and standby before reopening ingress. Keep the old primary
  fenced during recovery.
* Compare `rate(haproxy_server_sessions_total{server=~"c|go|rust",proxy="file_transfer"}[5m])`
  with client outcomes. TCP sessions include failed commands. The monitor
  reports the latest probe duration separately from client latency.

Run `promtool check rules ops/alerts.yml` and
`(cd ops && promtool test rules alerts.test.yml)` after changing thresholds.
