# Running a standalone shard

For servers sharing a PostgreSQL writer, use the [replication guide](cluster.md)
and [routing and monitoring instructions](../ops/README.md).

Each process serves the tenants in one credential file. Send every request
for a given tenant to the same process. A tenant name comes from the
server's credential lookup. A request cannot supply a different name.

Start any implementation with `PORT MANIFEST ROOT LIMIT`. To let
the OS choose a free port, pass zero and read the port number from
the server’s `READY <port>` line before routing traffic.
The backend listens on IPv4 loopback. Set `ROOT` to a dedicated private
directory. Each tenant can store up to `LIMIT` objects (1–4096), including
partial uploads.

## Provision credentials

[The local setup tool](../tools/provision.py) creates a new directory
under a trusted parent. Give a client only its own key file. Keep the
directory outside version control. Use separate credentials for each
service and deployment. The server reads up to 65,536 lines at startup.
Each line holds three fields separated by single spaces and ends in LF.

| Field | Meaning |
| --- | --- |
| Digest | Lowercase hexadecimal SHA-256 of the 64 ASCII characters in the key, excluding LF |
| Tenant | Isolation and quota boundary |
| Principal | Identity inside that tenant |

Generate each secret from 32 random bytes and encode it in lowercase
hex. The server rejects duplicate digests. Tenant and principal names
use 1–64 lowercase ASCII letters, digits, underscores or hyphens. Only
the owner may access the manifest. Both the manifest and token files
must be regular files owned by the accounts that read them.

The provisioner is for a fresh test environment. For rotation, add a new
digest with the same tenant and principal to a replacement manifest.
Restart the shard, migrate the client and restart again with the old
digest removed. A running process keeps its original credentials. Plan
for downtime and verify the old key returns `ERR AUTH`. Never reassign a
tenant name to a different organization while its data still exists.
The [rotation test](../tests/test_rotation.py) resumes a single upload
across both restarts and checks that the retired key loses access.

## Request framing

Open one TCP connection per operation. Send the secret, a space and the
command, ending the line with LF. Use single spaces between fields and
up to 512 printable ASCII bytes before LF. If a request carries a body,
send it immediately after LF. Responses begin with one `OK` or `ERR` line.
Only a response that declares a byte count has a body. Read it in full.

| Reply or event | What to do |
| --- | --- |
| `ERR BAD` | Check the header, decimal fields, argument count and any declared body length. |
| `ERR AUTH` | Check the key file, target shard and last restart. |
| `ERR NOROUTE` | No application received this command. Check the proxy’s active servers and readiness probes. |
| `ERR BUSY` | Reduce concurrency. Delay retries with jitter and a finite retry budget. |
| `ERR FULL` | The tenant reached its quota. Resolve capacity before resubmitting. |
| `ERR IO`, reset, timeout or lost reply | Reconcile the operation before retrying. A state change can outlive the connection. |

Incomplete headers can close without a reply. Under overload the server
makes a best effort to send an error before closing. Avoid logging
request lines, tokens and secret material.

## Bound concurrent work

A five-second socket deadline starts at accept. A partial header stays
outside the worker pool. Each tenant may occupy eight places across
running and queued commands. There are 32 workers. The process reserves
160 descriptors for worker sockets, storage handles and runtime use.
The effective soft limit must be at least 256. Go can raise the soft
limit before the server starts. To apply the same budget to all three
implementations, set both the soft and hard limits on the service process.

| Descriptor limit at startup | Queue slots | Incomplete headers |
| --- | ---: | --- |
| 256–511 | 32 | Limit minus 192 |
| 512–4095 | 128 | Limit minus 288, capped at 2048 |
| 4096 and above | 1024 | 2048 |

Once a tenant has eight requests in flight, the next one can receive
`ERR BUSY` even if another tenant can still submit work. Four busy tenants
can occupy all 32 workers. Place tenants with competing latency
requirements on separate shards.

SIGTERM and SIGINT stop acceptance and allow admitted work to finish.
Deadlines bound socket waits. A disk operation already in progress can
run longer. Drain traffic at the edge before stopping the process.

## Exercise TLS

`make edge` starts each binary behind [NGINX](../deploy/nginx.conf)
on temporary loopback ports. The test creates a temporary certificate,
checks rejection by an unconfigured client, verifies the trusted path,
runs real requests and inspects the traffic log. It requires OpenSSL 3
and NGINX with the [stream TLS module](https://nginx.org/en/docs/stream/ngx_stream_ssl_module.html).
For a dynamic stream module set `NGINX_STREAM_MODULE` to its absolute path.

The example runs in the foreground for the test. It accepts TLS 1.3
and [limits concurrent connections](https://nginx.org/en/docs/stream/ngx_stream_limit_conn_module.html)
to 64 per source IP. Clients behind a shared gateway draw from the
same allowance. A connection can close at the proxy before the backend
receives a command, without an application-level error. The
[proxy timeout](https://nginx.org/en/docs/stream/ngx_stream_proxy_module.html#proxy_timeout)
applies to idle intervals on the proxied connection. The application
still enforces its own deadline.

## Before accepting customer traffic

Keep the backend and proxy in a trusted network namespace. Anyone with
access to the plaintext hop or the key can act as that principal. Use
managed certificates, scoped secrets, ingress limits and a revocation
procedure. Route by an explicit tenant assignment. Random load balancing
would split one tenant's state across servers.

Measure admission failures separately from request latency. A successful
TCP session can contain an application error. Collect per-command result
codes and durations at the client, plus open descriptors, memory, disk
space and TLS failures at the host. Set alerts from the workload and
service objectives. Exercise shard loss, recovery and key rotation before
depending on the service. Standalone processes hold their own state.
Deploy an audit trail and a control plane separately if you need them.
