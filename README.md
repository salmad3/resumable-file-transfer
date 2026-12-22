# Resumable file transfer

If a server stops halfway through an upload, the next server can pick up
at the stored byte offset. The C, Go and Rust implementations share a
protocol. In standalone mode, one process owns the local store at a time.

[Storage protocol](docs/storage.md) · [Client](docs/client.md) · [Operations](docs/operations.md) · [Replication](docs/cluster.md) · [Load test](docs/scale.md)

## What survives a restart?

The original sender wrote a full 256-byte block even when it had one byte
left. A 257-byte file could arrive as 512 bytes. The [restart test](tests/compare.py)
uses that last byte to check exactly where an interrupted upload resumes.

| Step | What the next process sees |
| --- | --- |
| Upload the first 256 bytes, then kill the server | `STAT` reports `PART 256`. Readers cannot see the object. |
| Restart in another language and send the last byte | The server verifies the complete SHA-256 digest and publishes 257 bytes. |
| Kill the writer and start the third implementation | A reader in the same tenant gets the original bytes. A different tenant gets `MISSING`. |

The test runs all six orderings of C, Go and Rust. It also checks that
a second process cannot open the store while the first owns it.

## Try a transfer

Use a C17 compiler, Make, pkg-config, OpenSSL 3 headers and CLI,
and Python 3.10 or later. Run these commands from the repository root.
The setup command requires a new directory.

```sh
make c
python3 tools/provision.py build/lab north/sender north/reader
build/c-server 9100 build/lab/accounts build/lab/data 8
```

In another terminal at the same root, send this README and compare the
download byte for byte.

```sh
python3 -m client --port 9100 --token-file build/lab/keys/north/sender.key \
    put README.md
digest=$(openssl dgst -sha256 -r README.md | cut -d ' ' -f 1)
python3 -m client --port 9100 --token-file build/lab/keys/north/reader.key \
    get "$digest" build/copy.md
cmp README.md build/copy.md
```

Interrupt a larger upload and run `put` again with the same file. The
client asks for the stored offset before sending more data. Downloads
verify the digest before creating the destination and refuse to overwrite
an existing path. If `put` finds the file already published, it reads
the stored bytes back to verify their digest. To check an entire
restored store, [run the offline checker](docs/storage.md#check-a-restored-store).

## What does a device flush cost?

On macOS all three standalone servers request a device flush before
acknowledging writes. In a [paired experiment](docs/sync.md), the Go server published
256 new 4 KiB objects in a median of 1.61 seconds. A temporary build
using plain `fsync` took 0.054 seconds. Read times overlapped. The
experiment measures latency and leaves power loss untested.

## Run several servers on one shard

An upload can start on the C server and finish on the Rust server while
both stay online. Each chunk goes through the same PostgreSQL writer.
The Go server can read the published object after the synchronous standby
applies the commit.

Run `make verify-ha` to [exercise failover](docs/cluster.md). The drill
stops each server, changes the database writer under load and checks every
acknowledged write. The [operations guide](ops/README.md) covers HAProxy
routing, replay lag and alerts. The [traffic driver](bench/sustain.md)
measures latency from each scheduled arrival.

A failed upload can still commit. The [network drill](docs/hosts.md)
cuts replication while a write is in flight and checks which bytes
survive. The [restore drill](docs/restore.md) recovers a partial upload
and finishes it across C, Go and Rust.

If an ingress fails mid-upload, the [client](docs/client-failover.md)
can check the offset through a second route. If the whole site fails,
[recovery from archived WAL](docs/site-recovery.md) can bring back an
aborted upload. The drill checks the client's receipt before resuming.

## Recovery under load

The file service and the [peer directory](https://github.com/salmad3/peer-directory)
passed [three of nine trials](docs/replication-waits.md#repeat-trials-after-promotion)
on one Mac with a shared SSD. They passed twice in a row, short of
our target of three consecutive passes.

After standby promotion, each client scheduled 40 workflows per second
for five minutes across 10,000 tenants. Each service had to complete
12,000 workflows and verify its restore. The final trial ended with 317
missed starts across both clients.

In trial 7 both clients finished, but the file backup failed before
restore. The cause remains unknown. In trial 8 the file client received
26 empty replies. [Fault tests](docs/replication-waits.md#where-the-replies-went)
reproduced the symptom when all routes closed. The logs cannot
establish which writes committed. A complete `ERR NOROUTE` now
identifies a command that never reached an application server.

Performance across independent hosts remains unverified. The separate
[writer loss test](docs/under-load.md#abrupt-writer-loss-during-traffic)
covers requests in flight during failover.

## Verify the implementations

On each push, [GitHub Actions](.github/workflows/verify.yml) runs a
15-second replication workload. The paired trials run separately.
The [scheduling analysis](docs/isolation.md) explains how the clients
count missed starts.

```sh
make test-c     # C server and Python clients
make ports      # Build C, Go and Rust
make compare    # Switch writers and compare replies
make verify     # Include fault injection, sanitizers and Go race detection
```

The [verification guide](docs/verification.md) covers toolchains, TLS
and the [10,000-tenant trial](docs/scale.md). Each tenant has its own
object quota. Principals in the same tenant share access to uploads.
The current limits are 64 MiB per object and 1 MiB per chunk.

The standalone server binds to loopback and requires a trusted local
filesystem. Neither mode supports online deletion of published objects. Review
[capacity and recovery](docs/storage.md#disk-layout-and-recovery)
before using it with valuable data.
