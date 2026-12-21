# Verification

The C server is the default build. The Go and Rust servers implement the
same protocol independently. All three run against the Python client and
the same socket tests. The servers share neither a runtime nor a library
for the application logic.

## Build from a fresh checkout

Use a POSIX host with IPv4 loopback. Set a soft descriptor limit of at
least 256 for the server. Use 4096 or higher for the full burst trial.
The reference runs used macOS 27.3 on Apple silicon. The
[CI job](../.github/workflows/verify.yml) targets Ubuntu 24.04 and
awaits its first run.

| Component | Reference setup |
| --- | --- |
| C | C17, Apple Clang 15, Make, pkg-config, OpenSSL 3.6.2 |
| Go | Go 1.27.4, standard library, race detector with a C compiler |
| Rust | Rust 1.99.1, Cargo, rustfmt, Clippy and the committed lockfile |
| Tests | Python 3.14.4, standard library, OpenSSL 3 CLI |
| TLS exercise | NGINX with the stream and stream TLS modules |

Use `pkg-config --modversion libcrypto` to check the C dependency. Cargo
may need network access to fetch the locked crates on the first build.
Run the commands at the repository root.

```sh
make ports
make verify
make edge
```

## Choose a check

| Command | What it exercises |
| --- | --- |
| `make test-c` | C server, enrollment, protocol and client behavior |
| `make test-go` | Go vet, unit tests and the socket suite |
| `make test-rust` | Rust formatting, Clippy, unit tests and the socket suite |
| `make compare` | [Cross-language checks](../tests/compare.py) on independent processes |
| `make mutations` | [Deliberate changes](../tests/mutations.py) that must fail for the expected reason |
| `make sanitize` | C with UndefinedBehaviorSanitizer by default |
| `make race` | Go unit tests and socket suite with the race detector |
| `make edge` | Each implementation behind a [local TLS proxy](../tests/edge.py) |
| `make bench` | [Tenant workload and connection burst](scale.md) |

Use `make sanitize SANITIZERS=address,undefined` with compatible compiler
runtimes. On the reference Mac the two sanitizer suites ran separately.
The AddressSanitizer run used Clang 19 and the runtime bundled with the
local Rust toolchain.

Store live data outside `build/` because `make clean` removes that
directory. Cargo keeps its own cache under `rust/target/`.

## Check the boundaries

With a limit of 256 descriptors, each child server can hold 64 incomplete
headers. The [admission tests](../tests/test_transport_pressure.py)
fill that budget, expect `BUSY` on the next connection and finish a
previously accepted request before checking that the listener recovers. The [transport suite](../tests/test_transport.py)
also checks a slow sender that sends a byte every quarter second. The
connection must expire even though new bytes keep arriving.

A paused server or an overloaded client can affect timing on a shared
host. The runs leave service levels and recovery after host failure
unverified.

## Storage checks

`make verify` also runs `make disk-faults`. The [fault tests](../tests/disk_faults.py)
intercept specific calls in a disposable C build. They cover partial
writes, a failed rollback and errors between publication and cleanup.
The [storage suite](../tests/test_storage.py) exercises process death,
concurrent writers, quota accounting and a file size limit in each
language. The comparison reads back a 64 MiB object in reverse chunk
order, using a different byte pattern at each offset.

The [sync study](sync.md) runs separately on macOS. Neither the study
nor a forced process exit simulates power loss.
