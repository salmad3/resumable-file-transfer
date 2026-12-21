# What does a device flush cost on macOS?

An early tenant trial had a large gap in publication
latency. Go requested a device flush while C and Rust used plain
`fsync`. To separate the sync call from the choice of language, we
ran two builds of the same Go server. All three servers now request
the device flush on macOS. The [current measurements](scale.md) use
that common policy.

On the installed Darwin toolchain, `os.File.Sync` requests
`F_FULLFSYNC` and falls back to `fsync` on `ENOTSUP`. Inspect the
implementation with the following command from `go/`.

```sh
cat "$(go env GOROOT)/src/internal/poll/fd_fsync_darwin.go"
```

## Hold the language and workload fixed

[The control](../bench/sync.py) copies the Go source into a temporary
directory. It builds the original, then replaces the file and directory
sync calls with a wrapper around `syscall.Fsync` and rebuilds. The wrapper
uses the file’s descriptor through `SyscallConn`. Both builds run against
disposable data. The production binary has no switch for this change.

Each run starts a new server and creates an empty store. Sixteen client
threads publish one 4 KiB object in each of 256 tenants. The next phase
reads each object and checks that the neighboring tenant’s object is
inaccessible. Elapsed times below cover each complete phase.

| Pair | First build | Native writes | Plain writes | Native reads | Plain reads |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Native | 1.613 s | 0.054 s | 0.066 s | 0.062 s |
| 2 | Plain | 1.728 s | 0.051 s | 0.055 s | 0.063 s |
| 3 | Native | 1.610 s | 0.055 s | 0.062 s | 0.064 s |
| 4 | Plain | 1.508 s | 0.055 s | 0.059 s | 0.064 s |

The write phases separated in every pair, including when the order
reversed. The read phases overlapped. This isolates the cost of the
sync path in these builds on this Mac. It leaves open how much time
belongs to file sync versus directory sync, and how the device behaves
after power loss.

On macOS, run `make sync-study` and compare the output with the
[recorded trials](../bench/sync.json). Use Go 1.27.4 to match the
reference. Four pairs support a local explanation of the timing gap.
They give no basis for choosing a durability policy on another volume.
