# Resume an interrupted transfer

Suppose a 257-byte file has reached byte 256 when the connection drops.
Ask for `STAT` with the SHA-256 digest of the entire file. If the reply is
`OK PART 256`, send a final `PUT` with total 257, offset 256, length 1 and
the last byte. `OK DONE 257` means the server verified and published the
object. A client that lost this reply can recover it with another `STAT`.

Every principal in a tenant can inspect progress, append bytes or discard
a staged transfer. Reads become available only after publication.
Coordinate writers for each digest. The server checks the offset under
a tenant lock, so two concurrent appends at the same
offset cannot both advance the same upload. An old request can still
match a new upload after `ABORT`. The final digest check protects the
published bytes.

## Wire contract

Send one authenticated request per connection. Use the lowercase 64-digit
hexadecimal SHA-256 digest for `hash`. Lengths and offsets count bytes.
Each request and reply header ends in LF. The binary payload follows
immediately. A read stops at the declared size.

| Command after authentication | On success | If the object is unavailable |
| --- | --- | --- |
| `PUT hash total offset size` followed by `size` bytes | `OK PART offset` with the new length or `OK DONE total` | `ERR EXISTS` for a published digest, `ERR OFFSET` for a stale offset, `ERR FULL` when a new object would exceed quota |
| `STAT hash` | `OK PART offset` or `OK DONE total` | `ERR MISSING` |
| `GET hash offset limit` | `OK DATA total size` followed by `size` bytes | `ERR MISSING` until publication, `ERR OFFSET` past the end |
| `ABORT hash` | `OK` after discarding a staged upload | `ERR EXISTS` after publication, `ERR MISSING` otherwise |

Use decimal integers without leading zeros. The maximum total and offset
are 67,108,864 bytes. Each PUT size and GET limit must fall between 1
and 1,048,576. To upload an empty file, send zero for all three PUT
numbers. The sum of offset and size must fit within total. Invalid
commands return `ERR BAD` before lookup. For a valid PUT the server
receives the entire chunk before taking the lock, then checks publication,
offset and quota in that order. The sender supplies total on each PUT.
The server remembers only the bytes on disk between chunks.

GET returns the smaller of the limit and the remaining length. A read
at the end succeeds with zero bytes. Verify the SHA-256 digest again
after assembly to detect corruption during storage or transport.

## Disk layout and recovery

This section covers the standalone store. The [replicated store](cluster.md)
keeps the same wire commands and stores chunks in PostgreSQL.

Use a dedicated local directory owned by the server account, with mode
`0700` and no special mode bits such as setgid. Keep parent directories
trusted. One process holds an exclusive advisory lock on the root
directory. Stop that process before switching implementations or doing
maintenance. Protect the tree from other writers, including processes
running under the same account.

Under `ROOT/<tenant>/`, the server stores raw bytes in `<hash>.part`
during upload and publishes them as `<hash>.blob`. Tenant directories
have mode `0700` and files have mode `0600`. On a tenant's first request,
even a lookup, the server creates its directory if absent and counts the
objects. A staged file occupies one slot, even if empty. A tenant at its
limit may finish or abort existing uploads.
A lower limit after restart preserves existing data. Plan disk space for
up to 64 MiB per slot plus filesystem overhead. Reserve space for all
configured tenants on the volume. A full disk can affect every tenant.

Disk operations run one at a time per tenant. The server checks the
request deadline after acquiring the lock and again after opening the
directory and completing any inventory. Once a disk operation begins,
the server can finish it even if the reply times out. A final append
holds the lock while reading back up to 64 MiB. Other tenants can
proceed if workers and disk bandwidth are available.

The server syncs the file before acknowledging an append. When the
length reaches the supplied total, it hashes the entire file. On mismatch
it removes the staged file, releases the slot and returns `ERR DIGEST`.
On a match it creates the final name with a hard link, syncs the
directory, removes the staging name and syncs the directory again.
Use a local filesystem that supports hard links, directory sync and
advisory locking.

On macOS, all three servers request a device flush with `F_FULLFSYNC`
for both files and directories. They fall back to `fsync` if the operation
returns `ENOTSUP`. Linux uses `fsync`. A completed sync can still depend on
the filesystem, controller and drive. The [sync experiment](sync.md)
measures elapsed time. Recovery after power loss remains untested.

All three implementations check sync errors. C and Go also check the
staging file’s close result. Rust releases the file through its standard
destructor, which cannot report a delayed close error to the client.

| Interruption | Recovery |
| --- | --- |
| While reading a chunk from the socket | A short body leaves the previous file untouched. |
| While appending to disk | `STAT` reports the actual stage length, which can fall between chunk boundaries. Resume at that offset. If the stage already spans the entire source, abort and retry. |
| After publication but before cleanup | The blob wins. The next inventory removes the stale staging link to the same inode and counts the object once. |
| During a reply, or after `ERR IO` | Ask for `STAT` before retrying. A write can reach disk even when the reply fails. |

A malformed tenant directory, unexpected hard link, symlink or incorrect
permission can produce `ERR IO`. Stop the server and inspect that directory
before making repairs. Reclaim published objects during maintenance
because the protocol has no delete command. Keep backups separate from
the active tree.

## Check a restored store

A disk error can change a byte without changing the file size. `STAT`
reports the published size. The Python client reads the object back
when `put` finds an existing copy and checks its digest.
Stop the server and run the [integrity check](../tools/check_store.py)
as the account that owns the store. Use the same root as the server.

```sh
python3 tools/check_store.py build/lab/data
```

The checker takes the server’s exclusive lock and reads each published
file in 1 MiB blocks. It compares SHA-256 with the filename. The
`staged` count covers unfinished uploads, whose final digest cannot
validate a partial file. A `pending_cleanup` entry is a second name for
a published file. The checker leaves both names in place for the server
to reconcile.

Exit status 0 means the inspected files passed. Status 1 indicates a
problem in the tree. Inspect the paths on standard error and recover
damaged data from a verified backup. Status 2 means the checker could
not scan the root, for example because the server still holds the lock.
Compare the inventory with an independent backup manifest to detect
missing files. The checker makes no repairs.

## What happens when the disk fills?

If a write or a file sync fails on a new upload, the server tries to
remove the stage and sync the directory. On an existing upload it tries
to truncate the file to its previous length. Either failure invalidates
the cached count. The next request rebuilds it from disk, even if the
cleanup itself failed.

The [socket tests](../tests/test_storage.py) start a child server with
a one-byte file size limit and a single slot. A two-byte upload fails.
A one-byte upload under a different digest must still succeed.

Run `python3 -B tests/disk_faults.py` to exercise additional
[failure cases](../tests/disk_faults.py) in a temporary C build.
One trial stops a write after the third byte and injects `ENOSPC`.
A successful rollback preserves the previous two bytes. When truncation
also fails, `STAT` reports three bytes. The test resumes from that
offset and checks the completed file, staging names and remaining quota.
The test intercepts selected system calls without filling your disk.

## Would a duplicate write pass the tests?

Run `python3 -B tests/mutations.py` from the repository root. It builds
the unmodified C server in a temporary directory and requires the selected
[storage tests](../tests/test_storage.py) to pass. Each subsequent build
introduces one fault. A test must observe the exact wrong reply. Compilation
errors, timeouts and unrelated failures fail the experiment.

For example, accepting a stale offset makes the server acknowledge the
same first 256 bytes twice. The final file can still look correct, so
checking only its digest would miss the bug. The test expects
`ERR OFFSET` on the replay and detects the second `OK PART 256`.

The [other mutations](../tests/mutations.py) bypass the digest check,
leak a discarded slot, forget partial uploads on restart, allow an extra
object or omit the last byte of a range. These trials measure sensitivity
to the selected faults in the C implementation. The same socket tests
also run unchanged against the Go and Rust servers.

The [comparison test](../tests/compare.py) checks each server's replies
against an in-memory model of staged and published bytes. The seeded
sequence uses a fresh pair of tenants every 100 requests so that full
tenants cannot prevent later writes. Each round ends with a second writer
resuming an upload and the first writer reading it back. Twice during the
1,500 requests, the test restarts each server before the second writer
checks the offset. The test also requires quota and digest rejections.
The model assumes successful disk operations.
