# Resume an upload

Run `put` again with the same file if a connection drops. The client
hashes the source, asks the server how many bytes it has and starts
sending at that offset. If the server committed the last chunk before
the reply was lost, the client returns the existing object's status.

For two TLS endpoints, configure a [fallback route](client-failover.md).
The client can repeat a read through the other route. Once it begins
sending a mutation, the caller must resolve any uncertainty.

Use Python 3.10 or newer at the repository root. Replace `7000` with the
port in the server's `READY` line. The token file holds the original
64 lowercase hex digits, with an optional final newline. It must be a
regular file owned by your account. Give it mode `0600` or `0400` and
pass the path directly. The client refuses symlinks.

```sh
store() {
    python3 -m client --port 7000 --token-file "$HOME/.config/transfer.key" "$@"
}
digest=$(store put report.bin | python3 -c 'import json, sys; print(json.load(sys.stdin)["sha256"])')
```

The JSON response includes `sha256`, `size` in bytes and `state`. The
command saves the digest in a shell variable for the next two calls.

```sh
store stat "$digest"
store get "$digest" received.bin
cmp report.bin received.bin
```

## Recovery

Keep the source stable until upload finishes. Supply a regular file of
at most 64 MiB directly, without a symlink. The client reads it
once for hashing, then sends the missing bytes in chunks of at most 1 MiB. A `part` status reports the stored
prefix length. When another writer advances the offset, wait for it to
finish and run `stat` again.

If the object already exists, `put` reads it back in chunks and verifies
the digest. This costs one full download, including when another writer
finishes first or you rerun `put` after losing the last reply. A digest
mismatch leaves the published object untouched. Keep your source and
check the stored copy. Use `stat` for a cheaper size and progress check.

The client checks the open file’s metadata and the identity of its path.
These checks can detect edits and replacements during a transfer. They
cannot freeze the source. If the source changes during the last request,
the server may already have published the earlier version. When a
source change interrupts a transfer with confirmed progress, the error
includes the original digest and the last confirmed offset. Run
`stat` with that digest. If the result is `part`, it still occupies
a slot. Check with other writers before using `abort` to free it.

On slower links, try `store put report.bin --chunk 65536` or
`store get "$digest" received.bin --chunk 65536`. Each chunk needs
to fit the server’s five-second socket budget. Choose a size between
4 KiB and 1 MiB. Smaller chunks require more connections.

If a crash leaves a partial object as long as the source, check that no
writer still needs it. Then use `store abort "$digest"` and restart with
`put`. An abort discards the partial object for the whole tenant. It
cannot remove a completed object.

The client never resends a submitted mutation. A lost reply or
`ERR IO` can leave the outcome uncertain. Check `stat` before deciding
what to send next. Repeating an abort can delete a new partial upload
under the same digest.

A download starts at byte zero. Use a trusted destination directory on
a filesystem that supports hard links. The client verifies SHA-256,
syncs the temporary file and creates the final name only if it is free.
A failed directory sync can leave the verified file visible. Check
the destination before retrying. A forced exit may leave a hidden
`.download-*` file.

## Connections and errors

Plaintext is limited to `127.0.0.1` and `::1`. Use a trusted machine for
loopback. For a remote TLS proxy add `--host files.example.org --tls`
before the subcommand. Use `--ca path/to/root.pem` to enable TLS with
a private trust store. The client checks the server name and certificate.
Each chunk uses a fresh connection. A failed request exits with status
1 and writes a diagnostic to standard error.

```python
from pathlib import Path
from client import Client

store = Client(port=7000, token_file=Path.home() / ".config/transfer.key")
result = store.put(Path("report.bin"))
store.get(result.sha256, Path("copy.bin"))
```

Python callers can inspect `ServerError.code` for server errors.
Malformed replies raise `ProtocolError`, while local validation and
transport failures raise `ValueError` or `OSError`.
