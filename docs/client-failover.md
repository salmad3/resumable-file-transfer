# Resume through a second ingress

Configure both TLS proxies to reach the same file store and enforce the
same tenant permissions. A second proxy can keep transfers moving when
one listener or route fails. If the writer loses its synchronous standby,
both routes can close.

```sh
store() {
    python3 -m client --host files-a.example.org --port 7443 \
        --fallback files-b.example.org 7443 --timeout 10 \
        --ca /etc/transfer/roots.pem --token-file "$HOME/.config/transfer.key" "$@"
}
store put report.bin
```

In Python, pass `fallback=("files-b.example.org", 7443)` and `timeout=10`
to the [client](client.md). Use `--tls` for the system trust store or
`--ca` for a PEM bundle that covers both proxies. The client verifies
each proxy against its own hostname before sending credentials. A
certificate verification failure stops the request.

## When the connection fails

Each wire command gets one deadline, ten seconds by default. Resolution,
TCP, TLS and the reply share that budget. With a fallback, the first
route gets half the time to connect or complete a read. The second can
use whatever remains. Each chunk starts a fresh command.

- If the first connection fails before sending, the client can send the
  command through the second proxy. Once it starts a write, it allows
  the full remaining budget for acknowledgment and never replays it.
- The client can repeat a `STAT` or `GET` once after a lost reply or an
  explicit `ERR NOROUTE` from the proxy. It discards a truncated chunk
  and requests the same offset. Other server errors, malformed headers
  and digest mismatches stop the operation.
- The client prefers the other route on its next command after a transport
  failure on the first. A new CLI invocation starts with `--host`.

## Recover a lost acknowledgment

The CLI prints recovery guidance when the server may have committed a
write. In Python, check `getattr(error, "outcome_unknown", False)` on the
original exception. A failure during DNS resolution or the TLS handshake
precedes the write.

After a lost `PUT` reply, run `store put report.bin` again with the unchanged
source. The client hashes it again, asks for the stored offset and resumes
there. If publication already succeeded, it reads the object back and
checks its digest. Preserve the source if that check fails.

After a lost `ABORT` reply, run `store stat "$digest"` with the original
digest and consult the other writers. Repeating the abort could discard
a newer upload of the same file.
