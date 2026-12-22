"""Reject a single command when HAProxy has no healthy application server."""

import argparse
import asyncio
from contextlib import suppress

MAX_CONNECTIONS = 128


async def refuse(reader, writer):
    # Unread upload bytes can turn a graceful close into a reset. Drain one
    # bounded frame without authenticating, storing or logging the request.
    header = await reader.readuntil(b"\n")
    fields = header[:-1].split(b" ")
    remaining = 0
    if fields[1:2] == [b"PUT"]:
        if len(fields) != 6 or not fields[-1].isdigit():
            return
        remaining = int(fields[-1])
        if remaining > 1 << 20:
            return
    # The route decision is final at the header. Return the refusal before
    # draining so a slow upload can still receive it within its own budget.
    writer.write(b"ERR NOROUTE\n")
    await writer.drain()
    while remaining:
        block = await reader.readexactly(min(remaining, 65536))
        remaining -= len(block)


async def listen(port, slots):
    async def handle(reader, writer):
        try:
            if slots.locked():
                return
            async with slots:
                await asyncio.wait_for(refuse(reader, writer), timeout=4)
        except (
            asyncio.TimeoutError,
            asyncio.IncompleteReadError,
            asyncio.LimitOverrunError,
            OSError,
        ):
            pass
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    return await asyncio.start_server(handle, "127.0.0.1", port, limit=512)


async def serve(port):
    slots = asyncio.Semaphore(MAX_CONNECTIONS)
    async with await listen(port, slots) as server:
        print(f"READY {port}", flush=True)
        await server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("supply a port between 1 and 65535")
    asyncio.run(serve(args.port))
