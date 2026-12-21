"""Command-line access to the file store."""

import argparse
import json
import ssl
import sys
from dataclasses import asdict
from pathlib import Path

from . import Client, ProtocolError, ServerError
from .transfer import CHUNK, IntegrityError
from .transport import connection_options

RECOVERY = {
    "put": "If the reply was lost, rerun put with the unchanged source.",
    "abort": "Check stat and coordinate with other writers before repeating an abort.",
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    connection_options(parser)
    commands = parser.add_subparsers(dest="command", required=True)
    put = commands.add_parser("put", help="upload a file or resume a partial upload")
    put.add_argument("source", type=Path)
    get = commands.add_parser("get", help="download and verify a new file")
    get.add_argument("sha256")
    get.add_argument("destination", type=Path)
    for command in (put, get):
        command.add_argument(
            "--chunk",
            type=int,
            default=CHUNK,
            metavar="BYTES",
            help="send or request 4096 to 1048576 bytes per connection",
        )
    stat = commands.add_parser("stat", help="read the upload state and byte count")
    stat.add_argument("sha256")
    abort = commands.add_parser("abort", help="remove a partial upload")
    abort.add_argument("sha256")
    args = parser.parse_args()

    try:
        client = Client(
            host=args.host,
            port=args.port,
            token_file=args.token_file,
            tls=args.tls,
            ca=args.ca,
        )
        if args.command == "put":
            result = asdict(client.put(args.source, chunk=args.chunk))
        elif args.command == "get":
            result = asdict(client.get(args.sha256, args.destination, chunk=args.chunk))
        elif args.command == "stat":
            result = asdict(client.stat(args.sha256))
        else:
            client.abort(args.sha256)
            result = {"aborted": args.sha256}
        print(json.dumps(result))
    except (ServerError, ProtocolError, OSError, ValueError) as exc:
        print(f"{args.command}: {exc}", file=sys.stderr)
        # A TLS close or a reset can arrive after the server commits. A
        # failed certificate check happens before the client sends a request.
        uncertain = (
            isinstance(
                exc,
                (
                    TimeoutError,
                    ConnectionResetError,
                    ConnectionAbortedError,
                    BrokenPipeError,
                    ProtocolError,
                ),
            )
            or (
                isinstance(exc, ssl.SSLError)
                and not isinstance(exc, ssl.SSLCertVerificationError)
            )
            or (isinstance(exc, ServerError) and exc.code == "IO")
        )
        if isinstance(exc, IntegrityError):
            advice = (
                "Keep the source and check the stored copy before retrying."
                if args.command == "put"
                else "Check the stored copy before downloading again."
            )
            print(advice, file=sys.stderr)
        elif uncertain and args.command in RECOVERY:
            print(RECOVERY[args.command], file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
