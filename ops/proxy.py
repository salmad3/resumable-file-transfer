"""Print an HAProxy configuration for three interchangeable TCP servers."""

import argparse

from ports import BACKENDS, ports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--local-stream",
        action="store_true",
        help="use one HAProxy thread and a private local NGINX handoff for the lab",
    )
    args = ports(parser, proxy=True)
    threads = "\n    nbthread 1" if args.local_stream else ""
    handoff = "\n    bind unix@stream.sock mode 600" if args.local_stream else ""
    print(f"""global
    maxconn 4096{threads}

defaults
    mode tcp
    retries 0
    timeout connect 500ms
    timeout check 750ms
    timeout client 7s
    timeout server 7s

listen file_transfer
    bind 127.0.0.1:{args.listen}{handoff}
    balance roundrobin
    option httpchk
    http-check connect port {args.metrics}
    http-check send meth GET uri-lf /ready/%[srv_name] ver HTTP/1.1 hdr Host localhost
    http-check expect status 200
    default-server check inter 500ms fall 1 rise 1
    .if version_atleast(3.1)
    default-server init-state fully-down
    .endif""")
    for name in BACKENDS:
        print(f"    server {name} 127.0.0.1:{getattr(args, name)}")
    # Only the refusal listener skips health checks. Clear the inherited
    # DOWN state for this server or it can never answer during an outage.
    print(f"""    .if version_atleast(3.1)
    default-server init-state none
    .endif
    server refusal 127.0.0.1:{args.refusal} backup no-check""")
    if args.prometheus:
        print(f"""
frontend traffic
    bind 127.0.0.1:{args.prometheus}
    mode http
    http-request use-service prometheus-exporter if {{ path /metrics }}
    http-request deny""")


if __name__ == "__main__":
    main()
