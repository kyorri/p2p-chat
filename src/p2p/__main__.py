"""
__main__.py
-----------
Entry point for the p2p package.

Usage:
  python -m p2p --id peer-0 --port 7100 [options]
"""

import argparse
import threading
import time

from .instrumentation import setup_telemetry, build_metrics
from .peer import Peer
from .control_api import start_control_api
from .cli import run_cli


def main():
    parser = argparse.ArgumentParser(description="P2P Chat Peer")
    parser.add_argument("--id", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--prom-port", type=int, default=9464)
    parser.add_argument(
        "--api-port", type=int, default=0, help="HTTP control API port (0 = disabled)"
    )
    parser.add_argument("--otlp", default="http://localhost:4317")
    parser.add_argument("--connect", nargs=2, metavar=("HOST", "PORT"))
    parser.add_argument("--no-cli", action="store_true")
    args = parser.parse_args()

    tracer, meter = setup_telemetry(
        peer_id=args.id,
        prometheus_port=args.prom_port,
        otlp_endpoint=args.otlp,
    )
    m = build_metrics(meter)

    peer = Peer(
        host=args.host,
        port=args.port,
        peer_id=args.id,
        tracer=tracer,
        metrics_instruments=m,
    )

    threading.Thread(target=peer.start_server, daemon=True).start()
    time.sleep(0.3)

    if args.api_port:
        start_control_api(peer, args.api_port)

    if args.connect:
        boot_host, boot_port = args.connect[0], int(args.connect[1])
        peer.announce_to(boot_host, boot_port)
        time.sleep(0.3)

    if args.no_cli:
        print(f"[{args.id}] Server-only mode", flush=True)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            peer.stop()
    else:
        run_cli(peer)


if __name__ == "__main__":
    main()
