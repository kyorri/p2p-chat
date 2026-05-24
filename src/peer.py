import socket
import threading
import argparse
import time
import json
import sys
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler

from opentelemetry import trace

from instrumentation import (
    setup_telemetry,
    build_metrics,
    inject_trace_context,
    extract_trace_context,
)

BUFFER_SIZE = 4096


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class Peer:
    def __init__(
        self, host: str, port: int, peer_id: str, tracer, metrics_instruments: dict
    ):
        self.host = host
        self.port = port
        self.peer_id = peer_id
        self.peers: dict[str, tuple[str, int]] = {}
        self.running = False
        self.server_socket = None
        self.lock = threading.Lock()
        self.tracer = tracer
        self.m = metrics_instruments

    # ------------------------------------------------------------------ #
    #  TCP Server                                                          #
    # ------------------------------------------------------------------ #

    def start_server(self):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(50)
        self.running = True
        print(f"[{self.peer_id}] Listening on {self.host}:{self.port}", flush=True)

        while self.running:
            try:
                conn, addr = self.server_socket.accept()
                threading.Thread(
                    target=self._handle_incoming,
                    args=(conn, addr),
                    daemon=True,
                ).start()
            except OSError:
                break

    def _handle_incoming(self, conn: socket.socket, addr):
        try:
            data = b""
            while True:
                chunk = conn.recv(BUFFER_SIZE)
                if not chunk:
                    break
                data += chunk
                if b"\n" in data:
                    break
            if data:
                self.m["bytes_received"].add(len(data), {"peer_id": self.peer_id})
                self._process_message(data.decode().strip(), addr)
        except Exception as e:
            print(f"[{self.peer_id}] Error receiving: {e}", flush=True)
        finally:
            conn.close()

    def _process_message(self, raw: str, addr):
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        msg_type = msg.get("type")

        if msg_type == "chat":
            ctx = extract_trace_context(msg)
            with self.tracer.start_as_current_span(
                "chat.receive",
                context=ctx,
                kind=trace.SpanKind.SERVER,
            ) as span:
                sender = msg.get("sender_id", "unknown")
                text = msg.get("text", "")
                ts = msg.get("timestamp", "")
                span.set_attribute("peer.id", self.peer_id)
                span.set_attribute("sender.id", sender)
                span.set_attribute("message.length", len(text))
                self.m["messages_received"].add(
                    1,
                    {
                        "peer_id": self.peer_id,
                        "sender_id": sender,
                    },
                )
                if sys.stdin.isatty():
                    print(f"\n[{ts}] {sender}: {text}")
                    print("> ", end="", flush=True)

        elif msg_type == "announce":
            sender_id = msg.get("sender_id")
            sender_host = msg.get("host")
            sender_port = msg.get("port")
            is_reply = msg.get("reply", False)

            if sender_id and sender_id != self.peer_id:
                with self.lock:
                    already_known = sender_id in self.peers
                    self.peers[sender_id] = (sender_host, sender_port)
                if not already_known:
                    self.m["peer_count"].add(1, {"peer_id": self.peer_id})
                    if sys.stdin.isatty():
                        print(
                            f"\n[{self.peer_id}] Discovered: "
                            f"{sender_id} @ {sender_host}:{sender_port}"
                        )
                        print("> ", end="", flush=True)
                if not is_reply:
                    self.send_message(
                        sender_host,
                        sender_port,
                        {
                            "type": "announce",
                            "sender_id": self.peer_id,
                            "host": self.host,
                            "port": self.port,
                            "reply": True,
                        },
                    )

    # ------------------------------------------------------------------ #
    #  TCP Client                                                          #
    # ------------------------------------------------------------------ #

    def send_message(self, target_host: str, target_port: int, msg: dict) -> bool:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5)
                s.connect((target_host, target_port))
                payload = (json.dumps(msg) + "\n").encode()
                s.sendall(payload)
                self.m["bytes_sent"].add(len(payload), {"peer_id": self.peer_id})
            return True
        except Exception:
            self.m["send_errors"].add(1, {"peer_id": self.peer_id})
            return False

    def send_chat(self, target_id: str, text: str) -> bool:
        with self.lock:
            target = self.peers.get(target_id)
        if not target:
            if sys.stdin.isatty():
                print(
                    f"[{self.peer_id}] Unknown peer: {target_id}. "
                    f"Known: {list(self.peers.keys()) or '(none)'}"
                )
            return False
        host, port = target

        with self.tracer.start_as_current_span(
            "chat.send", kind=trace.SpanKind.CLIENT
        ) as span:
            span.set_attribute("peer.id", self.peer_id)
            span.set_attribute("target.id", target_id)
            span.set_attribute("message.length", len(text))

            msg = {
                "type": "chat",
                "sender_id": self.peer_id,
                "text": text,
                "timestamp": now_iso(),
            }
            inject_trace_context(msg)

            t0 = time.perf_counter()
            ok = self.send_message(host, port, msg)
            latency_ms = (time.perf_counter() - t0) * 1000

            if ok:
                self.m["messages_sent"].add(
                    1,
                    {
                        "peer_id": self.peer_id,
                        "target_id": target_id,
                    },
                )
                self.m["send_latency_ms"].record(
                    latency_ms,
                    {
                        "peer_id": self.peer_id,
                        "target_id": target_id,
                    },
                )
                span.set_attribute("send.latency_ms", round(latency_ms, 3))
            else:
                span.set_status(trace.StatusCode.ERROR, "send failed")
        return ok

    def send_chat_to_any(self, text: str) -> bool:
        """Send to a random known peer. Used by the benchmark control API."""
        with self.lock:
            targets = list(self.peers.keys())
        if not targets:
            return False
        import random

        return self.send_chat(random.choice(targets), text)

    def broadcast(self, text: str):
        with self.lock:
            targets = list(self.peers.keys())
        if not targets:
            print(f"[{self.peer_id}] No peers to broadcast to.")
            return
        for peer_id in targets:
            self.send_chat(peer_id, text)

    def announce_to(self, target_host: str, target_port: int):
        ok = self.send_message(
            target_host,
            target_port,
            {
                "type": "announce",
                "sender_id": self.peer_id,
                "host": self.host,
                "port": self.port,
                "reply": False,
            },
        )
        if ok and sys.stdin.isatty():
            print(f"[{self.peer_id}] Announced to {target_host}:{target_port}")

    def register_peer(self, peer_id: str, host: str, port: int):
        with self.lock:
            self.peers[peer_id] = (host, port)
        self.m["peer_count"].add(1, {"peer_id": self.peer_id})
        if sys.stdin.isatty():
            print(f"[{self.peer_id}] Registered {peer_id} @ {host}:{port}")

    def stop(self):
        self.running = False
        if self.server_socket:
            self.server_socket.close()

    def list_peers(self):
        with self.lock:
            return dict(self.peers)


# ------------------------------------------------------------------ #
#  HTTP control API (used by benchmark)                                #
# ------------------------------------------------------------------ #
# Endpoints:
#   GET  /ready          - returns 200 when peer is up
#   POST /send           - body: {"target_id": "peer-1", "text": "..."}
#   POST /announce       - body: {"host": "127.0.0.1", "port": 7101}
#   GET  /peers          - returns JSON list of known peers


def make_handler(peer: Peer):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass  # silence access logs

        def _respond(self, code: int, body: dict):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", len(data))
            self.end_headers()
            self.wfile.write(data)

        def _read_body(self) -> dict:
            length = int(self.headers.get("Content-Length", 0))
            return json.loads(self.rfile.read(length)) if length else {}

        def do_GET(self):
            if self.path == "/ready":
                self._respond(200, {"status": "ok", "peer_id": peer.peer_id})
            elif self.path == "/peers":
                self._respond(200, {"peers": list(peer.list_peers().keys())})
            else:
                self._respond(404, {"error": "not found"})

        def do_POST(self):
            body = self._read_body()
            if self.path == "/send":
                target_id = body.get("target_id")
                text = body.get("text", "hi")
                if target_id:
                    ok = peer.send_chat(target_id, text)
                else:
                    ok = peer.send_chat_to_any(text)
                self._respond(200 if ok else 500, {"ok": ok, "peer_id": peer.peer_id})
            elif self.path == "/announce":
                host = body.get("host", "127.0.0.1")
                port = int(body.get("port", 0))
                peer.announce_to(host, port)
                self._respond(200, {"ok": True})
            else:
                self._respond(404, {"error": "not found"})

    return Handler


def start_control_api(peer: Peer, api_port: int):
    server = HTTPServer(("127.0.0.1", api_port), make_handler(peer))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"[{peer.peer_id}] Control API on :{api_port}", flush=True)


# ------------------------------------------------------------------ #
#  Interactive CLI                                                      #
# ------------------------------------------------------------------ #


def run_cli(peer: Peer):
    print("\nCommands:")
    print("  /peers                        - list known peers")
    print("  /msg <peer_id> <text>         - send to a specific peer")
    print("  /broadcast <text>             - send to all peers")
    print("  /add <peer_id> <host> <port>  - manually add a peer")
    print("  /announce <host> <port>       - announce yourself to a peer")
    print("  /quit                         - exit\n")

    while True:
        try:
            line = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            peer.stop()
            break

        if not line:
            continue

        if line.startswith("/peers"):
            peers = peer.list_peers()
            if peers:
                for pid, (h, p) in peers.items():
                    print(f"  {pid} @ {h}:{p}")
            else:
                print("  (no peers known yet)")
        elif line.startswith("/msg "):
            parts = line.split(maxsplit=2)
            if len(parts) < 3:
                print("Usage: /msg <peer_id> <text>")
            else:
                peer.send_chat(parts[1], parts[2])
        elif line.startswith("/broadcast "):
            peer.broadcast(line[len("/broadcast ") :])
        elif line.startswith("/add "):
            parts = line.split()
            if len(parts) < 4:
                print("Usage: /add <peer_id> <host> <port>")
            else:
                peer.register_peer(parts[1], parts[2], int(parts[3]))
        elif line.startswith("/announce "):
            parts = line.split()
            if len(parts) < 3:
                print("Usage: /announce <host> <port>")
            else:
                peer.announce_to(parts[1], int(parts[2]))
        elif line == "/quit":
            peer.stop()
            sys.exit(0)
        else:
            print("Unknown command.")


# ------------------------------------------------------------------ #
#  Entry point                                                         #
# ------------------------------------------------------------------ #

if __name__ == "__main__":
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

    p = Peer(
        host=args.host,
        port=args.port,
        peer_id=args.id,
        tracer=tracer,
        metrics_instruments=m,
    )

    threading.Thread(target=p.start_server, daemon=True).start()
    time.sleep(0.3)

    if args.api_port:
        start_control_api(p, args.api_port)

    if args.connect:
        boot_host, boot_port = args.connect[0], int(args.connect[1])
        p.announce_to(boot_host, boot_port)
        time.sleep(0.3)

    if args.no_cli:
        print(f"[{args.id}] Server-only mode", flush=True)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            p.stop()
    else:
        run_cli(p)
