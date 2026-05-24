"""
peer.py
-------
Core Peer class: TCP server + client, peer registry, message handling.
No I/O concerns (CLI, HTTP) live here.
"""

import json
import random
import socket
import sys
import threading
import time
from datetime import datetime, timezone

from opentelemetry import trace

from .instrumentation import inject_trace_context, extract_trace_context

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
    #  TCP server                                                          #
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
            self._handle_chat(msg)
        elif msg_type == "announce":
            self._handle_announce(msg)

    def _handle_chat(self, msg: dict):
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

    def _handle_announce(self, msg: dict):
        sender_id = msg.get("sender_id")
        sender_host = msg.get("host")
        sender_port = msg.get("port")
        is_reply = msg.get("reply", False)

        if not sender_id or sender_id == self.peer_id:
            return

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
    #  TCP client                                                          #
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

    def list_peers(self) -> dict[str, tuple[str, int]]:
        with self.lock:
            return dict(self.peers)
