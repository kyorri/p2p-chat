"""
control_api.py
--------------
HTTP control API used by the benchmark runner to drive peers remotely.

Endpoints:
  GET  /ready    - 200 when peer is up
  GET  /peers    - JSON list of known peer IDs
  POST /send     - {"target_id": "peer-1", "text": "..."}
  POST /announce - {"host": "127.0.0.1", "port": 7101}
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from .peer import Peer


def _make_handler(peer: Peer):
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
                ok = (
                    peer.send_chat(target_id, text)
                    if target_id
                    else peer.send_chat_to_any(text)
                )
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
    server = HTTPServer(("127.0.0.1", api_port), _make_handler(peer))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"[{peer.peer_id}] Control API on :{api_port}", flush=True)
