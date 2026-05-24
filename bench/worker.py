"""
worker.py
---------
Load-generation worker and HTTP helpers for the benchmark runner.
"""

import json
import random
import statistics
import string
import threading
import time
from urllib.request import Request, urlopen


# ------------------------------------------------------------------ #
#  HTTP helpers                                                        #
# ------------------------------------------------------------------ #


def api_get(api_port: int, path: str, timeout: float = 2.0) -> dict | None:
    try:
        with urlopen(f"http://127.0.0.1:{api_port}{path}", timeout=timeout) as r:
            return json.loads(r.read())
    except Exception:
        return None


def api_post(
    api_port: int, path: str, body: dict, timeout: float = 3.0
) -> tuple[bool, float]:
    """POST body to a peer's control API. Returns (success, latency_ms)."""
    try:
        data = json.dumps(body).encode()
        req = Request(
            f"http://127.0.0.1:{api_port}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        t0 = time.perf_counter()
        with urlopen(req, timeout=timeout) as r:
            resp = json.loads(r.read())
            return resp.get("ok", False), (time.perf_counter() - t0) * 1000
    except Exception:
        return False, -1.0


def random_payload(size: int) -> str:
    return "".join(random.choices(string.ascii_letters + string.digits, k=size))


# ------------------------------------------------------------------ #
#  Load worker                                                         #
# ------------------------------------------------------------------ #


class BenchmarkWorker:
    def __init__(
        self,
        sender_id: str,
        api_port: int,
        target_ids: list[str],
        rate: float,
        duration: float,
        payload_size: int,
    ):
        self.sender_id = sender_id
        self.api_port = api_port
        self.target_ids = target_ids
        self.rate = rate
        self.duration = duration
        self.payload_size = payload_size

        self.latencies: list[float] = []
        self.sent = 0
        self.errors = 0
        self._stop = threading.Event()

    def run(self):
        interval = 1.0 / self.rate
        deadline = time.time() + self.duration

        while time.time() < deadline and not self._stop.is_set():
            t_start = time.perf_counter()

            target_id = random.choice(self.target_ids)
            ok, latency_ms = api_post(
                self.api_port,
                "/send",
                {
                    "target_id": target_id,
                    "text": random_payload(self.payload_size),
                },
            )

            if ok and latency_ms >= 0:
                self.latencies.append(latency_ms)
                self.sent += 1
            else:
                self.errors += 1

            remaining = interval - (time.perf_counter() - t_start)
            if remaining > 0:
                time.sleep(remaining)

    def stats(self) -> dict:
        if not self.latencies:
            return {
                "sent": 0,
                "errors": self.errors,
                "mean": 0,
                "p50": 0,
                "p95": 0,
                "p99": 0,
                "throughput": 0,
            }
        lat = sorted(self.latencies)
        n = len(lat)
        return {
            "sent": self.sent,
            "errors": self.errors,
            "mean": round(statistics.mean(lat), 3),
            "p50": round(lat[int(n * 0.50)], 3),
            "p95": round(lat[int(n * 0.95)], 3),
            "p99": round(lat[min(int(n * 0.99), n - 1)], 3),
            "throughput": round(self.sent / self.duration, 2),
        }
