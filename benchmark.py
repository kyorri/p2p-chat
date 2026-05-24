"""
benchmark.py
------------
Benchmarking script for the P2P chat application.

Usage:
  python benchmark.py --peers 4 --rate 5 --duration 30
  python benchmark.py --sweep 2,4,8 --rate 5 --duration 20
"""

import argparse
import json
import os
import random
import signal
import statistics
import string
import subprocess
import sys
import time
import threading
from urllib.request import urlopen, Request


BASE_PEER_PORT = 7100  # TCP chat ports
BASE_API_PORT = 8100  # HTTP control API ports
BASE_PROM_PORT = 9500  # Prometheus metrics ports
OTLP_ENDPOINT = "http://localhost:4317"


# ------------------------------------------------------------------ #
#  Port cleanup                                                        #
# ------------------------------------------------------------------ #


def _kill_ports(ports: set):
    """Kill processes listening on given ports via /proc/net/tcp."""
    listening = {}
    for path in ["/proc/net/tcp", "/proc/net/tcp6"]:
        try:
            with open(path) as f:
                for line in f.readlines()[1:]:
                    parts = line.split()
                    if len(parts) < 10:
                        continue
                    if parts[3] != "0A":
                        continue
                    port_num = int(parts[1].split(":")[-1], 16)
                    if port_num in ports:
                        listening[parts[9]] = port_num
        except FileNotFoundError:
            pass

    if not listening:
        return

    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        fd_dir = f"/proc/{pid}/fd"
        try:
            for fd in os.listdir(fd_dir):
                try:
                    link = os.readlink(f"{fd_dir}/{fd}")
                    if link.startswith("socket:["):
                        inode = link[8:-1]
                        if inode in listening:
                            os.kill(int(pid), 9)
                except (OSError, PermissionError):
                    pass
        except (OSError, PermissionError):
            pass


# ------------------------------------------------------------------ #
#  HTTP control API helpers                                            #
# ------------------------------------------------------------------ #


def api_get(api_port: int, path: str, timeout: float = 2.0) -> dict | None:
    try:
        url = f"http://127.0.0.1:{api_port}{path}"
        with urlopen(url, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception:
        return None


def api_post(
    api_port: int, path: str, body: dict, timeout: float = 3.0
) -> tuple[bool, float]:
    """
    POST body to the peer's control API.
    Returns (success, latency_ms).
    """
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
            latency_ms = (time.perf_counter() - t0) * 1000
            return resp.get("ok", False), latency_ms
    except Exception:
        return False, -1.0


def random_payload(size: int) -> str:
    return "".join(random.choices(string.ascii_letters + string.digits, k=size))


# ------------------------------------------------------------------ #
#  Peer process management                                             #
# ------------------------------------------------------------------ #


def start_peer_process(
    peer_id: str,
    tcp_port: int,
    api_port: int,
    prom_port: int,
    otlp: str = OTLP_ENDPOINT,
) -> subprocess.Popen:
    source_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "src")
    peer_script = os.path.join(source_dir, "peer.py")

    cmd = [
        sys.executable,
        peer_script,
        "--id",
        peer_id,
        "--port",
        str(tcp_port),
        "--api-port",
        str(api_port),
        "--prom-port",
        str(prom_port),
        "--otlp",
        otlp,
        "--no-cli",
    ]
    return subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def wait_for_peer_ready(api_port: int, timeout: float = 25.0) -> bool:
    """Poll GET /ready until peer responds."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = api_get(api_port, "/ready", timeout=1.0)
        if result and result.get("status") == "ok":
            return True
        time.sleep(0.3)
    return False


def mesh_peers(n: int, base_tcp: int, base_api: int, retries: int = 3):
    """Announce every peer to every other peer via the control API."""
    for i in range(n):
        for j in range(n):
            if i == j:
                continue
            for _ in range(retries):
                result = api_post(
                    base_api + i,
                    "/announce",
                    {
                        "host": "127.0.0.1",
                        "port": base_tcp + j,
                    },
                )
                if result[0]:
                    break
                time.sleep(0.1)
    time.sleep(1.5)


# ------------------------------------------------------------------ #
#  Load generation                                                     #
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

            elapsed = time.perf_counter() - t_start
            remaining = interval - elapsed
            if remaining > 0:
                time.sleep(remaining)

    def stats(self) -> dict:
        if not self.latencies:
            return {
                "sent": 0,
                "errors": self.errors,
                "p50": 0,
                "p95": 0,
                "p99": 0,
                "mean": 0,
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


# ------------------------------------------------------------------ #
#  Single benchmark run                                                #
# ------------------------------------------------------------------ #


def run_benchmark(
    n_peers: int,
    rate: float,
    duration: float,
    payload_size: int,
    base_peer_port: int,
    base_api_port: int,
    base_prom_port: int,
    otlp: str,
) -> dict:

    print(f"\n{'=' * 62}")
    print(
        f"  Peers: {n_peers}  |  Rate: {rate} msg/s/peer  |  "
        f"Duration: {duration}s  |  Payload: {payload_size}B"
    )
    print(f"{'=' * 62}")

    # 1. Kill lingering processes
    print("  Cleaning up...")
    subprocess.run(
        ["pkill", "-f", "peer.py"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    time.sleep(0.5)
    all_ports = set(
        [base_peer_port + i for i in range(n_peers)]
        + [base_api_port + i for i in range(n_peers)]
        + [base_prom_port + i for i in range(n_peers)]
    )
    _kill_ports(all_ports)
    time.sleep(1.0)

    # 2. Start peers
    processes = []
    for i in range(n_peers):
        proc = start_peer_process(
            f"peer-{i}",
            base_peer_port + i,
            base_api_port + i,
            base_prom_port + i,
            otlp,
        )
        processes.append(proc)
        print(
            f"  Started peer-{i}  tcp:{base_peer_port + i}"
            f"  api:{base_api_port + i}"
            f"  prom:{base_prom_port + i}"
        )

    # 3. Wait for all peers to be ready via /ready endpoint
    print(f"\n  Waiting for {n_peers} peers...")
    time.sleep(1.0)
    for i in range(n_peers):
        print(f"    peer-{i} ...", end="", flush=True)
        ok = wait_for_peer_ready(base_api_port + i, timeout=25.0)
        if not ok:
            for p in processes:
                try:
                    out, err = p.communicate(timeout=1)
                    if err:
                        print(f"  [peer-{i} stderr] {err.decode()[:800]}")
                except Exception:
                    pass
                p.terminate()
            return {}

        print(" ready" if ok else " TIMEOUT")
        if not ok:
            for p in processes:
                p.terminate()
            return {}

    # 4. Mesh all peers
    print(f"\n  Meshing {n_peers} peers...")
    mesh_peers(n_peers, base_peer_port, base_api_port)
    print("  Mesh complete.\n")

    # 5. Verify each peer knows all others
    for i in range(n_peers):
        result = api_get(base_api_port + i, "/peers")
        known = result.get("peers", []) if result else []
        print(f"  peer-{i} knows: {known}")

    # 6. Launch worker threads
    workers = []
    threads = []
    for i in range(n_peers):
        target_ids = [f"peer-{j}" for j in range(n_peers) if j != i]
        w = BenchmarkWorker(
            sender_id=f"peer-{i}",
            api_port=base_api_port + i,
            target_ids=target_ids,
            rate=rate,
            duration=duration,
            payload_size=payload_size,
        )
        workers.append(w)
        threads.append(threading.Thread(target=w.run, daemon=True))

    print(f"\n  Running load for {duration}s...\n")
    start_ts = time.time()
    for t in threads:
        t.start()

    # 7. Progress bar
    while time.time() - start_ts < duration:
        elapsed = time.time() - start_ts
        filled = int(40 * elapsed / duration)
        bar = "#" * filled + "-" * (40 - filled)
        sent_so_far = sum(w.sent for w in workers)
        err_so_far = sum(w.errors for w in workers)
        rate_so_far = sent_so_far / max(elapsed, 1)
        print(
            f"\r  [{bar}] {elapsed:.1f}s  "
            f"sent={sent_so_far}  errors={err_so_far}  "
            f"rate={rate_so_far:.1f}msg/s",
            end="",
            flush=True,
        )
        time.sleep(0.25)

    for t in threads:
        t.join()
    print()

    # 8. Aggregate
    all_latencies: list[float] = []
    total_sent = total_errors = 0
    for w in workers:
        all_latencies.extend(w.latencies)
        total_sent += w.sent
        total_errors += w.errors

    result: dict = {
        "n_peers": n_peers,
        "rate": rate,
        "duration": duration,
        "payload_size": payload_size,
        "total_sent": total_sent,
        "total_errors": total_errors,
    }
    if all_latencies:
        lat = sorted(all_latencies)
        n = len(lat)
        result.update(
            {
                "mean_ms": round(statistics.mean(lat), 3),
                "p50_ms": round(lat[int(n * 0.50)], 3),
                "p95_ms": round(lat[int(n * 0.95)], 3),
                "p99_ms": round(lat[min(int(n * 0.99), n - 1)], 3),
                "throughput_mps": round(total_sent / duration, 2),
            }
        )

    # 9. Per-peer table
    print(
        f"\n  {'Peer':<10} {'Sent':>6} {'Errors':>7} "
        f"{'Mean ms':>9} {'p50':>8} {'p95':>8} {'p99':>8} {'msg/s':>7}"
    )
    print(f"  {'-' * 70}")
    for i, w in enumerate(workers):
        s = w.stats()
        print(
            f"  peer-{i:<5} {s['sent']:>6} {s['errors']:>7} "
            f"{s['mean']:>9} {s['p50']:>8} {s['p95']:>8} {s['p99']:>8} "
            f"{s['throughput']:>7}"
        )

    if all_latencies:
        print(
            f"\n  Overall - sent={total_sent}  errors={total_errors}  "
            f"mean={result.get('mean_ms')}ms  "
            f"p95={result.get('p95_ms')}ms  "
            f"throughput={result.get('throughput_mps')}msg/s"
        )

    # 10. Tear down
    print("\n  Stopping peers...")
    for proc in processes:
        proc.terminate()
    time.sleep(0.5)
    for proc in processes:
        try:
            proc.kill()
        except Exception:
            pass

    return result


# ------------------------------------------------------------------ #
#  Sweep + summary                                                     #
# ------------------------------------------------------------------ #


def print_summary_table(results: list[dict]):
    print(f"\n{'=' * 75}")
    print("  SWEEP SUMMARY")
    print(f"{'=' * 75}")
    print(
        f"  {'Peers':>6} {'Sent':>8} {'Errors':>7} {'Mean ms':>9} "
        f"{'p50':>8} {'p95':>8} {'p99':>8} {'msg/s':>8}"
    )
    print(f"  {'-' * 73}")
    for r in results:
        if not r:
            continue
        print(
            f"  {r['n_peers']:>6} {r['total_sent']:>8} "
            f"{r['total_errors']:>7} "
            f"{r.get('mean_ms', 0):>9} {r.get('p50_ms', 0):>8} "
            f"{r.get('p95_ms', 0):>8} {r.get('p99_ms', 0):>8} "
            f"{r.get('throughput_mps', 0):>8}"
        )
    print()


def save_results(results: list[dict], path: str):
    with open(path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"  Results saved to {path}")


# ------------------------------------------------------------------ #
#  Entry point                                                         #
# ------------------------------------------------------------------ #


def main():
    parser = argparse.ArgumentParser(description="P2P Chat Benchmark")
    parser.add_argument("--peers", type=int, default=3)
    parser.add_argument("--rate", type=float, default=5.0)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--payload-size", type=int, default=32)
    parser.add_argument("--sweep", type=str, default=None, help="e.g. 2,4,8")
    parser.add_argument("--base-port", type=int, default=BASE_PEER_PORT)
    parser.add_argument("--base-api", type=int, default=BASE_API_PORT)
    parser.add_argument("--base-prom", type=int, default=BASE_PROM_PORT)
    parser.add_argument("--otlp", type=str, default=OTLP_ENDPOINT)
    parser.add_argument("--output", type=str, default="benchmark_results.json")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))

    kwargs = dict(
        rate=args.rate,
        duration=args.duration,
        payload_size=args.payload_size,
        base_peer_port=args.base_port,
        base_api_port=args.base_api,
        base_prom_port=args.base_prom,
        otlp=args.otlp,
    )

    if args.sweep:
        counts = [int(x.strip()) for x in args.sweep.split(",")]
        results = []
        for n in counts:
            r = run_benchmark(n_peers=n, **kwargs)
            results.append(r)
            time.sleep(2.0)
        print_summary_table(results)
        save_results(results, args.output)
    else:
        r = run_benchmark(n_peers=args.peers, **kwargs)
        save_results([r], args.output)


if __name__ == "__main__":
    main()
