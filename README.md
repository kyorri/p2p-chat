# p2p-chat

A peer-to-peer chat application with OpenTelemetry tracing, Prometheus metrics,
and a Grafana dashboard.

---

## Requirements

- Python 3.11+
- Docker + Docker Compose (for the observability stack)

---

## Environment setup

```bash
cd p2p-chat
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

---

## Observability stack

Start Prometheus, Grafana, Jaeger, and the OTel Collector with Docker Compose:

```bash
cd infra
docker compose up -d
```

| Service         | URL                     | Credentials   |
|-----------------|-------------------------|---------------|
| Grafana         | http://localhost:3000   | admin / admin |
| Jaeger          | http://localhost:16686  | —             |
| Prometheus      | http://localhost:9090   | —             |
| OTel Collector  | http://localhost:8888   | —             |

The *P2P Chat — performance* Grafana dashboard is provisioned automatically.

To stop the stack:

```bash
docker compose down
```

---

## Running the benchmark

The benchmark spawns peers automatically, meshes them, runs the load, and tears
everything down. Here are some ways you can benchmark:

```bash
# Single run — 4 peers, 5 messages/s per peer, 30 s
python bench/benchmark.py --peers 4 --rate 5 --duration 30

# Sweep across multiple peer counts
python bench/benchmark.py --sweep 2,4,8 --rate 5 --duration 20
```

Results are saved to `benchmark_results.json` by default. Override with `--output`:

```bash
python bench/benchmark.py --sweep 2,4,8 --output results/my_run.json
```

Full options:

| Flag             | Default                | Description                        |
|------------------|------------------------|------------------------------------|
| `--peers`        | 3                      | Number of peers                    |
| `--rate`         | 5.0                    | Messages per second per peer       |
| `--duration`     | 30.0                   | Test duration in seconds           |
| `--payload-size` | 32                     | Message payload size in bytes      |
| `--sweep`        | —                      | Comma-separated peer counts        |
| `--base-port`    | 7100                   | Base TCP port for peers            |
| `--base-api`     | 8100                   | Base HTTP control API port         |
| `--base-prom`    | 9500                   | Base Prometheus metrics port       |
| `--otlp`         | http://localhost:4317  | OTel Collector endpoint            |
| `--output`       | benchmark_results.json | Results output path                |

---

## Running peers manually (interactive chat)

```bash
# Terminal 1 — start the first peer
python -m p2p --id alice --port 7100 --prom-port 9464 --api-port 8100

# Terminal 2 — start a second peer and connect to the first
python -m p2p --id bob --port 7101 --prom-port 9465 --api-port 8101 \
              --connect 127.0.0.1 7100
```

Available CLI commands once a peer is running:

```
/peers                        — list known peers
/msg <peer_id> <text>         — send a message to a specific peer
/broadcast <text>             — send to all known peers
/add <peer_id> <host> <port>  — manually register a peer
/announce <host> <port>       — announce yourself to a peer
/quit                         — exit
```

Full peer options:

| Flag          | Default              | Description                        |
|---------------|----------------------|------------------------------------|
| `--id`        | required             | Unique peer identifier             |
| `--port`      | required             | TCP listen port                    |
| `--host`      | 127.0.0.1            | Bind address                       |
| `--prom-port` | 9464                 | Prometheus metrics port            |
| `--api-port`  | 0 (disabled)         | HTTP control API port              |
| `--otlp`      | http://localhost:4317| OTel Collector endpoint            |
| `--connect`   | —                    | Bootstrap peer: `<host> <port>`    |
| `--no-cli`    | false                | Run in server-only mode (no stdin) |

---

## Observability

### Grafana
Open http://localhost:3000 while a benchmark is running. The dashboard shows:

- Message throughput (sent/received per second, per peer)
- Send latency (p50 / p95 / p99 and heatmap)
- Bytes in/out per second
- Active peer count
- Cumulative messages sent

### Jaeger
Open http://localhost:16686, select service `p2p-chat`, and click **Find Traces**.
Each trace spans a full `chat.send` → `chat.receive` round trip across peers,
with attributes: `peer.id`, `target.id`, `message.length`, `send.latency_ms`.

### OTel Collector live log
Watch spans and metrics arrive in real time:

```bash
docker logs -f infra-otel-collector-1
```