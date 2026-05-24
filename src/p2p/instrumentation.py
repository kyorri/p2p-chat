"""
instrumentation.py
------------------
OpenTelemetry setup for the P2P chat peer.
"""

from opentelemetry import trace, metrics
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import start_http_server


_propagator = TraceContextTextMapPropagator()


def setup_telemetry(
    peer_id: str,
    prometheus_port: int = 9464,
    otlp_endpoint: str = "http://localhost:4317",
):
    resource = Resource.create(
        {
            "service.name": "p2p-chat",
            "peer.id": peer_id,
        }
    )

    # ── Tracing ──────────────────────────────────────────────────────── #
    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True),
            schedule_delay_millis=2000,  # flush every 2 s (was 5 s default)
        )
    )
    trace.set_tracer_provider(tracer_provider)

    # ── Metrics ──────────────────────────────────────────────────────── #
    prom_reader = PrometheusMetricReader()

    otlp_reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(endpoint=otlp_endpoint, insecure=True),
        export_interval_millis=2000,  # was 5000
    )

    meter_provider = MeterProvider(
        resource=resource,
        metric_readers=[prom_reader, otlp_reader],
    )
    metrics.set_meter_provider(meter_provider)

    start_http_server(prometheus_port)
    print(f"[{peer_id}] Prometheus metrics on :{prometheus_port}/metrics")
    print(f"[{peer_id}] Sending traces/metrics to {otlp_endpoint}")

    return trace.get_tracer("p2p-chat"), metrics.get_meter("p2p-chat")


def build_metrics(meter):
    """
    NOTE on naming: do NOT set unit="1" on counters - the OTel Prometheus
    exporter appends the unit to the metric name, turning
    p2p_messages_sent_total into p2p_messages_sent_1_total which breaks
    all Grafana queries. Only set units on metrics where the unit adds
    real meaning (ms, bytes).
    """
    return {
        "messages_sent": meter.create_counter(
            name="p2p_messages_sent_total",
            description="Total chat messages sent",
        ),
        "messages_received": meter.create_counter(
            name="p2p_messages_received_total",
            description="Total chat messages received",
        ),
        "send_latency_ms": meter.create_histogram(
            name="p2p_send_latency_ms",
            description="Time (ms) to deliver a message to a peer",
            unit="ms",
        ),
        "bytes_sent": meter.create_counter(
            name="p2p_bytes_sent_total",
            description="Total bytes sent",
            unit="By",
        ),
        "bytes_received": meter.create_counter(
            name="p2p_bytes_received_total",
            description="Total bytes received",
            unit="By",
        ),
        "send_errors": meter.create_counter(
            name="p2p_send_errors_total",
            description="Total failed send attempts",
        ),
        "peer_count": meter.create_up_down_counter(
            name="p2p_peer_count",
            description="Number of currently known peers",
        ),
    }


def inject_trace_context(msg: dict) -> dict:
    carrier = {}
    _propagator.inject(carrier)
    if carrier:
        msg["_trace_ctx"] = carrier
    return msg


def extract_trace_context(msg: dict):
    return _propagator.extract(msg.get("_trace_ctx", {}))
