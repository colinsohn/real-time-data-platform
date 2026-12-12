"""Pipeline observability collector, Prometheus exposition exporter, and loopback HTTP server.

Exposes per-partition consumer lag, event-time watermark skew (straggler detection),
dead-letter ratio, SQL data-quality pass/block counters, and health SLA evaluation
over GET /healthz, GET /diagnostics, and GET /metrics.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any, Dict, List, Optional, Tuple

from .pipeline import StreamingPipeline


@dataclass(frozen=True)
class ObservabilityThresholds:
    """SLA thresholds governing degraded health transitions on /healthz."""

    max_consumer_total_lag: int = 500
    max_watermark_skew_ms: int = 300_000
    max_dlq_ratio: float = 0.25
    max_dq_blocked_batches: int = 0


@dataclass(frozen=True)
class ObservabilitySnapshot:
    """Coherent point-in-time diagnostic snapshot of a StreamingPipeline instance."""

    collected_at_utc: str
    sql_engine: str
    consumer_group: str
    num_partitions: int
    raw_topic_watermarks: Dict[int, int]
    raw_topic_total_records: int
    consumer_lag_by_partition: Dict[int, int]
    consumer_total_lag: int
    max_partition_lag: int
    lag_skew_ratio: float
    partition_watermarks_ms: Dict[int, int]
    min_aligned_watermark_ms: int
    max_partition_watermark_ms: int
    watermark_skew_ms: int
    late_events_total: int
    dlq_total_records: int
    dlq_ratio: float
    warehouse_unique_events: int
    warehouse_total_amount_cents: int
    dq_batches_passed: int
    dq_batches_blocked: int
    rate_limiter_metrics: Optional[Dict[str, Any]]
    health_status: str
    degraded_reasons: Tuple[str, ...]

    def to_dict(self) -> Dict[str, Any]:
        payload = asdict(self)
        payload["degraded_reasons"] = list(self.degraded_reasons)
        return payload


def _prom_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class PipelineObservabilityCollector:
    """Collects consumer lag, watermark skew, DQ audit counts, and SLA health from StreamingPipeline."""

    def __init__(
        self,
        pipeline: StreamingPipeline,
        thresholds: Optional[ObservabilityThresholds] = None,
    ) -> None:
        self.pipeline = pipeline
        self.thresholds = thresholds or ObservabilityThresholds()

    def collect(self) -> ObservabilitySnapshot:
        diag = self.pipeline.diagnostics()
        lag_by_part: Dict[int, int] = {
            int(p): int(v) for p, v in diag["consumer_lag_by_partition"].items()
        }
        total_lag = int(diag["consumer_total_lag"])
        max_lag = max(lag_by_part.values()) if lag_by_part else 0
        avg_lag = (total_lag / len(lag_by_part)) if lag_by_part else 0.0
        lag_skew_ratio = round((max_lag / avg_lag) if avg_lag > 0.0 else 0.0, 4)

        part_watermarks: Dict[int, int] = {}
        min_wm = 0
        max_wm = 0
        wm_skew = 0
        late_total = 0
        if self.pipeline.watermark_tracker is not None:
            part_watermarks = {
                int(p): int(w)
                for p, w in self.pipeline.watermark_tracker.partition_watermarks().items()
            }
            late_total = int(self.pipeline.watermark_tracker.late_events_count)
            if part_watermarks:
                min_wm = min(part_watermarks.values())
                max_wm = max(part_watermarks.values())
                wm_skew = max(0, max_wm - min_wm)

        raw_total = int(diag["raw_topic_total_records"])
        dlq_total = int(diag["dlq_total_records"])
        dlq_ratio = round(dlq_total / max(1, raw_total + dlq_total), 6)

        dq_entries = self.pipeline.warehouse.fetch_dq_audit_log()
        dq_passed = sum(1 for row in dq_entries if row.get("passed"))
        dq_blocked = sum(1 for row in dq_entries if row.get("blocked_promotion"))

        limiter_metrics = (
            self.pipeline.rate_limiter.metrics()
            if self.pipeline.rate_limiter is not None
            else None
        )

        reasons: List[str] = []
        if total_lag > self.thresholds.max_consumer_total_lag:
            reasons.append(
                f"consumer_total_lag={total_lag} exceeds threshold={self.thresholds.max_consumer_total_lag}"
            )
        if wm_skew > self.thresholds.max_watermark_skew_ms:
            reasons.append(
                f"watermark_skew_ms={wm_skew} exceeds threshold={self.thresholds.max_watermark_skew_ms}"
            )
        if dlq_ratio > self.thresholds.max_dlq_ratio:
            reasons.append(
                f"dlq_ratio={dlq_ratio} exceeds threshold={self.thresholds.max_dlq_ratio}"
            )
        if dq_blocked > self.thresholds.max_dq_blocked_batches:
            reasons.append(
                f"dq_batches_blocked={dq_blocked} exceeds threshold={self.thresholds.max_dq_blocked_batches}"
            )

        health_status = "ok" if not reasons else "degraded"

        return ObservabilitySnapshot(
            collected_at_utc=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            sql_engine=str(diag["sql_engine"]),
            consumer_group=str(diag["consumer_group"]),
            num_partitions=int(diag["num_partitions"]),
            raw_topic_watermarks={
                int(p): int(v) for p, v in diag["raw_topic_watermarks"].items()
            },
            raw_topic_total_records=raw_total,
            consumer_lag_by_partition=lag_by_part,
            consumer_total_lag=total_lag,
            max_partition_lag=max_lag,
            lag_skew_ratio=lag_skew_ratio,
            partition_watermarks_ms=part_watermarks,
            min_aligned_watermark_ms=min_wm,
            max_partition_watermark_ms=max_wm,
            watermark_skew_ms=wm_skew,
            late_events_total=late_total,
            dlq_total_records=dlq_total,
            dlq_ratio=dlq_ratio,
            warehouse_unique_events=int(diag["warehouse_unique_events"]),
            warehouse_total_amount_cents=int(diag["warehouse_total_amount_cents"]),
            dq_batches_passed=dq_passed,
            dq_batches_blocked=dq_blocked,
            rate_limiter_metrics=limiter_metrics,
            health_status=health_status,
            degraded_reasons=tuple(reasons),
        )


def render_prometheus_metrics(snapshot: ObservabilitySnapshot) -> str:
    """Render an ObservabilitySnapshot in Prometheus text exposition format (0.0.4)."""
    cg = _prom_escape(snapshot.consumer_group)
    eng = _prom_escape(snapshot.sql_engine)
    lines: List[str] = [
        "# HELP rt_pipeline_health_status Overall pipeline SLA health (1=ok, 0=degraded).",
        "# TYPE rt_pipeline_health_status gauge",
        f'rt_pipeline_health_status{{consumer_group="{cg}",sql_engine="{eng}"}} {1 if snapshot.health_status == "ok" else 0}',
        "# HELP rt_pipeline_raw_records_total Total validated records produced to events.raw.v1.",
        "# TYPE rt_pipeline_raw_records_total counter",
        f'rt_pipeline_raw_records_total{{consumer_group="{cg}"}} {snapshot.raw_topic_total_records}',
        "# HELP rt_pipeline_consumer_lag_records Uncommitted consumer lag per Kafka partition.",
        "# TYPE rt_pipeline_consumer_lag_records gauge",
    ]
    for part in sorted(snapshot.consumer_lag_by_partition):
        lines.append(
            f'rt_pipeline_consumer_lag_records{{consumer_group="{cg}",partition="{part}"}} '
            f"{snapshot.consumer_lag_by_partition[part]}"
        )
    lines.extend(
        [
            "# HELP rt_pipeline_consumer_lag_total Total uncommitted consumer lag across all partitions.",
            "# TYPE rt_pipeline_consumer_lag_total gauge",
            f'rt_pipeline_consumer_lag_total{{consumer_group="{cg}"}} {snapshot.consumer_total_lag}',
            "# HELP rt_pipeline_watermark_ms Current event-time watermark per partition in epoch milliseconds.",
            "# TYPE rt_pipeline_watermark_ms gauge",
        ]
    )
    for part in sorted(snapshot.partition_watermarks_ms):
        lines.append(
            f'rt_pipeline_watermark_ms{{consumer_group="{cg}",partition="{part}"}} '
            f"{snapshot.partition_watermarks_ms[part]}"
        )
    lines.extend(
        [
            "# HELP rt_pipeline_watermark_skew_ms Spread between fastest and slowest partition watermarks in ms.",
            "# TYPE rt_pipeline_watermark_skew_ms gauge",
            f'rt_pipeline_watermark_skew_ms{{consumer_group="{cg}"}} {snapshot.watermark_skew_ms}',
            "# HELP rt_pipeline_late_events_total Total events routed to DLQ for arriving behind partition watermark.",
            "# TYPE rt_pipeline_late_events_total counter",
            f'rt_pipeline_late_events_total{{consumer_group="{cg}"}} {snapshot.late_events_total}',
            "# HELP rt_pipeline_dlq_records_total Total records written to events.dlq.v1.",
            "# TYPE rt_pipeline_dlq_records_total counter",
            f'rt_pipeline_dlq_records_total{{consumer_group="{cg}"}} {snapshot.dlq_total_records}',
            "# HELP rt_pipeline_dlq_ratio Ratio of dead-letter records to total raw + DLQ records.",
            "# TYPE rt_pipeline_dlq_ratio gauge",
            f'rt_pipeline_dlq_ratio{{consumer_group="{cg}"}} {snapshot.dlq_ratio}',
            "# HELP rt_pipeline_warehouse_events_total Deduplicated unique events committed to SQL warehouse.",
            "# TYPE rt_pipeline_warehouse_events_total counter",
            f'rt_pipeline_warehouse_events_total{{sql_engine="{eng}"}} {snapshot.warehouse_unique_events}',
            "# HELP rt_pipeline_warehouse_amount_cents_total Conserved financial volume in cents committed to SQL warehouse.",
            "# TYPE rt_pipeline_warehouse_amount_cents_total counter",
            f'rt_pipeline_warehouse_amount_cents_total{{sql_engine="{eng}"}} {snapshot.warehouse_total_amount_cents}',
            "# HELP rt_pipeline_dq_batches_total Count of SQL staging batches evaluated by DataQualityGate.",
            "# TYPE rt_pipeline_dq_batches_total counter",
            f'rt_pipeline_dq_batches_total{{outcome="passed"}} {snapshot.dq_batches_passed}',
            f'rt_pipeline_dq_batches_total{{outcome="blocked"}} {snapshot.dq_batches_blocked}',
        ]
    )
    return "\n".join(lines) + "\n"


class ObservabilityHttpServer:
    """Loopback-only HTTP server serving /healthz, /diagnostics, and Prometheus /metrics."""

    def __init__(
        self,
        collector: PipelineObservabilityCollector,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        if host not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError("ObservabilityHttpServer is restricted to loopback addresses")
        self.collector = collector
        self._lock = threading.Lock()
        self._server = self._build_server(host, port)
        self._thread: Optional[threading.Thread] = None

    def _build_server(self, host: str, port: int) -> ThreadingHTTPServer:
        collector = self.collector
        lock = self._lock

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _send(self, status: int, content_type: str, body: bytes) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                try:
                    path = self.path.split("?", 1)[0]
                    if path == "/healthz":
                        with lock:
                            snap = collector.collect()
                        status = 200 if snap.health_status == "ok" else 503
                        body = json.dumps(
                            {
                                "status": snap.health_status,
                                "degraded_reasons": list(snap.degraded_reasons),
                                "consumer_total_lag": snap.consumer_total_lag,
                                "watermark_skew_ms": snap.watermark_skew_ms,
                                "dq_batches_blocked": snap.dq_batches_blocked,
                                "collected_at_utc": snap.collected_at_utc,
                            },
                            indent=2,
                        ).encode("utf-8")
                        self._send(status, "application/json; charset=utf-8", body)
                        return

                    if path == "/diagnostics":
                        with lock:
                            snap = collector.collect()
                        body = json.dumps(snap.to_dict(), indent=2).encode("utf-8")
                        self._send(200, "application/json; charset=utf-8", body)
                        return

                    if path == "/metrics":
                        with lock:
                            snap = collector.collect()
                        body = render_prometheus_metrics(snap).encode("utf-8")
                        self._send(200, "text/plain; version=0.0.4; charset=utf-8", body)
                        return

                    body = json.dumps({"error": "not_found", "path": path}).encode("utf-8")
                    self._send(404, "application/json; charset=utf-8", body)
                except Exception:
                    body = json.dumps({"error": "internal_error"}).encode("utf-8")
                    self._send(500, "application/json; charset=utf-8", body)

        return ThreadingHTTPServer((host, port), _Handler)

    @property
    def host(self) -> str:
        return str(self._server.server_address[0])

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.05},
            name="rt-observability-http",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None

    def __enter__(self) -> "ObservabilityHttpServer":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()
