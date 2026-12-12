"""Unit and integration tests for Day 15 (SCD Type 2 temporal enrichment)
and Day 16 (pipeline observability, watermark skew, and Prometheus/HTTP endpoints)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import unittest
import urllib.error
import urllib.request

from rt_data_platform.cli import run_scd2_and_observability_audit
from rt_data_platform.data_quality import DataQualityGate, QualityPolicy
from rt_data_platform.observability import (
    ObservabilityHttpServer,
    ObservabilityThresholds,
    PipelineObservabilityCollector,
    render_prometheus_metrics,
)
from rt_data_platform.pipeline import StreamingPipeline
from rt_data_platform.scd2 import CustomerTierSCD2Store
from rt_data_platform.warehouse import BigQueryCompiler, HAS_DUCKDB, SQLWarehouseLoader


def _make_event(event_id: str, tenant_id: str, ts_ms: int, amount_cents: int = 10_000) -> dict:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return {
        "schema_version": "1.0",
        "event_id": event_id,
        "tenant_id": tenant_id,
        "event_type": "payment_captured",
        "event_ts": dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "session_id": f"sess-{event_id}",
        "amount_cents": amount_cents,
        "latency_ms": 25.0,
        "attributes": {"source": "checkout"},
    }


class TestSCD2TemporalEnrichment(unittest.TestCase):
    def _run_scd2_suite(self, prefer_duckdb: bool) -> None:
        pipeline = StreamingPipeline(num_partitions=4, max_out_of_orderness_ms=60_000)
        if not prefer_duckdb:
            pipeline.warehouse = SQLWarehouseLoader(db_path=None, prefer_duckdb=False)
        scd2 = CustomerTierSCD2Store(pipeline.warehouse)

        t0 = 1_797_000_000_000
        v1 = scd2.upsert_tier_change("tenant-a", "free", t0, discount_bps=0, region="us-west1")
        v2 = scd2.upsert_tier_change("tenant-a", "growth", t0 + 10_000, discount_bps=1000, region="us-west1")
        v3 = scd2.upsert_tier_change("tenant-a", "enterprise", t0 + 20_000, discount_bps=2500, region="us-east1")
        self.assertEqual((v1.version_seq, v2.version_seq, v3.version_seq), (1, 2, 3))

        # Idempotent exact replay and unchanged-attribute no-op
        v3_replay = scd2.upsert_tier_change("tenant-a", "enterprise", t0 + 20_000, discount_bps=2500, region="us-east1")
        self.assertEqual(v3_replay.surrogate_key, v3.surrogate_key)
        v3_noop = scd2.upsert_tier_change("tenant-a", "enterprise", t0 + 25_000, discount_bps=2500, region="us-east1")
        self.assertEqual(v3_noop.surrogate_key, v3.surrogate_key)

        # Backdated / overlapping effective timestamp must fail closed
        with self.assertRaises(ValueError):
            scd2.upsert_tier_change("tenant-a", "strategic", t0 + 15_000, discount_bps=3000)
        with self.assertRaises(ValueError):
            scd2.upsert_tier_change("tenant-a", "invalid-tier", t0 + 30_000)
        with self.assertRaises(ValueError):
            scd2.upsert_tier_change("tenant-a", "strategic", t0 + 30_000, discount_bps=10_001)

        inv = scd2.verify_interval_invariants()
        self.assertTrue(inv.valid, inv.violations)
        self.assertEqual(inv.tenants_checked, 1)
        self.assertEqual(inv.total_versions, 3)

        # Test exact half-open [valid_from, valid_to) boundaries + pre-onboarding event
        events = [
            _make_event("e-pre", "tenant-a", t0 - 1, 10_000),
            _make_event("e-v1-start", "tenant-a", t0, 10_000),
            _make_event("e-v1-end", "tenant-a", t0 + 9_999, 10_000),
            _make_event("e-v2-start", "tenant-a", t0 + 10_000, 10_000),
            _make_event("e-v2-end", "tenant-a", t0 + 19_999, 10_000),
            _make_event("e-v3-start", "tenant-a", t0 + 20_000, 10_000),
        ]
        pipeline.ingest_raw_events(events, ingested_at_ms=t0 + 30_000)
        res = pipeline.process_next_micro_batch(max_records=50, commit_offsets=True)
        self.assertEqual(res.new_unique_events_inserted, 6)

        enriched = {ev.event_id: ev for ev in scd2.enrich_core_events()}
        self.assertEqual(len(enriched), 6)

        self.assertEqual(enriched["e-pre"].tier, "unknown")
        self.assertFalse(enriched["e-pre"].matched_point_in_time)
        self.assertEqual(enriched["e-pre"].net_amount_cents, 10_000)

        self.assertEqual(enriched["e-v1-start"].tier, "free")
        self.assertEqual(enriched["e-v1-end"].tier, "free")
        self.assertEqual(enriched["e-v1-end"].net_amount_cents, 10_000)

        self.assertEqual(enriched["e-v2-start"].tier, "growth")
        self.assertEqual(enriched["e-v2-end"].tier, "growth")
        self.assertEqual(enriched["e-v2-end"].net_amount_cents, 9_000)

        self.assertEqual(enriched["e-v3-start"].tier, "enterprise")
        self.assertEqual(enriched["e-v3-start"].net_amount_cents, 7_500)
        self.assertEqual(enriched["e-v3-start"].region, "us-east1")

        # Point-in-time net revenue = 10k + 10k + 10k + 9k + 9k + 7.5k = 55,500
        # Naive current-state join applies 25% discount to all 6 events = 45,000 -> 10,500 cents leakage avoided!
        leakage = scd2.detect_future_leakage_delta()
        self.assertEqual(leakage["point_in_time_net_cents"], 55_500)
        self.assertEqual(leakage["naive_current_net_cents"], 45_000)
        self.assertEqual(leakage["prevented_net_revenue_distortion_cents"], 10_500)
        self.assertEqual(leakage["naive_current_join_tier_mismatches"], 5)

        mart = {row["tier"]: row for row in scd2.compute_tier_revenue_mart()}
        self.assertEqual(sum(r["gross_amount_cents"] for r in mart.values()), 60_000)
        self.assertEqual(sum(r["net_amount_cents"] for r in mart.values()), 55_500)

        # Corrupt dimension manually to verify fail-closed fan-out detection
        pipeline.warehouse.conn.execute(
            """
            INSERT INTO dim_tenant_tier_scd2 (
                surrogate_key, tenant_id, tier, discount_bps, region,
                valid_from_ms, valid_to_ms, is_current, version_seq
            ) VALUES ('tenant-a:corrupt', 'tenant-a', 'strategic', 5000, 'global', ?, NULL, 1, 99)
            """,
            (t0,),
        )
        if not pipeline.warehouse.use_duckdb:
            pipeline.warehouse.conn.commit()
        self.assertFalse(scd2.verify_interval_invariants().valid)
        with self.assertRaises(RuntimeError):
            scd2.enrich_core_events()

    def test_scd2_sqlite_engine(self) -> None:
        self._run_scd2_suite(prefer_duckdb=False)

    @unittest.skipUnless(HAS_DUCKDB, "DuckDB not installed")
    def test_scd2_duckdb_engine(self) -> None:
        self._run_scd2_suite(prefer_duckdb=True)

    def test_bigquery_scd2_sql_compiler(self) -> None:
        compiler = BigQueryCompiler("proj-prod", "telemetry")
        sql = compiler.compile_scd2_point_in_time_enrichment()
        self.assertIn("CREATE TABLE IF NOT EXISTS `proj-prod.telemetry.dim_tenant_tier_scd2`", sql)
        self.assertIn("e.event_ts_ms >= d.valid_from_ms", sql)
        self.assertIn("d.valid_to_ms IS NULL OR e.event_ts_ms < d.valid_to_ms", sql)


class TestPipelineObservabilityEndpoints(unittest.TestCase):
    def test_non_loopback_bind_rejected(self) -> None:
        pipeline = StreamingPipeline(num_partitions=4)
        collector = PipelineObservabilityCollector(pipeline)
        with self.assertRaises(ValueError):
            ObservabilityHttpServer(collector, host="0.0.0.0", port=0)

    def test_healthz_diagnostics_metrics_and_degraded_transition(self) -> None:
        dq_gate = DataQualityGate(
            QualityPolicy(
                max_latency_p95_ms=200.0,
                max_single_amount_cents=50_000,
                min_batch_rows_for_drift=100,
            )
        )
        pipeline = StreamingPipeline(
            num_partitions=4,
            max_out_of_orderness_ms=30_000,
            quality_gate=dq_gate,
        )
        base_ts = datetime(2026, 12, 11, 10, 0, 0, tzinfo=timezone.utc)
        base_ms = int(base_ts.timestamp() * 1000)

        # Ingest healthy events across multiple tenants & process cleanly
        healthy = [
            _make_event(f"h-{i}", f"tenant-{i % 4}", base_ms + i * 1000, 1_500)
            for i in range(8)
        ]
        pipeline.ingest_raw_events(healthy, ingested_at_ms=base_ms + 10_000)
        res = pipeline.process_next_micro_batch(max_records=20, commit_offsets=True)
        self.assertTrue(res.quality_passed)

        collector = PipelineObservabilityCollector(
            pipeline,
            thresholds=ObservabilityThresholds(
                max_consumer_total_lag=5,
                max_watermark_skew_ms=60_000,
                max_dlq_ratio=0.5,
                max_dq_blocked_batches=0,
            ),
        )

        with ObservabilityHttpServer(collector, host="127.0.0.1", port=0) as srv:
            # 1. Healthy /healthz -> 200 OK
            with urllib.request.urlopen(f"{srv.base_url}/healthz", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("Cache-Control"), "no-store")
                self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["consumer_total_lag"], 0)

            # 2. /diagnostics JSON matches snapshot
            with urllib.request.urlopen(f"{srv.base_url}/diagnostics", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                diag = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(diag["warehouse_unique_events"], 8)
                self.assertEqual(diag["dq_batches_passed"], 1)
                self.assertEqual(diag["dq_batches_blocked"], 0)

            # 3. /metrics Prometheus exposition format
            with urllib.request.urlopen(f"{srv.base_url}/metrics", timeout=3.0) as resp:
                self.assertEqual(resp.status, 200)
                self.assertIn("text/plain", resp.headers.get("Content-Type", ""))
                prom = resp.read().decode("utf-8")
                self.assertIn("# TYPE rt_pipeline_watermark_skew_ms gauge", prom)
                self.assertIn("rt_pipeline_warehouse_events_total", prom)
                self.assertIn('rt_pipeline_dq_batches_total{outcome="passed"} 1', prom)

            # 4. Unknown path -> 404
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(f"{srv.base_url}/does-not-exist", timeout=3.0)
            self.assertEqual(ctx.exception.code, 404)
            ctx.exception.close()

            # 5. Introduce large watermark skew + uncommitted lag -> /healthz degrades to 503
            skewed = [
                _make_event("skew-fast", "tenant-0", base_ms + 300_000, 1_500),
            ]
            pipeline.ingest_raw_events(skewed, ingested_at_ms=base_ms + 301_000)
            pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)

            uncommitted_burst = [
                _make_event(f"lag-{i}", "tenant-1", base_ms + 302_000 + i * 100, 1_500)
                for i in range(10)
            ]
            pipeline.ingest_raw_events(uncommitted_burst, ingested_at_ms=base_ms + 305_000)

            with self.assertRaises(urllib.error.HTTPError) as degraded_ctx:
                urllib.request.urlopen(f"{srv.base_url}/healthz", timeout=3.0)
            self.assertEqual(degraded_ctx.exception.code, 503)
            degraded_body = json.loads(degraded_ctx.exception.read().decode("utf-8"))
            degraded_ctx.exception.close()
            self.assertEqual(degraded_body["status"], "degraded")
            self.assertGreater(degraded_body["watermark_skew_ms"], 60_000)
            self.assertEqual(degraded_body["consumer_total_lag"], 10)
            self.assertGreaterEqual(len(degraded_body["degraded_reasons"]), 2)

            snap = collector.collect()
            rendered = render_prometheus_metrics(snap)
            self.assertIn(f"rt_pipeline_watermark_skew_ms{{consumer_group=\"{pipeline.consumer_group}\"}} {snap.watermark_skew_ms}", rendered)

    def test_end_to_end_scd2_and_observability_audit(self) -> None:
        report = run_scd2_and_observability_audit(seed=20261211)
        self.assertTrue(report["scd2_enrichment"]["exact_1_to_1_conservation"])
        self.assertTrue(report["scd2_enrichment"]["pre_onboarding_isolated_as_unknown"])
        self.assertEqual(report["scd2_enrichment"]["late_backfill_matched_historical_tier"], "free")
        self.assertGreater(
            report["scd2_enrichment"]["leakage_audit"]["prevented_net_revenue_distortion_cents"],
            0,
        )
        self.assertGreater(report["observability"]["prometheus_metric_lines"], 10)
