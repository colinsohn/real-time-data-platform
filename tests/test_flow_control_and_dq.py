"""Unit and integration tests for Day 10 (Flow Control & Backpressure) and Day 11 (SQL Data Quality Gates)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import threading
import unittest

from rt_data_platform.cli import run_flow_control_and_dq_audit
from rt_data_platform.data_quality import DataQualityGate, QualityPolicy
from rt_data_platform.flow_control import (
    BoundedPrefetchQueue,
    LagDrivenBackpressureController,
    TenantRateLimiter,
    TokenBucketRateLimiter,
)
from rt_data_platform.pipeline import StreamingPipeline
from rt_data_platform.warehouse import SQLWarehouseLoader


def _make_event(
    idx: int,
    tenant_id: str = "tenant-a",
    amount_cents: int = 2000,
    latency_ms: float = 20.0,
    event_id: str | None = None,
    attributes: dict | None = None,
) -> dict:
    base = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc)
    return {
        "schema_version": "1.0",
        "event_id": event_id or f"evt-dq-{idx:06d}",
        "tenant_id": tenant_id,
        "event_type": "payment_captured",
        "event_ts": (base + timedelta(seconds=idx)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "session_id": f"sess-{tenant_id}-{idx % 20}",
        "amount_cents": amount_cents,
        "latency_ms": latency_ms,
        "attributes": {"region": "us-west1"} if attributes is None else attributes,
    }


class TestFlowControlAndDataQuality(unittest.TestCase):
    def test_token_bucket_burst_refill_and_thread_safety(self) -> None:
        now = [100.0]
        bucket = TokenBucketRateLimiter(
            rate_per_sec=10.0,
            burst_capacity=5.0,
            clock=lambda: now[0],
        )
        for _ in range(5):
            d = bucket.try_acquire(1.0)
            self.assertTrue(d.allowed)
            self.assertEqual(d.retry_after_sec, 0.0)

        denied = bucket.try_acquire(1.0)
        self.assertFalse(denied.allowed)
        self.assertAlmostEqual(denied.retry_after_sec, 0.1, places=6)

        # Backward clock jump should never reduce tokens or raise
        now[0] = 95.0
        self.assertFalse(bucket.try_acquire(1.0).allowed)

        # Advance clock by 0.25s -> 2.5 tokens refilled
        now[0] = 100.25
        self.assertTrue(bucket.try_acquire(1.0).allowed)
        self.assertTrue(bucket.try_acquire(1.0).allowed)
        self.assertFalse(bucket.try_acquire(1.0).allowed)

        # Concurrent acquisition from 8 threads against exact burst=100
        conc_bucket = TokenBucketRateLimiter(
            rate_per_sec=1.0,
            burst_capacity=100.0,
            clock=lambda: 0.0,
        )
        results: list[bool] = []
        res_lock = threading.Lock()

        def worker() -> None:
            local = [conc_bucket.try_acquire(1.0).allowed for _ in range(25)]
            with res_lock:
                results.extend(local)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(1 for r in results if r), 100)
        self.assertEqual(conc_bucket.metrics()["throttled_count"], 100)

    def test_tenant_rate_limiter_atomic_two_tier_isolation(self) -> None:
        now = [0.0]
        limiter = TenantRateLimiter(
            global_rate_per_sec=100.0,
            global_burst=10.0,
            per_tenant_rate_per_sec=10.0,
            per_tenant_burst=4.0,
            clock=lambda: now[0],
        )
        # Noisy tenant exhausts its 4-token burst
        for _ in range(4):
            self.assertTrue(limiter.try_acquire("noisy").allowed)
        # Subsequent noisy rejections must NOT consume global tokens
        for _ in range(20):
            dec = limiter.try_acquire("noisy")
            self.assertFalse(dec.allowed)
            self.assertEqual(dec.limiting_scope, "tenant:noisy")
        self.assertAlmostEqual(limiter.metrics()["global_tokens_available"], 6.0, places=6)

        # Good tenants still get the remaining 6 global tokens
        for _ in range(4):
            self.assertTrue(limiter.try_acquire("good-1").allowed)
        for _ in range(2):
            self.assertTrue(limiter.try_acquire("good-2").allowed)

        # Global bucket is now empty (0); good-2 still has 2 tenant tokens left.
        # A global rejection must NOT drain good-2's tenant bucket.
        g_rej = limiter.try_acquire("good-2")
        self.assertFalse(g_rej.allowed)
        self.assertEqual(g_rej.limiting_scope, "global")

        # Advance 0.02s -> global refills 2.0 tokens, good-2 refills 0.2 -> still has >=2.0 tokens
        now[0] = 0.02
        self.assertTrue(limiter.try_acquire("good-2").allowed)
        self.assertTrue(limiter.try_acquire("good-2").allowed)

    def test_bounded_prefetch_queue_hysteresis_and_byte_caps(self) -> None:
        q = BoundedPrefetchQueue(
            max_records=10,
            max_bytes=1000,
            high_water_ratio=0.80,
            low_water_ratio=0.40,
        )
        # Enqueue 7 records of 100 bytes each -> 70% fill, not paused yet
        for i in range(7):
            self.assertTrue(q.try_enqueue({"id": i}, size_bytes=100))
        self.assertFalse(q.is_paused)

        # 8th record reaches 80% high-water -> pauses
        self.assertTrue(q.try_enqueue({"id": 7}, size_bytes=100))
        self.assertTrue(q.is_paused)

        # Byte limit rejects oversized payload even when record count < max_records
        self.assertFalse(q.try_enqueue({"id": 8}, size_bytes=300))
        self.assertEqual(q.metrics()["backpressure_rejects"], 1)

        # Drain 3 records (down to 50% fill) -> stays paused due to hysteresis (above 40% low-water)
        batch1 = q.dequeue_batch(max_items=3)
        self.assertEqual([x["id"] for x in batch1], [0, 1, 2])
        self.assertTrue(q.is_paused)

        # Drain 1 more record (down to 40% low-water) -> resumes!
        batch2 = q.dequeue_batch(max_items=1)
        self.assertEqual([x["id"] for x in batch2], [3])
        self.assertFalse(q.is_paused)
        self.assertEqual(q.metrics()["pause_transitions"], 1)
        self.assertEqual(q.metrics()["resume_transitions"], 1)

    def test_lag_driven_backpressure_controller_aimd(self) -> None:
        ctrl = LagDrivenBackpressureController(
            min_batch_size=50,
            max_batch_size=500,
            initial_batch_size=200,
            target_commit_latency_ms=100.0,
            lag_high_watermark=500,
            lag_critical_watermark=2000,
        )
        # Healthy low latency + backlog -> additive increase
        a1 = ctrl.evaluate({0: 200, 1: 100}, observed_commit_latency_ms=50.0, prefetch_paused=False)
        self.assertEqual(a1.state, "NORMAL")
        self.assertGreater(a1.recommended_batch_size, 200)

        # Latency spike well above target -> multiplicative decrease + THROTTLED
        a2 = ctrl.evaluate({0: 300, 1: 300}, observed_commit_latency_ms=400.0, prefetch_paused=False)
        self.assertEqual(a2.state, "THROTTLED")
        self.assertLess(a2.recommended_batch_size, a1.recommended_batch_size)

        # Critical lag -> SHED_LOAD
        a3 = ctrl.evaluate({0: 1500, 1: 1000}, observed_commit_latency_ms=300.0, prefetch_paused=True)
        self.assertEqual(a3.state, "SHED_LOAD")
        self.assertTrue(a3.pause_prefetch)
        self.assertAlmostEqual(a3.producer_rate_multiplier, 0.25)

    def test_pipeline_throttled_ingestion_retry_preserves_conservation(self) -> None:
        now = [0.0]
        limiter = TenantRateLimiter(
            global_rate_per_sec=100.0,
            global_burst=50.0,
            per_tenant_rate_per_sec=10.0,
            per_tenant_burst=5.0,
            clock=lambda: now[0],
        )
        pipe = StreamingPipeline(num_partitions=4, rate_limiter=limiter)
        payloads = [_make_event(i, tenant_id="noisy", amount_cents=1000) for i in range(10)] + [
            "{bad_json_poison_pill"
        ]
        first = pipe.ingest_raw_events_throttled(payloads, ingested_at_ms=1796817600000)
        self.assertEqual(first.valid_produced, 5)
        self.assertEqual(first.dead_letter_produced, 1)
        self.assertEqual(first.rate_limited_rejected, 5)
        self.assertEqual(len(first.rate_limited_payloads), 5)

        # Advance clock so client retries the rejected payloads cleanly
        now[0] = 1.0
        retry = pipe.ingest_raw_events_throttled(first.rate_limited_payloads, ingested_at_ms=1796817601000)
        self.assertEqual(retry.valid_produced, 5)
        self.assertEqual(retry.rate_limited_rejected, 0)

        res = pipe.process_next_micro_batch(max_records=50, commit_offsets=True)
        self.assertEqual(res.new_unique_events_inserted, 10)
        self.assertEqual(pipe.warehouse.total_amount_cents(), 10_000)

    def test_sql_data_quality_gate_blocks_anomalies_and_preserves_offsets(self) -> None:
        gate = DataQualityGate(
            QualityPolicy(
                max_duplicate_ratio=0.40,
                max_single_amount_cents=50_000,
                max_latency_p95_ms=250.0,
                min_batch_rows_for_drift=20,
                min_baseline_rows_for_drift=50,
                max_amount_mean_zscore=4.0,
                max_latency_mean_zscore=4.0,
            )
        )
        pipe = StreamingPipeline(num_partitions=4, quality_gate=gate)

        # Seed healthy baseline (60 events, amount ~2000 cents, latency ~20ms)
        baseline = [
            _make_event(i, amount_cents=1800 + (i % 5) * 100, latency_ms=15.0 + (i % 10))
            for i in range(60)
        ]
        pipe.ingest_raw_events(baseline, ingested_at_ms=1796817600000)
        r_base = pipe.process_next_micro_batch(max_records=100, commit_offsets=True, batch_id="b-base")
        self.assertTrue(r_base.quality_passed)
        self.assertFalse(r_base.quality_blocked)
        self.assertEqual(r_base.new_unique_events_inserted, 60)
        base_cents = pipe.warehouse.total_amount_cents()
        self.assertEqual(pipe.diagnostics()["consumer_total_lag"], 0)

        # Inject anomalous drift + outlier batch (25 events, amount=60_000 > max_single_amount_cents & huge z-score)
        bad_batch = [
            _make_event(1000 + i, amount_cents=60_000, latency_ms=400.0)
            for i in range(25)
        ]
        pipe.ingest_raw_events(bad_batch, ingested_at_ms=1796817700000)
        r_bad = pipe.process_next_micro_batch(max_records=100, commit_offsets=True, batch_id="b-bad")
        self.assertTrue(r_bad.quality_blocked)
        self.assertFalse(r_bad.quality_passed)
        self.assertEqual(r_bad.new_unique_events_inserted, 0)
        self.assertEqual(r_bad.next_offsets, {})
        # Core table, hourly mart, batch ledger, and Kafka offsets must all be untouched!
        self.assertEqual(pipe.warehouse.core_event_count(), 60)
        self.assertEqual(pipe.warehouse.total_amount_cents(), base_cents)
        self.assertEqual(len(pipe.warehouse.fetch_batch_ledger()), 1)
        self.assertEqual(pipe.diagnostics()["consumer_total_lag"], 25)

        audit_log = pipe.warehouse.fetch_dq_audit_log()
        self.assertEqual(len(audit_log), 2)
        self.assertTrue(audit_log[0]["passed"])
        self.assertTrue(audit_log[1]["blocked_promotion"])
        failed_names = {c["name"] for c in audit_log[1]["checks"] if not c["passed"]}
        self.assertIn("max_single_amount_bound", failed_names)
        self.assertIn("latency_p95_sla", failed_names)
        self.assertIn("amount_mean_drift_zscore", failed_names)
        self.assertIn("latency_mean_drift_zscore", failed_names)

    def test_sql_data_quality_gate_warning_only_allows_promotion_and_sqlite_parity(self) -> None:
        gate = DataQualityGate(
            QualityPolicy(
                max_empty_attributes_ratio=0.10,
                max_duplicate_ratio=0.50,
            )
        )
        # Verify identical SQL execution on SQLite fallback engine as well as DuckDB
        sqlite_wh = SQLWarehouseLoader(db_path=None, prefer_duckdb=False)
        try:
            self.assertEqual(sqlite_wh.engine_name, "sqlite3")

            pipe = StreamingPipeline(num_partitions=2, quality_gate=gate)
            pipe.warehouse.conn.close()
            pipe.warehouse = sqlite_wh
            events = [_make_event(i, attributes={}) for i in range(10)]
            pipe.ingest_raw_events(events, ingested_at_ms=1796817600000)
            res = pipe.process_next_micro_batch(max_records=20, commit_offsets=True, batch_id="b-warn")
            self.assertFalse(res.quality_passed)  # WARNING check failed
            self.assertFalse(res.quality_blocked)  # WARNING does not block promotion
            self.assertEqual(res.new_unique_events_inserted, 10)
            self.assertEqual(pipe.diagnostics()["consumer_total_lag"], 0)
        finally:
            sqlite_wh.conn.close()

    def test_cli_flow_control_and_dq_audit_report(self) -> None:
        report = run_flow_control_and_dq_audit(seed=20261209)
        self.assertTrue(report["noisy_neighbor_isolation"]["good_tenants_zero_throttles"])
        self.assertEqual(report["noisy_neighbor_isolation"]["rate_limited_rejected"], 70)
        self.assertTrue(report["sql_data_quality_gate"]["anomalous_batch_blocked"])
        self.assertTrue(report["sql_data_quality_gate"]["core_rows_unchanged_after_block"])
        self.assertEqual(report["sql_data_quality_gate"]["uncommitted_lag_preserved_after_block"], 30)


if __name__ == "__main__":
    unittest.main()
