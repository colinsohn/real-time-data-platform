"""Unit and integration test suite for real-time-data-platform."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from benchmark import run_benchmark as run_watermarked_benchmark
from cmd_demo import run_demo as run_watermarked_demo
from rt_data_platform.cli import run_benchmark
from rt_data_platform.contract import (
    FieldSpec,
    SchemaDefinition,
    SchemaRegistry,
    validate_raw_event,
)
from rt_data_platform.kafka_log import PartitionedTopicLog, kafka_murmur2, partition_for_key
from rt_data_platform.pipeline import StreamingPipeline


class TestRealTimeDataPlatform(unittest.TestCase):
    def test_valid_event_canonicalization_and_utc_normalization(self) -> None:
        raw = {
            "schema_version": "1.0",
            "event_id": "evt-100",
            "tenant_id": "tenant-alpha",
            "event_type": "payment_captured",
            "event_ts": "2026-11-25T18:30:00-08:00",
            "session_id": "sess-01",
            "amount_cents": 2599,
            "latency_ms": 14.25,
            "attributes": {"plan": "pro", "attempt": 1},
        }
        event, dlq = validate_raw_event(raw, ingested_at_ms=1795651200000)
        self.assertIsNone(dlq)
        assert event is not None
        self.assertEqual(event.event_id, "evt-100")
        self.assertEqual(event.event_ts, "2026-11-26T02:30:00.000Z")
        self.assertEqual(event.event_date, "2026-11-26")
        self.assertEqual(event.event_hour_utc, 2)
        self.assertEqual(event.amount_cents, 2599)

    def test_invalid_events_route_to_structured_dead_letter_records(self) -> None:
        cases = [
            ("{bad json", "MALFORMED_JSON"),
            (
                {
                    "schema_version": "2.0",
                    "event_id": "e1",
                    "tenant_id": "t1",
                    "event_type": "api_request",
                    "event_ts": "2026-11-26T00:00:00Z",
                    "session_id": "s1",
                },
                "UNSUPPORTED_SCHEMA_VERSION",
            ),
            (
                {
                    "schema_version": "1.0",
                    "event_id": "",
                    "tenant_id": "t1",
                    "event_type": "api_request",
                    "event_ts": "2026-11-26T00:00:00Z",
                    "session_id": "s1",
                },
                "MISSING_REQUIRED_FIELD",
            ),
            (
                {
                    "schema_version": "1.0",
                    "event_id": "e1",
                    "tenant_id": "t1",
                    "event_type": "not_an_event",
                    "event_ts": "2026-11-26T00:00:00Z",
                    "session_id": "s1",
                },
                "INVALID_EVENT_TYPE",
            ),
            (
                {
                    "schema_version": "1.0",
                    "event_id": "e1",
                    "tenant_id": "t1",
                    "event_type": "api_request",
                    "event_ts": "2026-11-26T00:00:00",  # missing timezone offset
                    "session_id": "s1",
                },
                "INVALID_TIMESTAMP",
            ),
            (
                {
                    "schema_version": "1.0",
                    "event_id": "e1",
                    "tenant_id": "t1",
                    "event_type": "payment_captured",
                    "event_ts": "2026-11-26T00:00:00Z",
                    "session_id": "s1",
                    "amount_cents": -5,
                },
                "INVALID_AMOUNT_CENTS",
            ),
        ]
        for payload, expected_code in cases:
            ev, dlq = validate_raw_event(payload, ingested_at_ms=1795651200000)
            self.assertIsNone(ev)
            assert dlq is not None
            self.assertEqual(dlq.reason_code, expected_code)

    def test_kafka_murmur2_partitioner_determinism(self) -> None:
        # Known Kafka murmur2 test vector consistency
        h1 = kafka_murmur2(b"tenant-alpha")
        h2 = kafka_murmur2(b"tenant-alpha")
        self.assertEqual(h1, h2)
        p = partition_for_key("tenant-alpha", 8)
        self.assertTrue(0 <= p < 8)
        for _ in range(25):
            self.assertEqual(partition_for_key("tenant-alpha", 8), p)

    def test_disk_backed_topic_log_persistence_and_crc32_corruption_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            log = PartitionedTopicLog("events.raw.v1", num_partitions=4, storage_dir=tmp_path)
            rec = log.produce("tenant-1", {"event_id": "e1", "v": 42}, timestamp_ms=1000)
            self.assertTrue(rec.verify_crc())
            log.commit_offsets("cg-1", {rec.partition: 1})

            # Reload from disk and verify offset and record integrity
            reloaded = PartitionedTopicLog("events.raw.v1", num_partitions=4, storage_dir=tmp_path)
            self.assertEqual(reloaded.committed_offset("cg-1", rec.partition), 1)
            self.assertEqual(reloaded.poll_uncommitted("cg-1"), [])
            self.assertEqual(len(reloaded.poll_uncommitted("cg-2")), 1)

            # Corrupt the JSONL file on disk and assert CRC32 check catches it
            part_file = tmp_path / f"events.raw.v1-p{rec.partition:02d}.jsonl"
            data = json.loads(part_file.read_text(encoding="utf-8").strip())
            data["value"]["v"] = 999
            part_file.write_text(json.dumps(data) + "\n", encoding="utf-8")

            with self.assertRaises(ValueError):
                PartitionedTopicLog("events.raw.v1", num_partitions=4, storage_dir=tmp_path)

    def test_end_to_end_deduplication_and_crash_before_offset_commit_recovery(self) -> None:
        pipeline = StreamingPipeline(num_partitions=4)
        e1 = {
            "schema_version": "1.0",
            "event_id": "evt-unique-1",
            "tenant_id": "tenant-a",
            "event_type": "payment_captured",
            "event_ts": "2026-11-26T03:15:00Z",
            "session_id": "sess-1",
            "amount_cents": 1500,
            "latency_ms": 10.0,
        }
        e2 = {
            "schema_version": "1.0",
            "event_id": "evt-unique-2",
            "tenant_id": "tenant-a",
            "event_type": "payment_captured",
            "event_ts": "2026-11-26T03:45:00Z",
            "session_id": "sess-2",
            "amount_cents": 2500,
            "latency_ms": 20.0,
        }
        # Ingest e1 twice (intra-batch duplicate), e2 once, and 1 malformed record
        summary = pipeline.ingest_raw_events([e1, e1, e2, "{invalid_json"])
        self.assertEqual(summary.valid_produced, 3)
        self.assertEqual(summary.dead_letter_produced, 1)

        # Simulate crash after warehouse write but before Kafka offset commit
        b1 = pipeline.process_next_micro_batch(max_records=10, commit_offsets=False)
        self.assertEqual(b1.records_received, 3)
        self.assertEqual(b1.new_unique_events_inserted, 2)
        self.assertEqual(b1.duplicates_dropped, 1)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 3)

        # Re-run micro-batch after recovery: all 3 records are re-polled, 0 inserted, offsets committed
        b2 = pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)
        self.assertEqual(b2.records_received, 3)
        self.assertEqual(b2.new_unique_events_inserted, 0)
        self.assertEqual(b2.duplicates_dropped, 3)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 0)
        self.assertEqual(pipeline.warehouse.total_amount_cents(), 4000)

        mart = pipeline.warehouse.fetch_hourly_mart()
        self.assertEqual(len(mart), 1)
        self.assertEqual(mart[0]["event_count"], 2)
        self.assertEqual(mart[0]["distinct_sessions"], 2)
        self.assertEqual(mart[0]["total_amount_cents"], 4000)
        self.assertAlmostEqual(mart[0]["avg_latency_ms"], 15.0)

    def test_bigquery_ddl_and_idempotent_merge_compiler(self) -> None:
        pipeline = StreamingPipeline(
            num_partitions=4,
            gcp_project="colin-portfolio-gcp",
            bq_dataset="streaming_prod",
        )
        ddl = pipeline.bq_compiler.compile_core_ddl()
        merge_sql = pipeline.bq_compiler.compile_idempotent_merge()
        self.assertIn("PARTITION BY event_date", ddl)
        self.assertIn("CLUSTER BY tenant_id, event_type", ddl)
        self.assertIn("require_partition_filter = TRUE", ddl)
        self.assertIn("MERGE INTO `colin-portfolio-gcp.streaming_prod.core_telemetry_events`", merge_sql)
        self.assertIn("ROW_NUMBER() OVER (", merge_sql)

    def test_benchmark_runner_invariants(self) -> None:
        report = run_benchmark(
            num_unique_events=1000,
            num_partitions=4,
            duplicate_rate=0.15,
            invalid_rate=0.05,
            batch_size=250,
            seed=42,
        )
        self.assertTrue(report["verification"]["amount_conservation_verified"])
        self.assertEqual(report["verification"]["warehouse_unique_events"], 1000)
        self.assertEqual(report["verification"]["duplicates_dropped"], 150)
        self.assertEqual(report["verification"]["dead_letter_produced"], 50)
        self.assertEqual(report["verification"]["consumer_total_lag"], 0)

    def test_watermarked_stream_processor_and_duckdb_warehouse_sink(self) -> None:
        demo = run_watermarked_demo()
        self.assertTrue(demo["warehouse_reconciliation"]["conservation_verified"])
        self.assertEqual(demo["processor_stats"]["accepted_unique"], 5)
        self.assertEqual(demo["processor_stats"]["duplicates_dropped"], 1)
        self.assertEqual(demo["processor_stats"]["late_events_dlq"], 1)
        self.assertEqual(demo["processor_stats"]["invalid_events_dlq"], 1)
        self.assertEqual(demo["warehouse_reconciliation"]["net_volume_cents"], 72_500)

        bench_report = run_watermarked_benchmark(num_events=2_000, batch_size=500)
        self.assertTrue(bench_report["warehouse_reconciliation"]["conservation_verified"])
        self.assertGreater(bench_report["throughput"]["end_to_end_events_per_second"], 1000.0)

    def test_schema_evolution_registry_and_dlq_replay_metadata(self) -> None:
        registry = SchemaRegistry()
        self.assertEqual(registry.versions(), ("1.0", "1.1"))

        # Valid v1.1 event with optional 'region' attribute
        raw_v11 = {
            "schema_version": "1.1",
            "event_id": "evt-v11-1",
            "tenant_id": "tenant-alpha",
            "event_type": "api_request",
            "event_ts": "2026-11-26T12:00:00Z",
            "session_id": "sess-v11",
            "region": "us-west1",
        }
        ev, dlq = validate_raw_event(raw_v11, ingested_at_ms=1795651200000)
        self.assertIsNone(dlq)
        assert ev is not None
        self.assertEqual(ev.schema_version, "1.1")
        self.assertEqual(json.loads(ev.attributes_json)["region"], "us-west1")

        # Breaking v2.0 candidate adding required field without default must fail BACKWARD & FULL checks
        breaking_v2 = SchemaDefinition(
            version="2.0",
            fields=(
                FieldSpec("event_id", "string", required=True),
                FieldSpec("tenant_id", "string", required=True),
                FieldSpec("event_type", "string", required=True),
                FieldSpec("event_ts", "timestamp", required=True),
                FieldSpec("session_id", "string", required=True),
                FieldSpec("mandatory_new_field", "string", required=True, has_default=False),
            ),
        )
        ok, errors = registry.check_compatibility(breaking_v2, mode="BACKWARD")
        self.assertFalse(ok)
        self.assertTrue(any("mandatory_new_field" in e for e in errors))
        with self.assertRaises(ValueError):
            registry.register(breaking_v2, compatibility="FULL")

        # DLQ record carries deterministic quarantine_id and replay_eligible flag
        _, dlq_fixable = validate_raw_event(
            {
                "schema_version": "1.0",
                "event_id": "e1",
                "tenant_id": "t1",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T00:00:00Z",
                "session_id": "s1",
                "amount_cents": -10,
            },
            ingested_at_ms=1795651200000,
        )
        assert dlq_fixable is not None
        self.assertTrue(dlq_fixable.quarantine_id.startswith("dlq-"))
        self.assertTrue(dlq_fixable.replay_eligible)

    def test_event_time_watermarking_and_bounded_out_of_orderness_side_output(self) -> None:
        # Configure 60-second (60,000 ms) max out-of-orderness tolerance on 1 partition
        pipeline = StreamingPipeline(num_partitions=1, max_out_of_orderness_ms=60_000)
        events = [
            {
                "schema_version": "1.0",
                "event_id": "evt-wm-1",
                "tenant_id": "tenant-wm",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T10:05:00Z",  # advances max_event_ts to 10:05, watermark to 10:04
                "session_id": "sess-wm-1",
                "amount_cents": 1000,
            },
            {
                "schema_version": "1.0",
                "event_id": "evt-wm-2",
                "tenant_id": "tenant-wm",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T10:04:15Z",  # out-of-order by 45s (<= 60s bound) -> accepted!
                "session_id": "sess-wm-2",
                "amount_cents": 2000,
            },
            {
                "schema_version": "1.0",
                "event_id": "evt-wm-3",
                "tenant_id": "tenant-wm",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T10:02:30Z",  # late by 150s (> 60s bound, < 10:04 watermark) -> routed to DLQ!
                "session_id": "sess-wm-3",
                "amount_cents": 9999,
            },
        ]
        summary = pipeline.ingest_raw_events(events)
        self.assertEqual(summary.valid_produced, 3)

        batch_res = pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)
        self.assertEqual(batch_res.records_received, 2)
        self.assertEqual(batch_res.new_unique_events_inserted, 2)
        self.assertEqual(batch_res.late_events_dropped, 1)
        self.assertEqual(pipeline.warehouse.total_amount_cents(), 3000)
        self.assertEqual(pipeline.diagnostics()["dlq_total_records"], 1)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 0)

    def test_two_phase_checkpoint_manifest_and_idempotent_batch_ledger(self) -> None:
        pipeline = StreamingPipeline(num_partitions=2)
        events = [
            {
                "schema_version": "1.0",
                "event_id": "evt-led-1",
                "tenant_id": "tenant-1",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T11:00:00Z",
                "session_id": "sess-1",
                "amount_cents": 3200,
            },
            {
                "schema_version": "1.0",
                "event_id": "evt-led-2",
                "tenant_id": "tenant-2",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T11:01:00Z",
                "session_id": "sess-2",
                "amount_cents": 1800,
            },
        ]
        pipeline.ingest_raw_events(events)

        # Phase 1: commit warehouse micro-batch under explicit batch_id without committing Kafka offsets
        res1 = pipeline.process_next_micro_batch(
            max_records=10, commit_offsets=False, batch_id="batch-checkpoint-001"
        )
        self.assertFalse(res1.already_committed)
        self.assertEqual(len(res1.batch_sha256), 64)
        self.assertEqual(res1.new_unique_events_inserted, 2)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 2)

        # Replay with the exact same batch_id and records -> short-circuits via batch_commit_ledger
        res_replay = pipeline.process_next_micro_batch(
            max_records=10, commit_offsets=False, batch_id="batch-checkpoint-001"
        )
        self.assertTrue(res_replay.already_committed)
        self.assertEqual(res_replay.batch_sha256, res1.batch_sha256)
        self.assertEqual(res_replay.new_unique_events_inserted, 0)

        # Conflicting payload under the same batch_id must raise a SHA-256 ledger conflict
        with self.assertRaises(ValueError):
            pipeline.warehouse.load_micro_batch(
                batch_id="batch-checkpoint-001", records=[]
            )

        # Phase 2 recovery: reconcile committed offsets directly from SQL batch_commit_ledger
        reconciled = pipeline.recover_offsets_from_ledger()
        self.assertEqual(reconciled, res1.next_offsets)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 0)
        ledger_entries = pipeline.warehouse.fetch_batch_ledger()
        self.assertEqual(len(ledger_entries), 1)
        self.assertEqual(ledger_entries[0]["batch_id"], "batch-checkpoint-001")

    def test_tumbling_and_sliding_window_sql_aggregations_parity(self) -> None:
        pipeline = StreamingPipeline(num_partitions=2)
        events = [
            {
                "schema_version": "1.0",
                "event_id": "evt-win-1",
                "tenant_id": "tenant-win",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T12:00:10Z",
                "session_id": "s1",
                "amount_cents": 1000,
                "latency_ms": 10.0,
            },
            {
                "schema_version": "1.0",
                "event_id": "evt-win-2",
                "tenant_id": "tenant-win",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T12:00:50Z",
                "session_id": "s2",
                "amount_cents": 1500,
                "latency_ms": 20.0,
            },
            {
                "schema_version": "1.0",
                "event_id": "evt-win-3",
                "tenant_id": "tenant-win",
                "event_type": "payment_captured",
                "event_ts": "2026-11-26T12:02:05Z",
                "session_id": "s1",
                "amount_cents": 2500,
                "latency_ms": 30.0,
            },
        ]
        pipeline.ingest_raw_events(events)
        pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)

        # 1. Disjoint tumbling windows (1-min = 60s, 5-min = 300s, 1-hour = 3600s) must conserve total events and cents
        for win_sec in (60, 300, 3600):
            tumbling = pipeline.warehouse.compute_window_aggregations(window_size_sec=win_sec)
            self.assertEqual(sum(w["event_count"] for w in tumbling), 3)
            self.assertEqual(sum(w["total_amount_cents"] for w in tumbling), 5000)

        # 2. Sliding windows (window=300s, slide=60s -> overlap factor 5x -> each event belongs to 5 windows)
        sliding = pipeline.warehouse.compute_window_aggregations(
            window_size_sec=300, slide_size_sec=60
        )
        self.assertEqual(sum(w["event_count"] for w in sliding), 3 * 5)
        self.assertEqual(sum(w["total_amount_cents"] for w in sliding), 5000 * 5)

    def test_inactivity_session_windowization_and_out_of_order_bridge_merging(self) -> None:
        from rt_data_platform.pipeline import InactivitySessionWindowizer

        # 30-second (30,000 ms) inactivity gap
        sessionizer = InactivitySessionWindowizer(inactivity_gap_ms=30_000)

        # Event 1 at t=100,000 ms
        sessionizer.observe("e1", "tenant-a", "user-sess-1", 100_000, 500)
        # Event 2 at t=150,000 ms (gap = 50,000 ms > 30,000 ms -> splits into 2 separate session windows!)
        windows_before = sessionizer.observe("e2", "tenant-a", "user-sess-1", 150_000, 700)
        self.assertEqual(len(windows_before), 2)
        self.assertEqual(windows_before[0].total_amount_cents, 500)
        self.assertEqual(windows_before[1].total_amount_cents, 700)

        # Out-of-order bridge event arrives at t=125,000 ms (within 25s of e1 and 25s of e2 <= 30s gap)
        # Must dynamically coalesce both split intervals into 1 unified session window [100_000, 150_000]!
        windows_after = sessionizer.observe("e_bridge", "tenant-a", "user-sess-1", 125_000, 300)
        self.assertEqual(len(windows_after), 1)
        self.assertEqual(windows_after[0].start_ts_ms, 100_000)
        self.assertEqual(windows_after[0].end_ts_ms, 150_000)
        self.assertEqual(windows_after[0].event_count, 3)
        self.assertEqual(windows_after[0].total_amount_cents, 1500)

        # Duplicate replay of e_bridge must be idempotent
        windows_dup = sessionizer.observe("e_bridge", "tenant-a", "user-sess-1", 125_000, 300)
        self.assertEqual(len(windows_dup), 1)
        self.assertEqual(windows_dup[0].total_amount_cents, 1500)

    def test_bigquery_partition_pruned_merge_optimizer(self) -> None:
        from rt_data_platform.warehouse import BigQueryCompiler

        compiler = BigQueryCompiler("proj-prod", "telemetry_ds")
        sql = compiler.compile_idempotent_merge(
            staging_table="stg_telemetry_events",
            partition_dates=["2026-11-27", "2026-11-26", "2026-11-26"],
        )
        self.assertIn(
            "AND target.event_date IN (DATE '2026-11-26', DATE '2026-11-27')",
            sql,
        )
        savings = compiler.estimate_partition_pruning_savings(
            total_table_partitions=365,
            touched_partition_dates=["2026-11-26", "2026-11-27"],
            avg_partition_bytes=100_000_000,
        )
        self.assertEqual(savings["scanned_partitions"], 2)
        self.assertGreater(savings["bytes_reduction_ratio"], 0.99)

    def test_columnar_parquet_micro_batch_sink_and_sha256_corruption_detection(self) -> None:
        pipeline = StreamingPipeline(num_partitions=4)
        events = [
            {
                "schema_version": "1.0",
                "event_id": f"evt-pq-{i:03d}",
                "tenant_id": f"tenant-{i % 4:02d}",
                "event_type": "payment_captured",
                "event_ts": f"2026-12-05T08:{i % 60:02d}:00Z",
                "session_id": f"sess-{i % 10:02d}",
                "amount_cents": 1000 + i * 25,
                "latency_ms": 12.5,
                "attributes": {"region": "us-west1"},
            }
            for i in range(60)
        ]
        pipeline.ingest_raw_events(events)
        pipeline.process_next_micro_batch(max_records=100, commit_offsets=True, batch_id="pq-b1")
        expected_cents = sum(1000 + i * 25 for i in range(60))

        with tempfile.TemporaryDirectory() as tmp:
            pq_path = Path(tmp) / "batch_pq_b1.parquet"
            manifest = pipeline.warehouse.export_parquet_micro_batch(
                output_path=pq_path,
                compression="ZSTD",
                batch_id="pq-b1",
            )
            self.assertEqual(manifest["row_count"], 60)
            self.assertEqual(manifest["total_amount_cents"], expected_cents)
            self.assertGreater(manifest["compression_ratio_vs_ndjson"], 1.5)
            self.assertEqual(len(manifest["parquet_sha256"]), 64)

            verified = pipeline.warehouse.verify_parquet_manifest(Path(manifest["manifest_path"]))
            self.assertTrue(verified["verified"])
            self.assertEqual(verified["total_amount_cents"], expected_cents)

            # Tamper with a single byte of the Parquet file -> SHA-256 verification must fail closed
            raw_bytes = bytearray(pq_path.read_bytes())
            raw_bytes[0] ^= 0xFF
            pq_path.write_bytes(bytes(raw_bytes))
            with self.assertRaises(ValueError):
                pipeline.warehouse.verify_parquet_manifest(Path(manifest["manifest_path"]))

            # Unsupported compression codec must be rejected
            with self.assertRaises(ValueError):
                pipeline.warehouse.export_parquet_micro_batch(
                    output_path=Path(tmp) / "bad.parquet",
                    compression="INVALID_CODEC",
                )

    def test_dead_letter_repair_replay_preserves_raw_offsets_and_deduplicates(self) -> None:
        pipeline = StreamingPipeline(num_partitions=1, max_out_of_orderness_ms=60_000)
        pipeline.ingest_raw_events(
            [
                {
                    "schema_version": "1.0",
                    "event_id": "evt-on-time",
                    "tenant_id": "t1",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T12:10:00Z",
                    "session_id": "s1",
                    "amount_cents": 2000,
                },
                {
                    "schema_version": "1.0",
                    "event_id": "evt-late-dlq",
                    "tenant_id": "t1",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T12:04:00Z",  # > 60s behind watermark -> DLQ
                    "session_id": "s2",
                    "amount_cents": 3500,
                },
                {
                    "schema_version": "1.0",
                    "event_id": "evt-naive-ts",
                    "tenant_id": "t1",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T12:09:30",  # missing TZ -> INVALID_TIMESTAMP
                    "session_id": "s3",
                    "amount_cents": 1500,
                },
                "{unparseable_json_payload",
            ]
        )
        pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)
        self.assertEqual(pipeline.warehouse.core_event_count(), 1)
        self.assertEqual(pipeline.warehouse.total_amount_cents(), 2000)
        self.assertEqual(pipeline.diagnostics()["dlq_total_records"], 3)

        # Produce a fresh unconsumed raw event BEFORE running DLQ replay to verify raw offsets are never skipped
        pipeline.ingest_raw_events(
            [
                {
                    "schema_version": "1.0",
                    "event_id": "evt-pending-raw",
                    "tenant_id": "t1",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T12:11:00Z",
                    "session_id": "s4",
                    "amount_cents": 4000,
                }
            ]
        )
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 1)

        # Replay repairable DLQ entries (late + naive-ts); unparseable JSON must be safely skipped
        replay = pipeline.replay_dead_letters(
            assume_utc_for_naive_ts=True,
            allow_late_backfill=True,
        )
        self.assertEqual(replay.dlq_records_inspected, 3)
        self.assertEqual(replay.repaired_and_replayed, 2)
        self.assertEqual(replay.unrepairable_skipped, 1)
        self.assertEqual(replay.warehouse_inserted, 2)
        self.assertEqual(replay.duplicates_dropped, 0)
        # Pending raw event must STILL be waiting (unskipped) in raw_topic!
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 1)
        # Re-running replay_dead_letters finds 0 uncommitted DLQ records
        replay_again = pipeline.replay_dead_letters(assume_utc_for_naive_ts=True)
        self.assertEqual(replay_again.dlq_records_inspected, 0)

        # Process the pending raw event -> all 4 unique events conserved (2000+3500+1500+4000 = 11000)
        pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)
        self.assertEqual(pipeline.diagnostics()["consumer_total_lag"], 0)
        self.assertEqual(pipeline.warehouse.core_event_count(), 4)
        self.assertEqual(pipeline.warehouse.total_amount_cents(), 11000)

    def test_disk_backed_chaos_crash_recovery_and_parquet_audit(self) -> None:
        from rt_data_platform.cli import run_parquet_and_chaos_audit

        report = run_parquet_and_chaos_audit(
            num_unique_events=400,
            num_partitions=4,
            batch_size=100,
            seed=20261205,
        )
        self.assertTrue(report["chaos_recovery"]["conservation_verified"])
        self.assertEqual(report["chaos_recovery"]["observed_unique_events"], 400)
        self.assertEqual(report["chaos_recovery"]["consumer_total_lag"], 0)
        self.assertGreater(report["chaos_recovery"]["injected_before_offset_commit_crashes"], 0)
        self.assertEqual(report["chaos_recovery"]["subprocess_sigkill_replace_boundary_exit_code"], 73)
        self.assertTrue(report["parquet_compression_audit"]["ZSTD"]["manifest_verified"])
        self.assertGreater(
            report["parquet_compression_audit"]["ZSTD"]["compression_ratio_vs_ndjson"], 1.5
        )
        self.assertEqual(report["dlq_repair_replay_audit"]["repaired_and_replayed"], 2)
        self.assertEqual(report["dlq_repair_replay_audit"]["unrepairable_skipped"], 1)


if __name__ == "__main__":
    unittest.main()
