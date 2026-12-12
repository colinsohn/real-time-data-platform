"""Reproducible performance benchmark and runnable CLI demonstration for real-time-data-platform."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
import tempfile
import time
from typing import Any, Dict, List, Sequence

from .data_quality import DataQualityGate, QualityPolicy
from .flow_control import (
    BoundedPrefetchQueue,
    LagDrivenBackpressureController,
    TenantRateLimiter,
)
from .observability import (
    ObservabilityHttpServer,
    ObservabilityThresholds,
    PipelineObservabilityCollector,
    render_prometheus_metrics,
)
from .pipeline import StreamingPipeline
from .scd2 import CustomerTierSCD2Store


def _percentile(sorted_vals: Sequence[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    low = int(math.floor(rank))
    high = int(math.ceil(rank))
    weight = rank - low
    return float(sorted_vals[low] * (1.0 - weight) + sorted_vals[high] * weight)


def generate_synthetic_workload(
    num_unique_events: int = 10000,
    duplicate_rate: float = 0.10,
    invalid_rate: float = 0.02,
    seed: int = 20261126,
) -> Dict[str, Any]:
    """Generate a seeded workload containing unique events, at-least-once duplicates, and invalid payloads."""
    rng = random.Random(seed)
    tenants = [f"tenant-{i:02d}" for i in range(1, 17)]
    event_types = [
        "payment_authorized",
        "payment_captured",
        "refund_issued",
        "checkout_started",
        "api_request",
    ]
    base_time = datetime(2026, 11, 26, 0, 0, 0, tzinfo=timezone.utc)

    unique_events: List[Dict[str, Any]] = []
    expected_total_amount_cents = 0

    for i in range(num_unique_events):
        tenant_id = rng.choice(tenants)
        ev_type = rng.choice(event_types)
        ts = base_time + timedelta(seconds=(i % 7200), milliseconds=rng.randint(0, 999))
        amount_cents = rng.randint(100, 25000) if ev_type != "api_request" else 0
        expected_total_amount_cents += amount_cents
        unique_events.append(
            {
                "schema_version": "1.0",
                "event_id": f"evt-{i:07d}",
                "tenant_id": tenant_id,
                "event_type": ev_type,
                "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "session_id": f"sess-{tenant_id}-{i % 250:04d}",
                "amount_cents": amount_cents,
                "latency_ms": round(rng.uniform(1.5, 180.0), 3),
                "attributes": {"region": rng.choice(["us-west1", "us-east1", "eu-west1"])},
            }
        )

    num_duplicates = int(round(num_unique_events * duplicate_rate))
    duplicates = [dict(rng.choice(unique_events)) for _ in range(num_duplicates)]

    num_invalid = int(round(num_unique_events * invalid_rate))
    invalids: List[Any] = []
    for j in range(num_invalid):
        mode = j % 3
        if mode == 0:
            invalids.append("{malformed_json_payload")
        elif mode == 1:
            invalids.append(
                {
                    "schema_version": "1.0",
                    "event_id": f"bad-evt-{j}",
                    "tenant_id": "tenant-01",
                    "event_type": "unknown_action",
                    "event_ts": "2026-11-26T01:00:00Z",
                    "session_id": "sess-bad",
                    "amount_cents": 500,
                }
            )
        else:
            invalids.append(
                {
                    "schema_version": "1.0",
                    "event_id": f"bad-amt-{j}",
                    "tenant_id": "tenant-02",
                    "event_type": "payment_captured",
                    "event_ts": "2026-11-26T01:00:00Z",
                    "session_id": "sess-bad",
                    "amount_cents": -100,
                }
            )

    stream: List[Any] = list(unique_events) + duplicates + invalids
    rng.shuffle(stream)

    return {
        "seed": seed,
        "num_unique_events": num_unique_events,
        "num_duplicates": num_duplicates,
        "num_invalid": num_invalid,
        "total_payloads": len(stream),
        "expected_total_amount_cents": expected_total_amount_cents,
        "stream": stream,
    }


def run_benchmark(
    num_unique_events: int = 10000,
    num_partitions: int = 8,
    duplicate_rate: float = 0.10,
    invalid_rate: float = 0.02,
    batch_size: int = 1000,
    seed: int = 20261126,
) -> Dict[str, Any]:
    """Run an end-to-end ingestion, Kafka partitioning, and SQL warehouse deduplication benchmark."""
    workload = generate_synthetic_workload(
        num_unique_events=num_unique_events,
        duplicate_rate=duplicate_rate,
        invalid_rate=invalid_rate,
        seed=seed,
    )
    pipeline = StreamingPipeline(num_partitions=num_partitions)

    t0 = time.perf_counter()
    ingest_summary = pipeline.ingest_raw_events(
        workload["stream"],
        ingested_at_ms=1795651200000,
    )
    t_ingest = time.perf_counter() - t0

    batch_latencies_ms: List[float] = []
    batches_processed = 0
    total_records_polled = 0
    total_duplicates_dropped = 0

    t_wh_start = time.perf_counter()
    while True:
        b_start = time.perf_counter()
        res = pipeline.process_next_micro_batch(max_records=batch_size, commit_offsets=True)
        b_elapsed_ms = (time.perf_counter() - b_start) * 1000.0
        if res.records_received == 0:
            break
        batch_latencies_ms.append(b_elapsed_ms)
        batches_processed += 1
        total_records_polled += res.records_received
        total_duplicates_dropped += res.duplicates_dropped
    t_warehouse = time.perf_counter() - t_wh_start
    t_total = t_ingest + t_warehouse

    sorted_lat = sorted(batch_latencies_ms)
    diag = pipeline.diagnostics()

    assert diag["warehouse_unique_events"] == workload["num_unique_events"], (
        f"Expected {workload['num_unique_events']} unique events, got {diag['warehouse_unique_events']}"
    )
    assert diag["warehouse_total_amount_cents"] == workload["expected_total_amount_cents"], (
        f"Financial conservation mismatch: {diag['warehouse_total_amount_cents']} != {workload['expected_total_amount_cents']}"
    )
    assert diag["dlq_total_records"] == workload["num_invalid"]
    assert diag["consumer_total_lag"] == 0

    return {
        "benchmark": "real-time-data-platform-day01",
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "sql_engine": diag["sql_engine"],
        },
        "configuration": {
            "seed": seed,
            "num_partitions": num_partitions,
            "batch_size": batch_size,
            "num_unique_events": workload["num_unique_events"],
            "num_duplicates": workload["num_duplicates"],
            "num_invalid": workload["num_invalid"],
            "total_submitted_payloads": workload["total_payloads"],
        },
        "throughput": {
            "ingest_elapsed_sec": round(t_ingest, 4),
            "ingest_payloads_per_sec": round(workload["total_payloads"] / max(t_ingest, 1e-9), 2),
            "warehouse_elapsed_sec": round(t_warehouse, 4),
            "warehouse_records_per_sec": round(total_records_polled / max(t_warehouse, 1e-9), 2),
            "end_to_end_elapsed_sec": round(t_total, 4),
            "end_to_end_payloads_per_sec": round(workload["total_payloads"] / max(t_total, 1e-9), 2),
        },
        "micro_batch_latency_ms": {
            "batches": batches_processed,
            "p50_ms": round(_percentile(sorted_lat, 50.0), 3),
            "p95_ms": round(_percentile(sorted_lat, 95.0), 3),
            "p99_ms": round(_percentile(sorted_lat, 99.0), 3),
            "max_ms": round(max(sorted_lat) if sorted_lat else 0.0, 3),
            "mean_ms": round(sum(sorted_lat) / max(len(sorted_lat), 1), 3),
        },
        "verification": {
            "valid_produced": ingest_summary.valid_produced,
            "dead_letter_produced": ingest_summary.dead_letter_produced,
            "warehouse_unique_events": diag["warehouse_unique_events"],
            "duplicates_dropped": total_duplicates_dropped,
            "expected_total_amount_cents": workload["expected_total_amount_cents"],
            "observed_total_amount_cents": diag["warehouse_total_amount_cents"],
            "amount_conservation_verified": True,
            "consumer_total_lag": diag["consumer_total_lag"],
            "partition_watermarks": diag["raw_topic_watermarks"],
        },
    }


def run_demo() -> int:
    """Run an interactive demonstration showing partitioning, DLQ quarantine, crash recovery, and BigQuery SQL."""
    pipeline = StreamingPipeline(num_partitions=4)
    sample_payloads: List[Any] = [
        {
            "schema_version": "1.0",
            "event_id": "evt-demo-001",
            "tenant_id": "acme-pay",
            "event_type": "payment_captured",
            "event_ts": "2026-11-26T00:10:00Z",
            "session_id": "sess-acme-1",
            "amount_cents": 4500,
            "latency_ms": 18.4,
            "attributes": {"currency": "USD"},
        },
        {
            "schema_version": "1.0",
            "event_id": "evt-demo-002",
            "tenant_id": "acme-pay",
            "event_type": "payment_captured",
            "event_ts": "2026-11-26T00:25:00Z",
            "session_id": "sess-acme-2",
            "amount_cents": 5500,
            "latency_ms": 21.6,
            "attributes": {"currency": "USD"},
        },
        # Duplicate retry of evt-demo-001
        {
            "schema_version": "1.0",
            "event_id": "evt-demo-001",
            "tenant_id": "acme-pay",
            "event_type": "payment_captured",
            "event_ts": "2026-11-26T00:10:00Z",
            "session_id": "sess-acme-1",
            "amount_cents": 4500,
            "latency_ms": 18.4,
            "attributes": {"currency": "USD"},
        },
        {
            "schema_version": "1.0",
            "event_id": "evt-demo-003",
            "tenant_id": "globex-cloud",
            "event_type": "payment_authorized",
            "event_ts": "2026-11-26T00:30:00Z",
            "session_id": "sess-globex-1",
            "amount_cents": 12000,
            "latency_ms": 11.2,
            "attributes": {"currency": "USD"},
        },
        # Invalid poison-pill payload -> routed to events.dlq.v1
        "{corrupted_json: true",
    ]

    summary = pipeline.ingest_raw_events(sample_payloads, ingested_at_ms=1795651200000)
    print("=== 1. Ingestion & Schema Validation ===")
    print(json.dumps(summary.__dict__, indent=2))

    # Simulate worker crash before offset commit (commit_offsets=False)
    crash_attempt = pipeline.process_next_micro_batch(max_records=10, commit_offsets=False)
    print("\n=== 2. First Micro-Batch (Simulated Crash Before Kafka Offset Commit) ===")
    print(json.dumps(crash_attempt.__dict__, indent=2))

    # Worker restarts and re-polls from uncommitted offset 0
    recovery_attempt = pipeline.process_next_micro_batch(max_records=10, commit_offsets=True)
    print("\n=== 3. Recovery Micro-Batch (Re-Polled Uncommitted Offsets -> 0 Duplicate Rows Added) ===")
    print(json.dumps(recovery_attempt.__dict__, indent=2))

    print("\n=== 4. SQL Warehouse Hourly Mart (mart_tenant_hourly_metrics) ===")
    print(json.dumps(pipeline.warehouse.fetch_hourly_mart(), indent=2))

    print("\n=== 5. Compiled BigQuery Idempotent MERGE Statement ===")
    print(pipeline.bq_compiler.compile_idempotent_merge().strip())
    return 0


def run_parquet_and_chaos_audit(
    num_unique_events: int = 2000,
    num_partitions: int = 8,
    batch_size: int = 250,
    seed: int = 20261205,
) -> Dict[str, Any]:
    """Run disk-backed crash-injection recovery chaos suite, Parquet compression audit, and DLQ replay audit."""
    workload = generate_synthetic_workload(
        num_unique_events=num_unique_events,
        duplicate_rate=0.10,
        invalid_rate=0.02,
        seed=seed,
    )

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        log_dir = root / "kafka_logs"
        db_path = root / "warehouse.duckdb"
        pq_dir = root / "parquet_sink"

        # 1. Disk-backed ingestion
        pipeline = StreamingPipeline(
            num_partitions=num_partitions,
            storage_dir=log_dir,
            db_path=db_path,
        )
        t0 = time.perf_counter()
        ingest_summary = pipeline.ingest_raw_events(
            workload["stream"],
            ingested_at_ms=1796428800000,
        )
        pipeline.warehouse.conn.close()

        # 2. Chaos processing: inject crash-before-offset-commit on alternating batches & reload from disk
        batches_committed = 0
        injected_crashes = 0
        ledger_recoveries = 0
        idempotent_replays = 0
        step = 0

        while True:
            step += 1
            worker = StreamingPipeline(
                num_partitions=num_partitions,
                storage_dir=log_dir,
                db_path=db_path,
            )
            simulate_crash = (step % 2 == 1)
            batch_id = f"chaos-batch-{step:04d}"
            res = worker.process_next_micro_batch(
                max_records=batch_size,
                commit_offsets=not simulate_crash,
                batch_id=batch_id,
            )
            if res.records_received == 0:
                worker.warehouse.conn.close()
                break

            batches_committed += 1
            if simulate_crash:
                injected_crashes += 1
                worker.warehouse.conn.close()

                # Restart a brand-new worker instance from disk and recover using either ledger or idempotent replay
                restarted = StreamingPipeline(
                    num_partitions=num_partitions,
                    storage_dir=log_dir,
                    db_path=db_path,
                )
                if injected_crashes % 2 == 1:
                    restarted.recover_offsets_from_ledger()
                    ledger_recoveries += 1
                else:
                    replay_res = restarted.process_next_micro_batch(
                        max_records=batch_size,
                        commit_offsets=True,
                        batch_id=f"{batch_id}-replay",
                    )
                    assert replay_res.new_unique_events_inserted == 0
                    idempotent_replays += 1
                restarted.warehouse.conn.close()
            else:
                worker.warehouse.conn.close()

        # 3. Subprocess os._exit(73) crash test at the offset-checkpoint replacement boundary
        crash_script = (
            "import os, sys\n"
            "from pathlib import Path\n"
            "from unittest.mock import patch\n"
            "from rt_data_platform.kafka_log import PartitionedTopicLog\n"
            "log = PartitionedTopicLog('events.raw.v1', int(sys.argv[2]), Path(sys.argv[1]))\n"
            "def crash(src, dst):\n"
            "    os._exit(73)\n"
            "with patch('rt_data_platform.kafka_log.os.replace', side_effect=crash):\n"
            "    log.commit_offsets('cg-warehouse-loader-v1', {0: log.committed_offset('cg-warehouse-loader-v1', 0)})\n"
        )
        src_dir = str(Path(__file__).resolve().parents[1])
        env = dict(os.environ, PYTHONPATH=src_dir)
        child = subprocess.run(
            [sys.executable, "-B", "-c", crash_script, str(log_dir), str(num_partitions)],
            env=env,
            timeout=20,
            check=False,
        )
        assert child.returncode == 73, f"Expected subprocess exit 73, got {child.returncode}"

        # 4. Reload cleanly from disk and assert exact conservation & zero lag
        final_pipe = StreamingPipeline(
            num_partitions=num_partitions,
            storage_dir=log_dir,
            db_path=db_path,
        )
        diag = final_pipe.diagnostics()
        assert diag["warehouse_unique_events"] == workload["num_unique_events"]
        assert diag["warehouse_total_amount_cents"] == workload["expected_total_amount_cents"]
        assert diag["consumer_total_lag"] == 0
        assert diag["dlq_total_records"] == workload["num_invalid"]
        chaos_elapsed_sec = round(time.perf_counter() - t0, 4)

        # 5. Columnar Parquet Micro-Batch Sink & Compression Audit across ZSTD, SNAPPY, UNCOMPRESSED
        parquet_audit: Dict[str, Any] = {}
        for codec in ("ZSTD", "SNAPPY", "UNCOMPRESSED"):
            t_pq = time.perf_counter()
            pq_file = pq_dir / f"core_events_{codec.lower()}.parquet"
            manifest = final_pipe.warehouse.export_parquet_micro_batch(
                output_path=pq_file,
                compression=codec,
            )
            verified = final_pipe.warehouse.verify_parquet_manifest(Path(manifest["manifest_path"]))
            parquet_audit[codec] = {
                "export_elapsed_ms": round((time.perf_counter() - t_pq) * 1000.0, 3),
                "row_count": manifest["row_count"],
                "total_amount_cents": manifest["total_amount_cents"],
                "raw_ndjson_bytes": manifest["raw_ndjson_bytes"],
                "parquet_bytes": manifest["parquet_bytes"],
                "compression_ratio_vs_ndjson": manifest["compression_ratio_vs_ndjson"],
                "parquet_sha256": manifest["parquet_sha256"],
                "manifest_verified": verified["verified"],
            }

        # 6. Transactional DLQ repair & replay audit
        dlq_pipe = StreamingPipeline(num_partitions=2, max_out_of_orderness_ms=60_000)
        dlq_pipe.ingest_raw_events(
            [
                {
                    "schema_version": "1.0",
                    "event_id": "evt-dlq-anchor",
                    "tenant_id": "t-dlq",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T10:10:00Z",
                    "session_id": "s1",
                    "amount_cents": 1000,
                },
                {
                    "schema_version": "1.0",
                    "event_id": "evt-dlq-late",
                    "tenant_id": "t-dlq",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T10:05:00Z",
                    "session_id": "s2",
                    "amount_cents": 2500,
                },
                {
                    "schema_version": "1.0",
                    "event_id": "evt-dlq-naive-ts",
                    "tenant_id": "t-dlq",
                    "event_type": "payment_captured",
                    "event_ts": "2026-12-05T10:09:30",  # missing timezone -> INVALID_TIMESTAMP
                    "session_id": "s3",
                    "amount_cents": 1500,
                },
                "{malformed_json_unrepairable",
            ]
        )
        dlq_pipe.process_next_micro_batch(max_records=10, commit_offsets=True)
        replay_res = dlq_pipe.replay_dead_letters(
            assume_utc_for_naive_ts=True,
            allow_late_backfill=True,
        )
        assert dlq_pipe.warehouse.core_event_count() == 3
        assert dlq_pipe.warehouse.total_amount_cents() == 5000
        assert replay_res.repaired_and_replayed == 2
        assert replay_res.unrepairable_skipped == 1

        final_pipe.warehouse.conn.close()

    return {
        "audit": "real-time-data-platform-day08-parquet-dlq-chaos",
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "sql_engine": diag["sql_engine"],
        },
        "chaos_recovery": {
            "seed": seed,
            "unique_events": workload["num_unique_events"],
            "duplicates_submitted": workload["num_duplicates"],
            "invalid_submitted": workload["num_invalid"],
            "valid_produced": ingest_summary.valid_produced,
            "batches_committed": batches_committed,
            "injected_before_offset_commit_crashes": injected_crashes,
            "ledger_offset_recoveries": ledger_recoveries,
            "idempotent_replay_recoveries": idempotent_replays,
            "subprocess_sigkill_replace_boundary_exit_code": child.returncode,
            "observed_unique_events": diag["warehouse_unique_events"],
            "expected_total_amount_cents": workload["expected_total_amount_cents"],
            "observed_total_amount_cents": diag["warehouse_total_amount_cents"],
            "consumer_total_lag": diag["consumer_total_lag"],
            "conservation_verified": True,
            "elapsed_sec": chaos_elapsed_sec,
        },
        "parquet_compression_audit": parquet_audit,
        "dlq_repair_replay_audit": {
            "dlq_records_inspected": replay_res.dlq_records_inspected,
            "repaired_and_replayed": replay_res.repaired_and_replayed,
            "unrepairable_skipped": replay_res.unrepairable_skipped,
            "warehouse_inserted": replay_res.warehouse_inserted,
            "post_replay_unique_events": dlq_pipe.warehouse.core_event_count(),
            "post_replay_total_amount_cents": dlq_pipe.warehouse.total_amount_cents(),
        },
    }


def run_flow_control_and_dq_audit(seed: int = 20261209) -> Dict[str, Any]:
    """Run reproducible Day 10-11 audit: multi-tenant rate limiting, bounded prefetch hysteresis,
    AIMD lag backpressure, and fail-closed SQL data quality + drift promotion gates."""
    rng = random.Random(seed)
    clock_now = [0.0]

    def fake_clock() -> float:
        return clock_now[0]

    limiter = TenantRateLimiter(
        global_rate_per_sec=500.0,
        global_burst=200.0,
        per_tenant_rate_per_sec=50.0,
        per_tenant_burst=30.0,
        clock=fake_clock,
    )
    gate = DataQualityGate(
        QualityPolicy(
            max_duplicate_ratio=0.50,
            max_single_amount_cents=500_000,
            max_latency_p95_ms=500.0,
            min_batch_rows_for_drift=20,
            min_baseline_rows_for_drift=60,
            max_amount_mean_zscore=4.0,
            max_latency_mean_zscore=4.0,
        )
    )
    pipeline = StreamingPipeline(
        num_partitions=4,
        rate_limiter=limiter,
        quality_gate=gate,
    )

    # 1. Noisy-neighbor isolation test: tenant-noisy sends 100 events in one instant while
    #    4 well-behaved tenants send 20 events each.
    burst_payloads: List[Dict[str, Any]] = []
    base_ts = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
    seq = 0
    for i in range(100):
        seq += 1
        burst_payloads.append(
            {
                "schema_version": "1.0",
                "event_id": f"evt-fc-{seq:05d}",
                "tenant_id": "tenant-noisy",
                "event_type": "payment_captured",
                "event_ts": (base_ts + timedelta(seconds=seq)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "session_id": f"sess-noisy-{i % 10}",
                "amount_cents": rng.randint(1500, 2500),
                "latency_ms": round(rng.uniform(12.0, 28.0), 3),
                "attributes": {"tier": "standard"},
            }
        )
    for t_idx in range(1, 5):
        for i in range(20):
            seq += 1
            burst_payloads.append(
                {
                    "schema_version": "1.0",
                    "event_id": f"evt-fc-{seq:05d}",
                    "tenant_id": f"tenant-good-{t_idx}",
                    "event_type": "payment_captured",
                    "event_ts": (base_ts + timedelta(seconds=seq)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "session_id": f"sess-g{t_idx}-{i % 5}",
                    "amount_cents": rng.randint(1500, 2500),
                    "latency_ms": round(rng.uniform(12.0, 28.0), 3),
                    "attributes": {"tier": "enterprise"},
                }
            )

    t0 = time.perf_counter()
    throttled = pipeline.ingest_raw_events_throttled(burst_payloads, ingested_at_ms=1796817600000)
    assert throttled.valid_produced == 110  # 30 noisy + 80 good
    assert throttled.rate_limited_rejected == 70
    assert throttled.rejected_by_tenant == {"tenant-noisy": 70}

    # 2. Bounded prefetch queue hysteresis & AIMD backpressure sweep
    prefetch = BoundedPrefetchQueue(
        max_records=40,
        max_bytes=64 * 1024,
        high_water_ratio=0.80,
        low_water_ratio=0.40,
    )
    controller = LagDrivenBackpressureController(
        min_batch_size=25,
        max_batch_size=200,
        initial_batch_size=50,
        target_commit_latency_ms=100.0,
        lag_high_watermark=80,
        lag_critical_watermark=200,
    )
    polled_preview = pipeline.raw_topic.poll_uncommitted(
        consumer_group="cg-prefetch-audit", max_records=110
    )
    enqueued = 0
    rejected_bp = 0
    for rec in polled_preview:
        if prefetch.try_enqueue(rec):
            enqueued += 1
        else:
            rejected_bp += 1
    assert enqueued == 40
    assert rejected_bp == 70
    assert prefetch.is_paused is True
    drained = prefetch.dequeue_batch(max_items=28)
    assert len(drained) == 28
    assert prefetch.is_paused is False

    normal_action = controller.evaluate({0: 10, 1: 10}, observed_commit_latency_ms=40.0, prefetch_paused=False)
    throttled_action = controller.evaluate({0: 60, 1: 40}, observed_commit_latency_ms=180.0, prefetch_paused=True)
    shed_action = controller.evaluate({0: 150, 1: 120}, observed_commit_latency_ms=260.0, prefetch_paused=True)
    assert normal_action.state == "NORMAL"
    assert throttled_action.state == "THROTTLED"
    assert shed_action.state == "SHED_LOAD"

    # 3. Promote healthy baseline batch through SQL Data Quality Gate
    baseline_res = pipeline.process_next_micro_batch(max_records=110, commit_offsets=True, batch_id="dq-baseline-01")
    assert baseline_res.quality_passed is True
    assert baseline_res.quality_blocked is False
    assert baseline_res.new_unique_events_inserted == 110
    baseline_cents = pipeline.warehouse.total_amount_cents()
    baseline_offsets = dict(baseline_res.next_offsets)

    # 4. Inject anomalous 10x amount-drift + latency-spike batch and verify fail-closed block
    anomalous_batch: List[Dict[str, Any]] = []
    for i in range(30):
        seq += 1
        anomalous_batch.append(
            {
                "schema_version": "1.0",
                "event_id": f"evt-anom-{seq:05d}",
                "tenant_id": "tenant-good-1",
                "event_type": "payment_captured",
                "event_ts": (base_ts + timedelta(seconds=500 + i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "session_id": f"sess-anom-{i}",
                "amount_cents": 25_000,  # ~12.5x normal baseline (~2000 cents)
                "latency_ms": 850.0,     # breaches 500ms p95 SLA and latency drift z-score
                "attributes": {"tier": "enterprise"},
            }
        )
    pipeline.ingest_raw_events(anomalous_batch, ingested_at_ms=1796817900000)
    blocked_res = pipeline.process_next_micro_batch(max_records=50, commit_offsets=True, batch_id="dq-anomalous-02")
    assert blocked_res.quality_blocked is True
    assert blocked_res.quality_passed is False
    assert blocked_res.new_unique_events_inserted == 0
    assert pipeline.warehouse.core_event_count() == 110
    assert pipeline.warehouse.total_amount_cents() == baseline_cents
    # Verify Kafka offsets did NOT advance past baseline
    diag_after_block = pipeline.diagnostics()
    assert diag_after_block["consumer_total_lag"] == 30

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    failed_check_names = [
        c["name"] for c in (blocked_res.quality_report or {}).get("checks", []) if not c["passed"]
    ]
    return {
        "audit": "real-time-data-platform-day10-11-flow-control-and-dq",
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "sql_engine": diag_after_block["sql_engine"],
        },
        "elapsed_ms": elapsed_ms,
        "noisy_neighbor_isolation": {
            "total_submitted": throttled.total_submitted,
            "valid_produced": throttled.valid_produced,
            "rate_limited_rejected": throttled.rate_limited_rejected,
            "rejected_by_tenant": throttled.rejected_by_tenant,
            "good_tenants_zero_throttles": all(
                f"tenant-good-{i}" not in throttled.rejected_by_tenant for i in range(1, 5)
            ),
            "limiter_metrics": limiter.metrics(),
        },
        "bounded_prefetch_hysteresis": prefetch.metrics(),
        "lag_backpressure_transitions": {
            "normal": normal_action.__dict__,
            "throttled": throttled_action.__dict__,
            "shed_load": shed_action.__dict__,
        },
        "sql_data_quality_gate": {
            "baseline_batch_passed": baseline_res.quality_passed,
            "baseline_rows_promoted": baseline_res.new_unique_events_inserted,
            "baseline_amount_cents": baseline_cents,
            "baseline_offsets": baseline_offsets,
            "anomalous_batch_blocked": blocked_res.quality_blocked,
            "anomalous_failed_checks": failed_check_names,
            "core_rows_unchanged_after_block": pipeline.warehouse.core_event_count() == 110,
            "core_cents_unchanged_after_block": pipeline.warehouse.total_amount_cents() == baseline_cents,
            "uncommitted_lag_preserved_after_block": diag_after_block["consumer_total_lag"],
            "dq_audit_log_entries": len(pipeline.warehouse.fetch_dq_audit_log()),
        },
    }


def run_scd2_and_observability_audit(seed: int = 20261211) -> Dict[str, Any]:
    """Verify point-in-time SCD2 temporal enrichment (Day 15) and HTTP/Prometheus observability (Day 16)."""
    import urllib.error
    import urllib.request

    t0 = time.perf_counter()
    rng = random.Random(seed)
    pipeline = StreamingPipeline(num_partitions=4, max_out_of_orderness_ms=60_000)
    scd2 = CustomerTierSCD2Store(pipeline.warehouse)

    t_base = datetime(2026, 12, 11, 0, 0, 0, tzinfo=timezone.utc)
    t_base_ms = int(t_base.timestamp() * 1000)

    # Multi-version SCD2 history across 3 tenants
    scd2.upsert_tier_change("tenant-alpha", "free", t_base_ms + 60_000, discount_bps=0, region="us-west1")
    scd2.upsert_tier_change("tenant-alpha", "growth", t_base_ms + 3_600_000, discount_bps=500, region="us-west1")
    scd2.upsert_tier_change("tenant-alpha", "enterprise", t_base_ms + 7_200_000, discount_bps=1500, region="us-west1")

    scd2.upsert_tier_change("tenant-beta", "growth", t_base_ms, discount_bps=500, region="us-east1")
    scd2.upsert_tier_change("tenant-beta", "strategic", t_base_ms + 5_400_000, discount_bps=2500, region="us-east1")

    scd2.upsert_tier_change("tenant-gamma", "free", t_base_ms, discount_bps=0, region="eu-west1")

    payloads: List[Dict[str, Any]] = []
    # Pre-onboarding event for tenant-alpha (must NOT leak future 'free'/'enterprise' tier)
    payloads.append(
        {
            "schema_version": "1.0",
            "event_id": "evt-pre-onboard",
            "tenant_id": "tenant-alpha",
            "event_type": "payment_captured",
            "event_ts": (t_base + timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "session_id": "sess-pre",
            "amount_cents": 10_000,
            "latency_ms": 22.0,
            "attributes": {},
        }
    )

    tenants = ["tenant-alpha", "tenant-beta", "tenant-gamma"]
    for i in range(180):
        tenant = tenants[i % len(tenants)]
        # Spread events across 3 hours so all SCD2 versions are exercised
        offset_sec = 120 + (i * 55)
        ts = t_base + timedelta(seconds=offset_sec)
        payloads.append(
            {
                "schema_version": "1.0",
                "event_id": f"evt-scd2-{i:04d}",
                "tenant_id": tenant,
                "event_type": "payment_captured",
                "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "session_id": f"sess-{i % 20}",
                "amount_cents": 10_000 + rng.randint(0, 2000),
                "latency_ms": round(rng.uniform(10.0, 90.0), 3),
                "attributes": {},
            }
        )

    pipeline.ingest_raw_events(payloads, ingested_at_ms=t_base_ms + 12_000_000)
    pipeline.process_next_micro_batch(max_records=500, commit_offsets=True, batch_id="scd2-main-01")

    # Simulate a late-arriving historical event for tenant-alpha backfilled after upgrade to enterprise
    late_historical = [
        {
            "schema_version": "1.0",
            "event_id": "evt-late-hist-01",
            "tenant_id": "tenant-alpha",
            "event_type": "payment_captured",
            "event_ts": (t_base + timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "session_id": "sess-late",
            "amount_cents": 20_000,
            "latency_ms": 30.0,
            "attributes": {},
        }
    ]
    pipeline.ingest_raw_events(late_historical, ingested_at_ms=t_base_ms + 12_100_000)
    # Process triggers watermark late routing to DLQ, then replay backfills into warehouse
    pipeline.process_next_micro_batch(max_records=10, commit_offsets=True, batch_id="scd2-late-02")
    replay_res = pipeline.replay_dead_letters(allow_late_backfill=True)
    assert replay_res.warehouse_inserted == 1

    enriched = scd2.enrich_core_events()
    by_id = {ev.event_id: ev for ev in enriched}
    assert by_id["evt-pre-onboard"].tier == "unknown"
    assert by_id["evt-pre-onboard"].matched_point_in_time is False
    assert by_id["evt-late-hist-01"].tier == "free"
    assert by_id["evt-late-hist-01"].dimension_version_seq == 1
    assert by_id["evt-late-hist-01"].net_amount_cents == 20_000

    leakage_audit = scd2.detect_future_leakage_delta()
    tier_mart = scd2.compute_tier_revenue_mart()

    # Day 16: Observability collector + live loopback HTTP endpoints
    collector = PipelineObservabilityCollector(
        pipeline,
        thresholds=ObservabilityThresholds(
            max_consumer_total_lag=50,
            max_watermark_skew_ms=10_000,
            max_dlq_ratio=0.50,
            max_dq_blocked_batches=0,
        ),
    )

    endpoint_latencies_ms: List[float] = []
    with ObservabilityHttpServer(collector, host="127.0.0.1", port=0) as srv:
        for _ in range(25):
            req_t0 = time.perf_counter()
            with urllib.request.urlopen(f"{srv.base_url}/diagnostics", timeout=3.0) as resp:
                assert resp.status == 200
                diag_json = json.loads(resp.read().decode("utf-8"))
            endpoint_latencies_ms.append((time.perf_counter() - req_t0) * 1000.0)

        with urllib.request.urlopen(f"{srv.base_url}/metrics", timeout=3.0) as resp:
            assert resp.status == 200
            prom_text = resp.read().decode("utf-8")

        try:
            with urllib.request.urlopen(f"{srv.base_url}/healthz", timeout=3.0) as resp:
                health_status_code = resp.status
                health_json = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            health_status_code = err.code
            health_json = json.loads(err.read().decode("utf-8"))
            err.close()

    endpoint_latencies_ms.sort()
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)

    return {
        "audit": "real-time-data-platform-day15-16-scd2-and-observability",
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_version": platform.python_version(),
            "sql_engine": pipeline.warehouse.engine_name,
        },
        "elapsed_ms": elapsed_ms,
        "scd2_enrichment": {
            "total_core_events": pipeline.warehouse.core_event_count(),
            "total_enriched_events": len(enriched),
            "exact_1_to_1_conservation": len(enriched) == pipeline.warehouse.core_event_count(),
            "pre_onboarding_isolated_as_unknown": by_id["evt-pre-onboard"].tier == "unknown",
            "late_backfill_matched_historical_tier": by_id["evt-late-hist-01"].tier,
            "leakage_audit": leakage_audit,
            "tier_revenue_mart": tier_mart,
        },
        "observability": {
            "healthz_http_status": health_status_code,
            "healthz_payload": health_json,
            "consumer_total_lag": diag_json["consumer_total_lag"],
            "watermark_skew_ms": diag_json["watermark_skew_ms"],
            "late_events_total": diag_json["late_events_total"],
            "prometheus_metric_lines": len(
                [ln for ln in prom_text.splitlines() if ln and not ln.startswith("#")]
            ),
            "diagnostics_http_latency_ms": {
                "samples": len(endpoint_latencies_ms),
                "p50_ms": round(_percentile(endpoint_latencies_ms, 50.0), 3),
                "p95_ms": round(_percentile(endpoint_latencies_ms, 95.0), 3),
            },
        },
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="rt-data-platform")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("demo", help="Run the interactive streaming & recovery demonstration")

    bench_p = sub.add_parser("benchmark", help="Run reproducible throughput and latency benchmark")
    bench_p.add_argument("--events", type=int, default=10000)
    bench_p.add_argument("--partitions", type=int, default=8)
    bench_p.add_argument("--duplicate-rate", type=float, default=0.10)
    bench_p.add_argument("--invalid-rate", type=float, default=0.02)
    bench_p.add_argument("--batch-size", type=int, default=1000)
    bench_p.add_argument("--seed", type=int, default=20261126)
    bench_p.add_argument("--output", type=Path, default=None)

    chaos_p = sub.add_parser(
        "chaos-audit",
        help="Run disk-backed crash-recovery chaos suite, Parquet compression audit, and DLQ replay verification",
    )
    chaos_p.add_argument("--events", type=int, default=2000)
    chaos_p.add_argument("--partitions", type=int, default=8)
    chaos_p.add_argument("--batch-size", type=int, default=250)
    chaos_p.add_argument("--seed", type=int, default=20261205)
    chaos_p.add_argument("--output", type=Path, default=None)

    flow_dq_p = sub.add_parser(
        "flow-dq-audit",
        help="Run multi-tenant rate limiting, bounded prefetch hysteresis, AIMD backpressure, and SQL DQ gate audit",
    )
    flow_dq_p.add_argument("--seed", type=int, default=20261209)
    flow_dq_p.add_argument("--output", type=Path, default=None)

    scd2_obs_p = sub.add_parser(
        "scd2-obs-audit",
        help="Run point-in-time SCD Type 2 enrichment and HTTP/Prometheus observability audit",
    )
    scd2_obs_p.add_argument("--seed", type=int, default=20261211)
    scd2_obs_p.add_argument("--output", type=Path, default=None)

    args = parser.parse_args(argv)
    if args.cmd == "demo":
        return run_demo()
    if args.cmd == "scd2-obs-audit":
        report = run_scd2_and_observability_audit(seed=args.seed)
        formatted = json.dumps(report, indent=2)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(formatted + "\n", encoding="utf-8")
        print(formatted)
        return 0
    if args.cmd == "flow-dq-audit":
        report = run_flow_control_and_dq_audit(seed=args.seed)
        formatted = json.dumps(report, indent=2)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(formatted + "\n", encoding="utf-8")
        print(formatted)
        return 0
    if args.cmd == "chaos-audit":
        report = run_parquet_and_chaos_audit(
            num_unique_events=args.events,
            num_partitions=args.partitions,
            batch_size=args.batch_size,
            seed=args.seed,
        )
        formatted = json.dumps(report, indent=2)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(formatted + "\n", encoding="utf-8")
        print(formatted)
        return 0
    if args.cmd == "benchmark":
        report = run_benchmark(
            num_unique_events=args.events,
            num_partitions=args.partitions,
            duplicate_rate=args.duplicate_rate,
            invalid_rate=args.invalid_rate,
            batch_size=args.batch_size,
            seed=args.seed,
        )
        formatted = json.dumps(report, indent=2)
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(formatted + "\n", encoding="utf-8")
        print(formatted)
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
