"""Seeded tenant-key skew audit of the local partition-log/SQL pipeline."""
import argparse
import hashlib
import json
import math
import platform
import random
import statistics
import time
from importlib.metadata import version
from pathlib import Path

from .pipeline import StreamingPipeline


def fixture(events=3000, tenants=128, exponent=0.0, seed=20261217):
    if type(events) is not int or not 1 <= events <= 100000:
        raise ValueError("events must be an integer in [1,100000]")
    if type(tenants) is not int or not 2 <= tenants <= 10000:
        raise ValueError("tenants must be an integer in [2,10000]")
    if not math.isfinite(exponent) or not 0 <= exponent <= 3:
        raise ValueError("exponent must be finite in [0,3]")
    rng = random.Random(seed)
    keys = [f"tenant-{i:05d}" for i in range(tenants)]
    choices = rng.choices(keys, weights=[1 / (i + 1) ** exponent for i in range(tenants)], k=events)
    return [{"schema_version": "1.0", "event_id": f"skew-{i}", "tenant_id": tenant,
             "event_type": "payment_captured", "event_ts": "2026-12-17T00:00:00Z",
             "session_id": "synthetic", "amount_cents": 123, "latency_ms": 1,
             "attributes": {"synthetic": True}} for i, tenant in enumerate(choices)]


def measure(payloads, partitions=8, batch_size=500):
    if type(partitions) is not int or not 1 <= partitions <= 128:
        raise ValueError("partitions must be an integer in [1,128]")
    if type(batch_size) is not int or not 1 <= batch_size <= 10000:
        raise ValueError("batch_size must be an integer in [1,10000]")
    pipe = StreamingPipeline(num_partitions=partitions)
    try:
        if not pipe.warehouse.use_duckdb:
            raise RuntimeError("skew benchmark requires DuckDB; no silent SQLite comparison")
        pipe.warehouse.conn.execute("SET threads=1")
        start = time.perf_counter()
        pipe.ingest_raw_events(payloads, ingested_at_ms=1797465600000)
        produced = time.perf_counter()
        counts = list(pipe.raw_topic.high_watermarks().values())
        batches = 0
        while sum(pipe.raw_topic.consumer_lag(pipe.consumer_group).values()):
            before = sum(pipe.raw_topic.consumer_lag(pipe.consumer_group).values())
            pipe.process_next_micro_batch(max_records=batch_size)
            if sum(pipe.raw_topic.consumer_lag(pipe.consumer_group).values()) >= before:
                raise RuntimeError("drain made no progress")
            batches += 1
        end = time.perf_counter()
        rows, cents = pipe.warehouse.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(amount_cents),0) FROM core_telemetry_events").fetchone()
        if rows != len(payloads) or cents != len(payloads) * 123 or sum(counts) != len(payloads):
            raise RuntimeError("row/cents/partition conservation failed")
        if sum(pipe.dlq_topic.high_watermarks().values()):
            raise RuntimeError("fixture unexpectedly entered DLQ")
        return {"partition_counts": counts, "max_to_mean_partition_load": max(counts) / (sum(counts) / partitions),
                "rows": rows, "cents": cents, "final_lag": 0, "batches": batches,
                "produce_seconds": produced - start, "drain_seconds": end - produced,
                "total_seconds": end - start, "events_per_second": rows / (end - start)}
    finally:
        pipe.warehouse.conn.close()


def run(events=3000, repeats=3):
    if type(repeats) is not int or not 2 <= repeats <= 10:
        raise ValueError("repeats must be an integer in [2,10]")
    payloads = {name: fixture(events=events, exponent=alpha)
                for name, alpha in (("uniform", 0.0), ("zipf_1_5", 1.5))}
    results = {name: [] for name in payloads}
    # Untimed warmups use separate pipeline instances. Alternate measured order.
    for items in payloads.values():
        measure(items)
    for repeat in range(repeats):
        order = list(payloads) if repeat % 2 == 0 else list(reversed(payloads))
        for name in order:
            results[name].append(measure(payloads[name]))
    scenarios = {}
    for name, samples in results.items():
        stable = ("partition_counts", "rows", "cents", "final_lag", "batches")
        if any(any(s[k] != samples[0][k] for k in stable) for s in samples):
            raise RuntimeError("nondeterministic semantic outcome")
        scenarios[name] = {"fixture_sha256": hashlib.sha256(json.dumps(payloads[name], sort_keys=True).encode()).hexdigest(),
                           "samples": samples, "median_events_per_second": statistics.median(s["events_per_second"] for s in samples)}
    return {"schema_version": 1, "events_per_scenario": events, "tenants": 128, "partitions": 8,
            "batch_size": 500, "seed": 20261217, "repeats": repeats, "warmups_per_scenario": 1,
            "environment": {"python": platform.python_version(), "machine": platform.machine(),
                            "duckdb": version("duckdb"), "pyarrow": version("pyarrow")},
            "scope": "Single caller, in-memory local partition log and DuckDB Arrow staging, one SQL thread. "
                     "Time includes validation/produce/drain; excludes construction, fixture generation, final SQL checks and cleanup. "
                     "No real broker, concurrent workers, throttling, network or production capacity claim. "
                     "Tenant rank correlates with fixed keys; this is one seed, not a universal Zipf throughput effect.",
            "scenarios": scenarios}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=3000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run(args.events, args.repeats)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
