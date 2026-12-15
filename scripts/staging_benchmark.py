"""Compare retained 250-row VALUES staging with typed Arrow staging on DuckDB."""
import argparse
import cProfile
import hashlib
from importlib.metadata import version, PackageNotFoundError
import json
from pathlib import Path
import platform
import pstats
import statistics
import tempfile
import time

from rt_data_platform.contract import validate_raw_event
from rt_data_platform.data_quality import DataQualityGate
from rt_data_platform.kafka_log import PartitionedTopicLog
from rt_data_platform.warehouse import SQLWarehouseLoader

ROOT = Path(__file__).resolve().parents[1]


def fixture(events=2000):
    if type(events) is not int or not 4 <= events <= 100000:
        raise ValueError("events must be an integer in [4,100000]")
    log = PartitionedTopicLog("staging.synthetic.v1", 4)
    for i in range(events):
        event, error = validate_raw_event({"schema_version": "1.0", "event_id": f"staging-{i}",
            "tenant_id": f"tenant-{i % 8}", "session_id": "session", "event_type": "payment_captured",
            "event_ts": "2026-12-14T00:00:00Z", "amount_cents": 123, "latency_ms": 1,
            "attributes": {"synthetic": True, "note": "한글 ' ; --"}})
        if event is None or error is not None:
            raise RuntimeError("invalid fixture")
        log.produce(event.tenant_id, event.to_dict(), event.event_ts_ms)
    records = log.poll_uncommitted("fixture", max_records=events)
    if len(records) != events:
        raise RuntimeError("fixture poll truncated the declared workload")
    return records


def semantic_state(loader):
    core = loader.conn.execute("SELECT * FROM core_telemetry_events ORDER BY event_id").fetchall()
    mart = loader.conn.execute("SELECT * FROM mart_tenant_hourly_metrics ORDER BY tenant_id, event_date, event_hour_utc").fetchall()
    ledger = loader.fetch_batch_ledger()
    stable_ledger = [{k: v for k, v in entry.items() if k != "committed_at_utc"} for entry in ledger]
    return {"core": core, "mart": mart, "ledger": stable_ledger}


def state_digest(loader):
    return hashlib.sha256(json.dumps(semantic_state(loader), sort_keys=True, default=str).encode()).hexdigest()


def run_benchmark(events=2000, repeats=5):
    import duckdb
    import pyarrow
    if type(repeats) is not int or not 2 <= repeats <= 20:
        raise ValueError("repeats must be an integer in [2,20]")
    records = fixture(events)
    timings = {mode: [] for mode in ("values", "arrow")}
    profiles, digests = {}, set()
    with tempfile.TemporaryDirectory(prefix="staging-ab-") as temp:
        # Warm both backends before any measured run; new database each time.
        # Alternate order to reduce a fixed first/second-run timing advantage.
        for run in range(-1, repeats):
            for mode in (("values", "arrow") if run % 2 == 0 else ("arrow", "values")):
                path = Path(temp) / f"{run}-{mode}.duckdb"
                loader = SQLWarehouseLoader(path, duckdb_staging=mode)
                try:
                    if not loader.use_duckdb:
                        raise RuntimeError("benchmark requires actual DuckDB")
                    loader.conn.execute("SET threads=1")
                    start = time.perf_counter()
                    loaded = loader.load_micro_batch("candidate", records, quality_gate=DataQualityGate())
                    elapsed = time.perf_counter() - start
                    if loaded.quality_blocked or loader.core_event_count() != events or loader.total_amount_cents() != events * 123:
                        raise RuntimeError("row/amount/quality conservation failed")
                    digest = state_digest(loader)
                    digests.add(digest)
                    replay = loader.load_micro_batch("candidate", records)
                    if not replay.already_committed or state_digest(loader) != digest:
                        raise RuntimeError("idempotent replay changed SQL state")
                    if run >= 0:
                        timings[mode].append(elapsed)
                finally:
                    loader.conn.close()
        # Profiling is a separate diagnostic run, never mixed into A/B timings.
        for mode in ("values", "arrow"):
            loader = SQLWarehouseLoader(Path(temp) / f"profile-{mode}.duckdb", duckdb_staging=mode)
            try:
                loader.conn.execute("SET threads=1")
                profiler = cProfile.Profile()
                profiler.enable()
                loader.load_micro_batch("candidate", records, quality_gate=DataQualityGate())
                profiler.disable()
                digests.add(state_digest(loader))
                stats = pstats.Stats(profiler).stats
                top = sorted(stats.items(), key=lambda pair: pair[1][2], reverse=True)[:8]
                profiles[mode] = [{"function": key[2], "calls": value[1], "self_seconds": round(value[2], 6),
                                   "cumulative_seconds": round(value[3], 6)} for key, value in top]
            finally:
                loader.conn.close()
    if len(digests) != 1:
        raise RuntimeError("core/mart/ledger state differs across staging strategies")
    summaries = {mode: {"seconds": samples, "median_seconds": statistics.median(samples),
                         "records_per_second_at_median": events / statistics.median(samples)}
                 for mode, samples in timings.items()}
    optional = {}
    for name in ("numpy", "pandas"):
        try:
            optional[name] = version(name)
        except PackageNotFoundError:
            optional[name] = None
    return {"format_version": 1, "audit": "duckdb-staging-values-vs-arrow", "status": "passed",
            "events": events, "amount_cents": events * 123, "partitions": 4, "sql_threads": 1,
            "repeats": repeats, "warmups_per_backend": 1, "timings": summaries,
            "median_values_over_arrow_ratio": summaries["values"]["median_seconds"] / summaries["arrow"]["median_seconds"],
            "semantic_state_sha256": next(iter(digests)), "profiles_top_self_seconds": profiles,
            "warehouse_source_sha256": hashlib.sha256((ROOT / "src/rt_data_platform/warehouse.py").read_bytes()).hexdigest(),
            "benchmark_source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "environment": {"python": platform.python_version(), "duckdb": duckdb.__version__,
                            "pyarrow": pyarrow.__version__, "optional_packages": optional, "platform": platform.platform()},
            "scope": "local synthetic one-batch DuckDB VALUES-250 reference vs typed Arrow staging, one SQL thread; end-to-end load_micro_batch includes transaction/DQ/dedup/mart/ledger; excludes fixture creation/schema/init/first imports/replay/profiling; fresh file DB each sample, alternating order; no real-broker/cloud/production capacity or cross-host comparison claim; timings are not CI thresholds"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=2000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    text = json.dumps(run_benchmark(args.events, args.repeats), indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as fh:
            fh.write(text)
    print(text, end="")
