"""Disk-backed cooperative handoff demonstration with SQL conservation checks."""
import argparse
import json
from pathlib import Path
import platform
import tempfile
import time

from rt_data_platform.consumer_group import ConsumerGroupSimulator, StaleAssignmentError
from rt_data_platform.contract import validate_raw_event
from rt_data_platform.kafka_log import PartitionedTopicLog
from rt_data_platform.warehouse import SQLWarehouseLoader


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run_audit(events=400):
    if events < 80:
        raise ValueError("events must be at least 80 to exercise buffered handoffs")
    started = time.perf_counter()
    trace = []
    batches = 0
    with tempfile.TemporaryDirectory(prefix="rebalance-audit-") as tmp:
        root = Path(tmp)
        topic = PartitionedTopicLog("events.raw.v1", 4, root / "log")
        warehouse = SQLWarehouseLoader(root / "warehouse.db", prefer_duckdb=True)
        try:
            for i in range(events):
                event, dlq = validate_raw_event({
                    "schema_version": "1.0", "event_id": f"rebalance-{i}",
                    "tenant_id": "audit", "event_type": "payment_captured",
                    "event_ts": "2026-12-07T00:00:00Z", "session_id": "audit",
                    "amount_cents": i + 1, "latency_ms": 1.0, "attributes": {},
                })
                require(event is not None and dlq is None, "fixture validation failed")
                topic.produce("audit", event.to_dict(), event.event_ts_ms, explicit_partition=i % 4)
            group = ConsumerGroupSimulator(topic, "rebalance-audit")
            buffered = {m: [] for m in ("a", "b", "c")}

            def load(lease, records):
                nonlocal batches
                if not records:
                    return
                batches += 1
                result = warehouse.load_micro_batch(f"rebalance-{batches:05d}", records)
                group.commit_offsets(lease, result.next_offsets)

            def flush(lease, revoked):
                pending = [r for r in buffered[lease.member_id] if r.partition in revoked]
                load(lease, pending)
                buffered[lease.member_id] = [r for r in buffered[lease.member_id] if r.partition not in revoked]
                trace.append({"member": lease.member_id, "generation": lease.generation,
                              "revoked": list(revoked), "records_flushed": len(pending)})

            old = group.join("a", flush)
            buffered["a"] = group.poll(old, 40)
            group.join("b", flush)
            try:
                group.commit_offsets(old, {0: 1})
            except StaleAssignmentError:
                stale_rejected = True
            else:
                stale_rejected = False
            buffered["b"] = group.poll(group.assignment("b"), 40)
            group.join("c", flush)
            group.leave("b")
            # Finish retained buffers before polling again; polling itself does
            # not reserve records, just as an uncommitted read can be replayed.
            for lease in group.snapshot().values():
                load(lease, buffered[lease.member_id])
                buffered[lease.member_id] = []
            while sum(topic.consumer_lag("rebalance-audit").values()):
                progress = False
                for lease in group.snapshot().values():
                    records = group.poll(lease, 64)
                    if records:
                        load(lease, records)
                        progress = True
                require(progress, "assigned consumers made no progress")
            group.leave("c")
            count, cents = warehouse.core_event_count(), warehouse.total_amount_cents()
            require(count == events and cents == events * (events + 1) // 2, "row/cent conservation failed")
            require(stale_rejected, "stale owner was not fenced")
            restarted = PartitionedTopicLog("events.raw.v1", 4, root / "log")
            lag = sum(restarted.consumer_lag("rebalance-audit").values())
            require(lag == 0, "committed offsets did not survive restart")
            report = {"format_version": 1, "benchmark": "cooperative-rebalance-simulation",
                      "environment": {"platform": platform.platform(), "python": platform.python_version(),
                                      "sql_engine": "duckdb" if warehouse.use_duckdb else "sqlite"},
                      "configuration": {"events": events, "partitions": 4, "initial_buffer": 40,
                                        "drain_batch": 64, "membership": ["join-a", "join-b", "join-c", "leave-b", "leave-c"]},
                      "verification": {"warehouse_unique_events": count, "total_amount_cents": cents,
                                       "expected_amount_cents": events * (events + 1) // 2,
                                       "consumer_lag_after_restart": lag, "stale_commit_rejected": stale_rejected,
                                       "sql_batches": batches}, "revocations": trace,
                      "scope": "single in-process coordinator, disk-backed log and local SQL; no real Kafka, distributed coordination or production capacity claim"}
        finally:
            warehouse.conn.close()
    report["elapsed_seconds"] = round(time.perf_counter() - started, 6)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=400)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = run_audit(args.events)
    encoded = json.dumps(result, indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as fh:
            fh.write(encoded)
    print(encoded, end="")
