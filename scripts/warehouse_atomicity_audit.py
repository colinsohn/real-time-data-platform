"""Reproduce a post-promotion failure, verify rollback and recover on both SQL engines."""
import argparse
import json
from pathlib import Path
import platform
import sqlite3
import tempfile
import time

from rt_data_platform.contract import validate_raw_event
from rt_data_platform.data_quality import DataQualityGate
from rt_data_platform.kafka_log import PartitionedTopicLog
from rt_data_platform.warehouse import SQLWarehouseLoader


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def run_audit(events=200):
    if events < 4 or events % 2:
        raise ValueError("events must be an even integer of at least four")
    reports = []
    for prefer_duckdb in (True, False):
        started = time.perf_counter()
        with tempfile.TemporaryDirectory(prefix="warehouse-atomicity-") as tmp:
            path = Path(tmp) / "warehouse.db"
            topic = PartitionedTopicLog("events.raw.v1", 1)
            for i in range(events):
                event, error = validate_raw_event({
                    "schema_version": "1.0", "event_id": f"atomic-{i}", "tenant_id": "audit",
                    "event_type": "payment_captured", "event_ts": "2026-12-09T00:00:00Z",
                    "session_id": "s", "amount_cents": 123, "latency_ms": 1,
                    "attributes": {"synthetic": True},
                })
                require(event is not None and error is None, "fixture validation failed")
                topic.produce(event.tenant_id, event.to_dict(), event.event_ts_ms)
            records = topic.poll_uncommitted("audit", events)
            loader = SQLWarehouseLoader(path, prefer_duckdb=prefer_duckdb)
            try:
                require(loader.use_duckdb == prefer_duckdb, "requested SQL engine is unavailable")
                loader.load_micro_batch("seed", records[:events // 2])
                before = (loader.core_event_count(), loader.total_amount_cents(), len(loader.fetch_batch_ledger()))
                real = loader.conn

                class FailLedger:
                    def execute(self, sql, *args, **kwargs):
                        if "INSERT INTO batch_commit_ledger" in sql:
                            raise OSError("injected failure after core/mart promotion")
                        return real.execute(sql, *args, **kwargs)

                    def __getattr__(self, name):
                        return getattr(real, name)

                loader.conn = FailLedger()
                try:
                    loader.load_micro_batch("candidate", records[events // 2:], quality_gate=DataQualityGate())
                except OSError:
                    pass
                else:
                    raise RuntimeError("fault injection did not execute")
                finally:
                    loader.conn = real
                after = (loader.core_event_count(), loader.total_amount_cents(), len(loader.fetch_batch_ledger()))
                require(after == before, "failed batch left partial promoted state")
                require(loader.fetch_dq_audit_log() == [], "failed transaction leaked a quality audit")
                loader.conn.close()
                loader = SQLWarehouseLoader(path, prefer_duckdb=prefer_duckdb)
                require((loader.core_event_count(), loader.total_amount_cents(), len(loader.fetch_batch_ledger())) == before,
                        "rollback did not survive reopen")
                retried = loader.load_micro_batch("candidate", records[events // 2:], quality_gate=DataQualityGate())
                replay = loader.load_micro_batch("candidate", records[events // 2:])
                require(retried.new_unique_events_inserted == events // 2 and replay.already_committed,
                        "retry/replay invariants failed")
                require(loader.core_event_count() == events and loader.total_amount_cents() == events * 123,
                        "row/amount conservation failed")
                require(loader.reconcile_checkpoint_offsets() == {0: events}, "checkpoint reconciliation failed")
                reports.append({"engine": loader.engine_name, "seed_rows": before[0],
                                "rows_after_failed_batch": after[0], "rollback_survived_reopen": True,
                                "unique_rows_after_retry": loader.core_event_count(),
                                "amount_cents_after_retry": loader.total_amount_cents(),
                                "idempotent_replay": replay.already_committed,
                                "ledger_next_offset": events})
            finally:
                loader.conn.close()
        reports[-1]["elapsed_seconds"] = round(time.perf_counter() - started, 6)
    return {"format_version": 1, "audit": "warehouse-micro-batch-atomicity", "events": events,
            "environment": {"platform": platform.platform(), "python": platform.python_version(),
                            "sqlite": sqlite3.sqlite_version},
            "engines": reports,
            "scope": "synthetic local failure/reopen/retry correctness audit, not production throughput or Kafka/SQL distributed atomicity"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    text = json.dumps(run_audit(args.events), indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as fh:
            fh.write(text)
    print(text, end="")
