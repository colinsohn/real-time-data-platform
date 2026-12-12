"""Real SQL rollback, retry, acknowledgement-loss and process-exit checks."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from rt_data_platform.contract import validate_raw_event
from rt_data_platform.data_quality import DataQualityGate, QualityPolicy
from rt_data_platform.kafka_log import PartitionedTopicLog
from rt_data_platform.warehouse import SQLWarehouseLoader, WarehouseTransactionStateError


def make_records(count=4):
    topic = PartitionedTopicLog("events.raw.v1", 1)
    for i in range(count):
        event, error = validate_raw_event({
            "schema_version": "1.0", "event_id": f"tx-{i}", "tenant_id": "atomic",
            "event_type": "payment_captured", "event_ts": "2026-12-09T00:00:00Z",
            "session_id": "s", "amount_cents": i + 1, "latency_ms": 1,
            "attributes": {"fixture": True},
        })
        if event is None or error is not None:
            raise RuntimeError("invalid fixture")
        topic.produce(event.tenant_id, event.to_dict(), event.event_ts_ms)
    return topic.poll_uncommitted("fixture")


class FaultConnection:
    def __init__(self, connection, marker, after=False, crash=False):
        self.connection, self.marker = connection, marker
        self.after, self.crash, self.fired = after, crash, False

    def execute(self, sql, *args, **kwargs):
        fail = not self.fired and self.marker in sql
        if fail:
            self.fired = True
            if self.after:
                self.connection.execute(sql, *args, **kwargs)
            if self.crash:
                os._exit(73)
            raise OSError("injected database failure")
        return self.connection.execute(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self.connection, name)


def snapshot(loader):
    tables = ("stg_telemetry_events", "core_telemetry_events", "mart_tenant_hourly_metrics",
              "batch_commit_ledger", "dq_audit_log")
    return {table: sorted(loader.conn.execute("SELECT * FROM " + table).fetchall(), key=repr)
            for table in tables}


class TestWarehouseTransactions(unittest.TestCase):
    def test_failures_rollback_all_tables_then_retry_and_replay(self):
        records = make_records()
        markers = ("INSERT INTO core_telemetry_events", "DELETE FROM mart_tenant_hourly_metrics",
                   "INSERT INTO batch_commit_ledger", "COMMIT")
        for duck in (True, False):
            for marker in markers:
                with self.subTest(duck=duck, marker=marker), tempfile.TemporaryDirectory() as tmp:
                    path = Path(tmp) / "warehouse.db"
                    loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                    loader.load_micro_batch("seed", records[:2])
                    before = snapshot(loader)
                    real = loader.conn
                    loader.conn = FaultConnection(real, marker)
                    with self.assertRaises(OSError):
                        loader.load_micro_batch("candidate", records[2:], quality_gate=DataQualityGate())
                    self.assertTrue(loader.conn.fired)
                    loader.conn = real
                    self.assertEqual(snapshot(loader), before)
                    loader.conn.close()
                    loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                    self.assertEqual(snapshot(loader), before)
                    result = loader.load_micro_batch("candidate", records[2:], quality_gate=DataQualityGate())
                    self.assertEqual(result.new_unique_events_inserted, 2)
                    self.assertEqual(loader.total_amount_cents(), 10)
                    self.assertEqual(loader.reconcile_checkpoint_offsets(), {0: 4})
                    self.assertTrue(loader.load_micro_batch("candidate", records[2:]).already_committed)
                    self.assertEqual(loader.core_event_count(), 4)
                    loader.conn.close()

    def test_quality_block_commits_audit_only_and_can_retry(self):
        for duck in (True, False):
            with self.subTest(duck=duck), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "warehouse.db"
                loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                result = loader.load_micro_batch("blocked", make_records(1),
                    quality_gate=DataQualityGate(QualityPolicy(max_single_amount_cents=0)))
                self.assertTrue(result.quality_blocked)
                self.assertEqual(result.next_offsets, {})
                loader.conn.close()
                loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                self.assertEqual(loader.core_event_count(), 0)
                self.assertEqual(loader.fetch_batch_ledger(), [])
                self.assertEqual(len(loader.fetch_dq_audit_log()), 1)
                self.assertEqual(loader.conn.execute("SELECT COUNT(*) FROM stg_telemetry_events").fetchone()[0], 0)
                self.assertEqual(loader.load_micro_batch("blocked", make_records(1)).new_unique_events_inserted, 1)
                loader.conn.close()

    def test_existing_caller_transaction_is_not_committed_or_rolled_back(self):
        for duck in (True, False):
            with self.subTest(duck=duck):
                loader = SQLWarehouseLoader(prefer_duckdb=duck)
                loader.conn.execute("BEGIN TRANSACTION")
                loader.conn.execute("CREATE TABLE caller_owned (value INTEGER)")
                with self.assertRaises(Exception):
                    loader.load_micro_batch("nested", make_records(1))
                loader.conn.execute("INSERT INTO caller_owned VALUES (7)")
                self.assertEqual(loader.conn.execute("SELECT value FROM caller_owned").fetchone()[0], 7)
                loader.conn.execute("ROLLBACK")
                self.assertEqual(loader.core_event_count(), 0)
                self.assertEqual(loader.load_micro_batch("normal", make_records(1)).new_unique_events_inserted, 1)
                loader.conn.close()

    def test_lost_commit_acknowledgement_requires_reopen_and_reconciliation(self):
        for duck in (True, False):
            with self.subTest(duck=duck), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "warehouse.db"
                loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                real = loader.conn
                loader.conn = FaultConnection(real, "COMMIT", after=True)
                with self.assertRaises(WarehouseTransactionStateError):
                    loader.load_micro_batch("ack-lost", make_records(1))
                with self.assertRaises(WarehouseTransactionStateError):
                    loader.load_micro_batch("do-not-continue", make_records(1))
                real.close()
                reopened = SQLWarehouseLoader(path, prefer_duckdb=duck)
                self.assertEqual(reopened.core_event_count(), 1)
                self.assertEqual(reopened.reconcile_checkpoint_offsets(), {0: 1})
                self.assertTrue(reopened.load_micro_batch("ack-lost", make_records(1)).already_committed)
                reopened.conn.close()

    def test_pipeline_advances_log_offsets_only_after_sql_commit(self):
        from rt_data_platform.pipeline import StreamingPipeline
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pipeline = StreamingPipeline(num_partitions=1, storage_dir=root / "log", db_path=root / "db")
            for record in make_records():
                pipeline.raw_topic.produce(record.key, record.value, record.timestamp_ms)
            pipeline.process_next_micro_batch(max_records=2, batch_id="seed")
            real = pipeline.warehouse.conn
            pipeline.warehouse.conn = FaultConnection(real, "INSERT INTO batch_commit_ledger")
            with self.assertRaises(OSError):
                pipeline.process_next_micro_batch(max_records=2, batch_id="candidate")
            self.assertEqual(pipeline.warehouse.core_event_count(), 2)
            self.assertEqual(pipeline.raw_topic.committed_offset(pipeline.consumer_group, 0), 2)
            self.assertEqual(len(pipeline.warehouse.fetch_batch_ledger()), 1)
            pipeline.warehouse.conn = real
            pipeline.process_next_micro_batch(max_records=2, batch_id="candidate")
            self.assertEqual(pipeline.warehouse.core_event_count(), 4)
            self.assertEqual(pipeline.raw_topic.committed_offset(pipeline.consumer_group, 0), 4)
            pipeline.warehouse.conn.close()

    def test_actual_process_exit_before_ledger_rolls_back_promoted_rows(self):
        root = Path(__file__).resolve().parents[1]
        script = '''
from pathlib import Path
import sys
from test_warehouse_transactions import make_records, FaultConnection
from rt_data_platform.warehouse import SQLWarehouseLoader
loader = SQLWarehouseLoader(Path(sys.argv[1]), prefer_duckdb=sys.argv[2] == "True")
loader.conn = FaultConnection(loader.conn, "INSERT INTO batch_commit_ledger", crash=True)
loader.load_micro_batch("killed", make_records()[2:])
'''
        for duck in (True, False):
            with self.subTest(duck=duck), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "warehouse.db"
                loader = SQLWarehouseLoader(path, prefer_duckdb=duck)
                loader.load_micro_batch("seed", make_records()[:2])
                before = snapshot(loader)
                loader.conn.close()
                env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(root / "src"), str(root / "tests")]))
                child = subprocess.run([sys.executable, "-B", "-c", script, str(path), str(duck)],
                                       env=env, timeout=30)
                self.assertEqual(child.returncode, 73)
                reopened = SQLWarehouseLoader(path, prefer_duckdb=duck)
                self.assertEqual(snapshot(reopened), before)
                self.assertEqual(reopened.load_micro_batch("killed", make_records()[2:]).new_unique_events_inserted, 2)
                self.assertEqual(reopened.total_amount_cents(), 10)
                reopened.conn.close()
