"""Columnar/reference conservation, real rollback and view-lifetime regressions."""
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from rt_data_platform.data_quality import DataQualityGate
from rt_data_platform.kafka_log import PartitionedTopicLog
from rt_data_platform.warehouse import SQLWarehouseLoader, WarehouseTransactionStateError
from scripts.staging_benchmark import fixture, semantic_state
from tests.test_warehouse_transactions import FaultConnection, snapshot


def staging_views(loader):
    return loader.conn.execute("SELECT view_name FROM duckdb_views() WHERE starts_with(view_name, '_rt_stage_')").fetchall()


class VectorizedStagingTests(unittest.TestCase):
    def test_exact_core_mart_and_ledger_conservation_across_chunk_boundaries(self):
        for count in (4, 249, 250, 251, 777):
            records = fixture(count)
            # Duplicate IDs cross the reference path's chunk boundaries.
            records += records[:max(1, count // 10)]
            states = []
            for duck, mode in ((True, "values"), (True, "arrow"), (False, "arrow")):
                with self.subTest(count=count, duck=duck, mode=mode), tempfile.TemporaryDirectory() as t:
                    loader = SQLWarehouseLoader(Path(t) / "warehouse.db", prefer_duckdb=duck, duckdb_staging=mode)
                    try:
                        loaded = loader.load_micro_batch("candidate", records, quality_gate=DataQualityGate())
                        self.assertFalse(loaded.quality_blocked)
                        self.assertEqual(loader.core_event_count(), count)
                        self.assertEqual(loader.total_amount_cents(), count * 123)
                        state = semantic_state(loader)
                        self.assertTrue(loader.load_micro_batch("candidate", records).already_committed)
                        self.assertEqual(semantic_state(loader), state)
                        states.append(state)
                        if duck:
                            self.assertEqual(staging_views(loader), [])
                    finally:
                        loader.conn.close()
            self.assertEqual(states[0], states[1])
            self.assertEqual(states[0], states[2])

    def test_sqlite_does_not_require_arrow_and_arrow_has_no_silent_error_fallback(self):
        records = fixture(4)
        with patch.dict(sys.modules, {"pyarrow": None}):
            sqlite = SQLWarehouseLoader(prefer_duckdb=False)
            try:
                self.assertEqual(sqlite.staging_backend, "values")
                sqlite.load_micro_batch("ok", records)
                self.assertEqual(sqlite.core_event_count(), 4)
            finally:
                sqlite.conn.close()
            duck = SQLWarehouseLoader()
            try:
                with self.assertRaises(ImportError):
                    duck.load_micro_batch("no-arrow", records)
                self.assertEqual(duck.core_event_count(), 0)
                self.assertEqual(duck.fetch_batch_ledger(), [])
            finally:
                duck.conn.close()
        with self.assertRaises(ValueError):
            SQLWarehouseLoader(duckdb_staging="unknown")

    def test_failed_insert_and_lost_registration_ack_cleanup_and_retry(self):
        records = fixture(251)
        for fault in ("before-insert", "after-insert", "register-ack"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as t:
                loader = SQLWarehouseLoader(Path(t) / "db.duckdb")
                before = snapshot(loader)
                real = loader.conn
                if fault == "register-ack":
                    class LostRegisterAck:
                        def register(self, name, table):
                            real.register(name, table)
                            raise OSError("injected registration acknowledgement loss")
                        def __getattr__(self, name):
                            return getattr(real, name)
                    loader.conn = LostRegisterAck()
                else:
                    loader.conn = FaultConnection(real, "INSERT INTO stg_telemetry_events", after=fault == "after-insert")
                try:
                    with self.assertRaises(OSError):
                        loader.load_micro_batch("candidate", records)
                finally:
                    loader.conn = real
                self.assertEqual(snapshot(loader), before)
                self.assertEqual(staging_views(loader), [])
                self.assertFalse(loader._transaction_broken)
                self.assertEqual(loader.load_micro_batch("candidate", records).new_unique_events_inserted, 251)
                loader.conn.close()

    def test_cleanup_failure_poisoning_requires_reopen(self):
        records = fixture(4)
        with tempfile.TemporaryDirectory() as t:
            path = Path(t) / "db.duckdb"
            loader = SQLWarehouseLoader(path)
            real = loader.conn
            class FailCleanup:
                def unregister(self, name):
                    raise OSError("injected cleanup failure")
                def __getattr__(self, name):
                    return getattr(real, name)
            loader.conn = FailCleanup()
            with self.assertRaises(WarehouseTransactionStateError):
                loader.load_micro_batch("candidate", records)
            loader.conn = real
            self.assertTrue(loader._transaction_broken)
            self.assertEqual(loader.core_event_count(), 0)
            self.assertEqual(loader.fetch_batch_ledger(), [])
            with self.assertRaises(WarehouseTransactionStateError):
                loader.load_micro_batch("candidate", records)
            real.close()
            reopened = SQLWarehouseLoader(path)
            try:
                self.assertEqual(staging_views(reopened), [])
                self.assertEqual(reopened.load_micro_batch("candidate", records).new_unique_events_inserted, 4)
            finally:
                reopened.conn.close()

    def test_exact_large_integer_and_unicode_and_quality_block(self):
        records = fixture(4)
        value = {**records[0].value, "event_id": "한글'; --", "tenant_id": "租戶", "amount_cents": 2 ** 53 + 3}
        extreme = PartitionedTopicLog("fixture.large", 1).produce(value["tenant_id"], value, records[0].timestamp_ms)
        for mode in ("values", "arrow"):
            with self.subTest(mode=mode):
                loader = SQLWarehouseLoader(duckdb_staging=mode)
                try:
                    loader.load_micro_batch("large", [extreme])
                    row = loader.conn.execute("SELECT event_id, tenant_id, amount_cents FROM core_telemetry_events").fetchone()
                    self.assertEqual(row, (value["event_id"], value["tenant_id"], 2 ** 53 + 3))
                    result = loader.load_micro_batch("blocked", records, quality_gate=DataQualityGate())
                    # The high amount is only in the baseline; normal new rows
                    # are valid. Then an all-duplicate batch must be blocked.
                    self.assertFalse(result.quality_blocked)
                    before = loader.core_event_count()
                    blocked = loader.load_micro_batch("duplicate", records, quality_gate=DataQualityGate())
                    self.assertTrue(blocked.quality_blocked)
                    self.assertEqual(blocked.next_offsets, {})
                    self.assertEqual(loader.core_event_count(), before)
                    self.assertEqual(staging_views(loader), [])
                finally:
                    loader.conn.close()
