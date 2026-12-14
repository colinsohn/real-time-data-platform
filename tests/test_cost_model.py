"""Independent arithmetic boundaries and fail-closed offline model checks."""
from decimal import Decimal as D
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from rt_data_platform.cost_model import Workload, estimate, load_rates
from scripts.ingestion_cost_audit import ROOT, SNAPSHOT, run_audit


class CostModelTests(unittest.TestCase):
    def setUp(self):
        self.rates, _ = load_rates(SNAPSHOT)

    def model(self, **kwargs):
        return estimate(Workload(**kwargs), self.rates)

    def test_account_free_allowance_boundary_and_other_usage(self):
        for volume, expected in [(0, "0"), (2048, "0"), (2049, "0.025"), (10240, "204.8")]:
            r = self.model(bq_billable_gib_per_month=volume)
            self.assertEqual(D(r["storage_write"]["ingestion_component_usd"]), D(expected))
        r = self.model(bq_billable_gib_per_month=2048, other_account_write_gib=1024)
        self.assertEqual(D(r["storage_write"]["ingestion_component_usd"]), D("25.6"))
        r = self.model(bq_billable_gib_per_month=1, other_account_write_gib=5000)
        self.assertEqual(D(r["storage_write"]["ingestion_component_usd"]), D("0.025"))
        # Compressing Parquet does not reduce the API's billable representation.
        self.assertEqual(self.model(parquet_fraction_of_bq_bytes="0.1")["storage_write"],
                         self.model(parquet_fraction_of_bq_bytes="0.5")["storage_write"])

    def test_gib_units_object_rounding_partial_batch_and_fanout(self):
        args = dict(bq_billable_gib_per_month=1, parquet_fraction_of_bq_bytes=1,
                    interval_seconds=2592000)
        one, two = self.model(**args)["gcs_batch"], self.model(**args, tables=2)["gcs_batch"]
        self.assertEqual((one["objects"], two["objects"]), (16, 16)) # 1 GiB / 64 MiB
        self.assertEqual((one["load_attempts"], two["load_attempts"]), (1, 2))
        tiny = self.model(bq_billable_gib_per_month="0.00000095367431640625",
                          parquet_fraction_of_bq_bytes=1, interval_seconds=1000000)["gcs_batch"]
        self.assertEqual(tiny["objects"], 3) # Two full intervals + one partial interval.
        self.assertEqual((tiny["class_a_operations"], tiny["class_b_operations"]), (6, 6))

    def test_hourly_storage_soft_delete_and_operation_components(self):
        r = self.model(bq_billable_gib_per_month=1, parquet_fraction_of_bq_bytes="0.5",
                       interval_seconds=2592000)["gcs_batch"]
        self.assertEqual(D(r["storage_component_usd"]), D("0.002630112")) # 0.5 GiB *192h *rate
        self.assertEqual(D(r["class_a_component_usd"]), D("0.000045")) # Eight PUTs +one LIST
        self.assertEqual(D(r["class_b_component_usd"]), D("0.0000064"))
        self.assertEqual(D(r["included_components_usd"]), D("0.002681512"))
        no_soft = self.model(bq_billable_gib_per_month=1, parquet_fraction_of_bq_bytes="0.5",
                             interval_seconds=2592000, soft_delete_retention_hours=0)["gcs_batch"]
        self.assertEqual(D(no_soft["storage_component_usd"]), D("0.000328764"))

    def test_load_retry_quota_fanout_latency_and_serial_budget(self):
        r = self.model(interval_seconds=60)["gcs_batch"]
        self.assertEqual(r["daily_attempts_per_table_envelope"], 1440)
        self.assertEqual(D(r["assumed_uniform_arrival_p95_seconds_if_no_queue"]), D(87))
        self.assertTrue(r["within_all_modeled_constraints"])
        self.assertTrue(self.model(interval_seconds=60, other_table_jobs_per_day=60)["gcs_batch"]["table_daily_budget_within_snapshot"])
        self.assertFalse(self.model(interval_seconds=60, other_table_jobs_per_day=61)["gcs_batch"]["table_daily_budget_within_snapshot"])
        retry = self.model(interval_seconds=60, max_load_attempts=2)["gcs_batch"]
        self.assertEqual(retry["daily_attempts_per_table_envelope"], 2880)
        self.assertFalse(retry["table_daily_budget_within_snapshot"])
        self.assertFalse(self.model(interval_seconds=60, tables=100)["gcs_batch"]["project_daily_budget_within_snapshot"])
        self.assertFalse(self.model(interval_seconds=300)["gcs_batch"]["assumed_sla_met"])
        self.assertFalse(self.model(interval_seconds=10)["gcs_batch"]["assumed_serial_load_budget_sustainable"])

    def test_empty_input_has_no_phantom_objects_costs_or_latency(self):
        r = self.model(bq_billable_gib_per_month=0, interval_seconds=1, tables=100, max_load_attempts=100)
        b = r["gcs_batch"]
        self.assertEqual((b["objects"], b["load_attempts"]), (0, 0))
        self.assertEqual(D(b["included_components_usd"]), 0)
        self.assertIsNone(b["assumed_uniform_arrival_p95_seconds_if_no_queue"])
        self.assertTrue(b["within_all_modeled_constraints"])

    def test_invalid_inputs_and_missing_rate_provenance_rejected(self):
        for args in [dict(tables=True), dict(interval_seconds=0), dict(interval_seconds=60.0),
                     dict(bq_billable_gib_per_month="NaN"), dict(bq_billable_gib_per_month="Infinity"),
                     dict(live_retention_hours=-1), dict(parquet_fraction_of_bq_bytes=0),
                     dict(billing_month_days=32), dict(max_load_attempts=0)]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                Workload(**args)
        with self.assertRaises(TypeError):
            Workload(unknown_region="somewhere")
        for change in [{"currency": "EUR"}, {"region": "us"}, {"gcs_class_a_usd_per_1000": "-1"},
                       {"sources": []}, {"verified_on_pacific": "not-a-date"}]:
            with tempfile.TemporaryDirectory() as t:
                p = Path(t) / "rates.json"
                p.write_text(json.dumps({**self.rates, **change}))
                with self.assertRaises(ValueError):
                    load_rates(p)

    def test_offline_deterministic_sweep_and_output_preservation(self):
        with patch.object(socket, "socket", side_effect=AssertionError("network forbidden")):
            first, second = run_audit(), run_audit()
        self.assertEqual(first, second)
        self.assertEqual(len(first["scenarios"]), 36)
        with tempfile.TemporaryDirectory() as t:
            p = Path(t) / "receipt.json"
            p.write_text("preserve existing evidence")
            result = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/ingestion_cost_audit.py"),
                                     "--output", str(p)], capture_output=True, text=True,
                                    env={**os.environ, "PYTHONPATH": str(ROOT / "src")})
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("FileExistsError", result.stderr)
            self.assertEqual(p.read_text(), "preserve existing evidence")
            workload = Path(t) / "workload.json"
            workload.write_text(json.dumps({"bq_billable_gib_per_month": 2049}))
            fresh = Path(t) / "fresh.json"
            result = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/ingestion_cost_audit.py"),
                                     "--workload", str(workload), "--output", str(fresh)],
                                    capture_output=True, text=True,
                                    env={**os.environ, "PYTHONPATH": str(ROOT / "src")})
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(D(json.loads(fresh.read_text())["scenario"]["storage_write"]["ingestion_component_usd"]), D("0.025"))
