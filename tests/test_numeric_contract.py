"""Malformed numeric events must quarantine before reaching typed SQL storage."""
import json
import math
import unittest
from rt_data_platform.contract import validate_raw_event


class NumericContractTests(unittest.TestCase):
    def event(self, **changes):
        return dict(event_id='numeric',tenant_id='tenant',event_type='api_request',
                    event_ts='2026-12-11T00:00:00Z',session_id='session',**changes)

    def test_nonfinite_and_overflow_latency_quarantined(self):
        for value in (float('nan'),float('inf'),-float('inf'),10**400,True,-1):
            payload = self.event(latency_ms=value)
            for raw in (payload,json.dumps(payload),json.dumps(payload).encode()):
                with self.subTest(value=str(value)[:20],kind=type(raw).__name__):
                    event,error=validate_raw_event(raw,ingested_at_ms=123)
                    self.assertIsNone(event)
                    self.assertEqual(error.reason_code,'INVALID_LATENCY_MS')
                    self.assertTrue(error.replay_eligible)

    def test_amount_fits_declared_signed_int64(self):
        for amount in (-1,True,2**63,10**400):
            event,error=validate_raw_event(self.event(amount_cents=amount),ingested_at_ms=123)
            self.assertIsNone(event)
            self.assertEqual(error.reason_code,'INVALID_AMOUNT_CENTS')
        for amount in (0,2**63-1):
            event,error=validate_raw_event(self.event(amount_cents=amount),ingested_at_ms=123)
            self.assertIsNone(error)
            self.assertEqual(event.amount_cents,amount)

    def test_finite_latency_and_rounding_preserved(self):
        for value in (0,1,1.23456,1e300):
            event,error=validate_raw_event(self.event(latency_ms=value),ingested_at_ms=123)
            self.assertIsNone(error)
            self.assertTrue(math.isfinite(event.latency_ms))
            self.assertEqual(event.latency_ms,round(float(value),3))
