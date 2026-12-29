"""Local contract checks; these do not substitute for the real-broker CI job."""
from collections import Counter
import json
from types import SimpleNamespace
import unittest

from scripts.broker_smoke import check_coordinates, collect, fixture, normalize_message


class BrokerSmokeContractTests(unittest.TestCase):
    def message(self, payload, offset=7):
        return SimpleNamespace(topic="input", partition=1, offset=offset,
                               key=b"tenant-0", value=json.dumps(payload).encode())

    def test_broker_coordinates_and_existing_schema_are_preserved(self):
        payloads = fixture(120)
        self.assertEqual(len(payloads), 135)
        ids = Counter(p.get("event_id") for p in payloads if "event_id" in p)
        self.assertEqual(len(ids), 120)
        self.assertEqual(sum(n - 1 for n in ids.values()), 12)
        record, error = normalize_message(self.message(payloads[0]))
        self.assertIsNone(error)
        self.assertEqual((record.topic, record.partition, record.offset), ("input", 1, 7))
        self.assertEqual(record.value["amount_cents"], 123)
        self.assertTrue(record.verify_crc())
        record, error = normalize_message(self.message(payloads[-1]))
        self.assertIsNone(record)
        self.assertEqual(error["source_offset"], 7)
        self.assertEqual(error["error"]["reason_code"], "MISSING_REQUIRED_FIELD")
        for count in (0, 11, 13, 10002, True, 12.0):
            with self.assertRaises(ValueError):
                fixture(count)

    def test_missing_duplicate_and_wrong_topic_coordinates_fail_closed(self):
        messages = [SimpleNamespace(topic="input", partition=0, offset=i) for i in range(2)]
        check_coordinates(messages, "input", {0: 2})
        for bad in (messages[:1], messages + messages[:1], messages[::-1][:1]):
            with self.assertRaises(RuntimeError):
                check_coordinates(bad, "input", {0: 2})
        with self.assertRaises(RuntimeError):
            check_coordinates(messages, "other", {0: 2})

    def test_broker_poll_timeout_does_not_pass_with_partial_input(self):
        class Empty:
            def poll(self, **kwargs):
                return {}
        with self.assertRaises(RuntimeError):
            collect(Empty(), 1, timeout=0)
