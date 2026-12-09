"""Ownership, revocation ordering, rollback and persisted-offset integration."""
from pathlib import Path
import tempfile
import threading
import unittest

from rt_data_platform.consumer_group import ConsumerGroupSimulator, StaleAssignmentError
from rt_data_platform.kafka_log import PartitionedTopicLog
from scripts.rebalance_demo import run_audit


def noop(lease, revoked):
    pass


class TestConsumerGroup(unittest.TestCase):
    def balanced(self, group, partitions):
        assignments = [set(v.partitions) for v in group.snapshot().values()]
        flattened = [p for parts in assignments for p in parts]
        self.assertEqual(len(flattened), len(set(flattened)))
        if assignments:
            self.assertEqual(set(flattened), set(range(partitions)))
            self.assertLessEqual(max(map(len, assignments)) - min(map(len, assignments)), 1)

    def test_sticky_minimal_join_and_leave(self):
        for partitions in range(1, 9):
            group = ConsumerGroupSimulator(PartitionedTopicLog("events", partitions), "group")
            for member in ("a", "b", "c", "d"):
                old = group.snapshot()
                group.join(member, noop)
                new = group.snapshot()
                self.balanced(group, partitions)
                moved = sum(len(set(v.partitions) - set(new[m].partitions)) for m, v in old.items())
                self.assertEqual(moved, len(new[member].partitions) if old else 0)
            for member in ("b", "d", "c", "a"):
                old = group.snapshot()
                group.leave(member)
                self.balanced(group, partitions)
                for m, lease in group.snapshot().items():
                    self.assertTrue(set(old[m].partitions).issubset(lease.partitions))

    def test_old_generation_and_unowned_commit_rejected(self):
        topic = PartitionedTopicLog("events", 2)
        for p in range(2):
            topic.produce("key", {}, 0, p)
        group = ConsumerGroupSimulator(topic, "group")
        old = group.join("a", noop)
        group.join("b", noop)
        for action in (lambda: group.poll(old), lambda: group.commit_offsets(old, {0: 1})):
            with self.assertRaises(StaleAssignmentError):
                action()
        current = group.assignment("a")
        with self.assertRaises(ValueError):
            group.commit_offsets(current, {0: 1, 1: 1})
        self.assertEqual(topic.committed_offset("group", 0), 0)
        self.assertEqual({r.partition for r in group.poll(group.assignment("b"))}, {1})

    def test_flush_precedes_transfer_and_can_commit_old_generation(self):
        topic = PartitionedTopicLog("events", 2)
        topic.produce("key", {}, 0, 1)
        group = ConsumerGroupSimulator(topic, "group")
        observed = []

        def flush(lease, revoked):
            self.assertEqual(set(group.snapshot()), {"a"})
            self.assertEqual(revoked, (1,))
            with self.assertRaises(RuntimeError):
                group.poll(lease)
            with self.assertRaises(RuntimeError):
                group.join("nested", noop)
            group.commit_offsets(lease, {1: 1})
            observed.append("flushed")

        group.join("a", flush)
        group.join("b", noop)
        self.assertEqual(observed, ["flushed"])
        self.assertEqual(group.poll(group.assignment("b")), [])

    def test_hook_failure_keeps_ownership_but_not_durable_side_effects(self):
        topic = PartitionedTopicLog("events", 2)
        topic.produce("key", {}, 0, 1)
        group = ConsumerGroupSimulator(topic, "group")
        fail = True

        def flush(lease, revoked):
            group.commit_offsets(lease, {1: 1})
            if fail:
                raise OSError("flush response lost")

        old = group.join("a", flush)
        with self.assertRaises(OSError):
            group.join("b", noop)
        self.assertEqual(group.snapshot(), {"a": old})
        self.assertEqual(topic.committed_offset("group", 1), 1)
        fail = False
        group.join("b", noop)
        self.assertEqual(group.poll(group.assignment("b")), [])

    def test_restart_fences_old_coordinator_and_preserves_offsets(self):
        with tempfile.TemporaryDirectory() as tmp:
            topic = PartitionedTopicLog("events", 1, Path(tmp))
            topic.produce("key", {}, 0)
            first = ConsumerGroupSimulator(topic, "group")
            old = first.join("a", noop)
            first.commit_offsets(old, {0: 1})
            restarted = ConsumerGroupSimulator(PartitionedTopicLog("events", 1, Path(tmp)), "group")
            current = restarted.join("a", noop)
            with self.assertRaises(StaleAssignmentError):
                restarted.commit_offsets(old, {0: 1})
            self.assertEqual(restarted.poll(current), [])

    def test_invalid_membership_and_subset_polling(self):
        topic = PartitionedTopicLog("events", 2)
        group = ConsumerGroupSimulator(topic, "group")
        with self.assertRaises(ValueError):
            group.join("", noop)
        with self.assertRaises(ValueError):
            group.join("a", None)
        group.join("a", noop)
        for action in (lambda: group.join("a", noop), lambda: group.leave("unknown")):
            with self.assertRaises(ValueError):
                action()
        for selection in ((0, 0), (-1,), (2,), (True,), ("0",)):
            with self.assertRaises(ValueError):
                topic.poll_uncommitted("group", partitions=selection)
        self.assertEqual(topic.poll_uncommitted("group", partitions=()), [])

    def test_concurrent_old_commit_waits_for_handoff_then_is_fenced(self):
        group = ConsumerGroupSimulator(PartitionedTopicLog("events", 2), "group")
        entered, release, attempting = threading.Event(), threading.Event(), threading.Event()
        results = []

        def flush(lease, revoked):
            entered.set()
            if not release.wait(5):
                raise RuntimeError("test hook timeout")

        old = group.join("a", flush)
        def rebalance():
            try:
                group.join("b", noop)
                results.append("joined")
            except Exception as error:
                results.append(type(error).__name__)

        def stale_commit():
            attempting.set()
            try:
                group.commit_offsets(old, {})
                results.append("unexpected commit")
            except StaleAssignmentError:
                results.append("fenced")

        joining = threading.Thread(target=rebalance)
        committing = threading.Thread(target=stale_commit)
        joining.start()
        try:
            self.assertTrue(entered.wait(2))
            committing.start()
            self.assertTrue(attempting.wait(2))
        finally:
            release.set()
            joining.join(5)
            if committing.ident is not None:
                committing.join(5)
        self.assertFalse(joining.is_alive())
        self.assertFalse(committing.is_alive())
        self.assertCountEqual(results, ["joined", "fenced"])

    def test_disk_log_sql_handoffs_conserve_rows_and_cents(self):
        report = run_audit(80)
        self.assertEqual(report["verification"]["warehouse_unique_events"], 80)
        self.assertEqual(report["verification"]["total_amount_cents"], 3240)
        self.assertEqual(report["verification"]["consumer_lag_after_restart"], 0)
        self.assertTrue(report["verification"]["stale_commit_rejected"])
        self.assertTrue(any(row["records_flushed"] for row in report["revocations"]))
