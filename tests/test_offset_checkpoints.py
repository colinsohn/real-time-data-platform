"""Fault-injection coverage for single-writer offset checkpoint publication."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from rt_data_platform.kafka_log import OffsetCommitDurabilityError, PartitionedTopicLog


class TestOffsetCheckpoints(unittest.TestCase):
    def make_log(self, directory):
        log = PartitionedTopicLog("events", 2, directory)
        for partition in range(2):
            for i in range(2):
                log.produce("key", {"i": i}, i, explicit_partition=partition)
        log.commit_offsets("group", {0: 0, 1: 0})
        return log

    def assert_offsets(self, log, directory, expected):
        restarted = PartitionedTopicLog("events", 2, directory)
        for partition, offset in expected.items():
            self.assertEqual(log.committed_offset("group", partition), offset)
            self.assertEqual(restarted.committed_offset("group", partition), offset)

    def test_invalid_later_partition_does_not_partially_commit(self):
        for directory_backed in (False, True):
            with self.subTest(directory_backed=directory_backed), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp) if directory_backed else None
                log = self.make_log(directory)
                for candidate in ({0: 1, 2: 1}, {0: 1, 1: 3}, {0: 1, 1: -1}):
                    with self.assertRaises(ValueError):
                        log.commit_offsets("group", candidate)
                    self.assert_offsets(log, directory, {0: 0, 1: 0})
                with self.assertRaises(ValueError):
                    log.commit_offsets("new-group", {0: 1, 2: 1})
                self.assertNotIn("new-group", log._committed_offsets)

    def test_pre_replace_failures_preserve_snapshot_and_memory(self):
        for failure in ("write", "fsync", "replace"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                log = self.make_log(directory)
                snapshot = directory / "events-offsets.json"
                before = snapshot.read_bytes()
                target = {"write": "json.dump", "fsync": "os.fsync", "replace": "os.replace"}[failure]
                with patch("rt_data_platform.kafka_log." + target, side_effect=OSError("injected")):
                    with self.assertRaises(OSError):
                        log.commit_offsets("group", {0: 1, 1: 1})
                self.assertEqual(snapshot.read_bytes(), before)
                self.assert_offsets(log, directory, {0: 0, 1: 0})
                self.assertEqual(list(directory.glob("*.tmp")), [])
                log.commit_offsets("group", {0: 1, 1: 1})
                self.assert_offsets(log, directory, {0: 1, 1: 1})

    def test_directory_sync_failure_reports_visible_commit(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = self.make_log(directory)
            real_fsync = os.fsync
            calls = 0

            def fail_second(fd):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise OSError("directory sync failed")
                return real_fsync(fd)

            with patch("rt_data_platform.kafka_log.os.fsync", side_effect=fail_second):
                with self.assertRaisesRegex(OffsetCommitDurabilityError, "Offsets committed"):
                    log.commit_offsets("group", {0: 1, 1: 2})
            self.assert_offsets(log, directory, {0: 1, 1: 2})
            log.commit_offsets("group", {0: 1, 1: 2})
            self.assert_offsets(log, directory, {0: 1, 1: 2})

    def test_other_groups_and_monotonic_offsets_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = self.make_log(directory)
            log.commit_offsets("other", {0: 2})
            log.commit_offsets("group", {0: 2, 1: 1})
            log.commit_offsets("group", {0: 0})
            self.assert_offsets(log, directory, {0: 2, 1: 1})
            self.assertEqual(PartitionedTopicLog("events", 2, directory).committed_offset("other", 0), 2)
            self.assertEqual(log.consumer_lag("group"), {0: 0, 1: 1})

    def test_process_exit_around_replace_recovers_whole_snapshot(self):
        # Exit for real at the publication boundary; do not merely throw an exception.
        for after_replace in (False, True):
            with self.subTest(after_replace=after_replace), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                self.make_log(directory)
                script = '''
import os, sys
from pathlib import Path
from unittest.mock import patch
from rt_data_platform.kafka_log import PartitionedTopicLog
log = PartitionedTopicLog("events", 2, Path(sys.argv[1]))
real_replace = os.replace
def crash(source, destination):
    if sys.argv[2] == "True":
        real_replace(source, destination)
    os._exit(73)
with patch("rt_data_platform.kafka_log.os.replace", side_effect=crash):
    log.commit_offsets("group", {0: 1, 1: 2})
'''
                env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"))
                child = subprocess.run([sys.executable, "-B", "-c", script, tmp, str(after_replace)], env=env, timeout=20)
                self.assertEqual(child.returncode, 73)
                restarted = PartitionedTopicLog("events", 2, directory)
                expected = {0: 1, 1: 2} if after_replace else {0: 0, 1: 0}
                self.assert_offsets(restarted, directory, expected)
                self.assertEqual(json.loads((directory / "events-offsets.json").read_text())["group"],
                                 {str(k): v for k, v in expected.items()})
                # A leftover staging file from the killed process must be ignored.
                restarted.commit_offsets("group", {0: 2, 1: 2})
                self.assert_offsets(restarted, directory, {0: 2, 1: 2})
