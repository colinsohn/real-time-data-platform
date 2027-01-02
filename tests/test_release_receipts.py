"""Failure receipts must remain readable and never claim successful verification."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/verify_release.py'


class ReleaseReceiptTests(unittest.TestCase):
    def test_real_missing_dependencies_without_site_packages(self):
        with tempfile.TemporaryDirectory() as tmp:
            receipt = Path(tmp) / 'receipt.json'
            result = subprocess.run([sys.executable, '-S', str(SCRIPT), '--output', str(receipt)],
                                    capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            data = json.loads(receipt.read_text())
            self.assertEqual(data['status'], 'failed')
            self.assertEqual(data['steps'], [])
            self.assertEqual(data['failure']['phase'], 'dependencies')
            before = receipt.read_bytes()
            again = subprocess.run([sys.executable, '-S', str(SCRIPT), '--output', str(receipt)],
                                   capture_output=True, timeout=10)
            self.assertNotEqual(again.returncode, 0)
            self.assertEqual(before, receipt.read_bytes())

    def test_failure_after_completed_step_preserves_evidence(self):
        spec = importlib.util.spec_from_file_location('verification_under_test', SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        ok = subprocess.CompletedProcess([], 0, stdout=b'completed first gate')
        errors = [subprocess.TimeoutExpired(['python'], 180), OSError('cannot launch'),
                  subprocess.CompletedProcess([], 7, stdout=b'failed gate')]
        for error in errors:
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as tmp:
                receipt = Path(tmp) / 'receipt.json'
                with patch.object(sys, 'argv', ['verify', '--output', str(receipt)]), \
                     patch.object(module, 'version', return_value='test'), \
                     patch.object(module.subprocess, 'run', side_effect=[ok, error]) as run:
                    with self.assertRaises(Exception):
                        module.main()
                data = json.loads(receipt.read_text())
                self.assertEqual(data['status'], 'failed')
                self.assertEqual(data['steps'][0]['returncode'], 0)
                self.assertEqual(data['failure']['phase'], 'unittest')
                self.assertEqual(run.call_count, 2)
                if isinstance(error, subprocess.TimeoutExpired):
                    self.assertEqual(data['failure']['timeout_seconds'], 180)
                if isinstance(error, subprocess.CompletedProcess):
                    self.assertEqual(data['steps'][1]['returncode'], 7)

    def test_cleanup_failure_after_all_gates_never_reports_passed(self):
        spec = importlib.util.spec_from_file_location('cleanup_under_test', SCRIPT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as tmp:
            class CleanupFailure:
                def __enter__(self):
                    return tmp
                def __exit__(self, *args):
                    raise OSError('synthetic cleanup failure')
            receipt = Path(tmp)/'receipt.json'
            ok = subprocess.CompletedProcess([],0,stdout=b'gate passed')
            with patch.object(sys,'argv',['verify','--output',str(receipt)]), \
                 patch.object(module,'version',return_value='test'), \
                 patch.object(module.tempfile,'TemporaryDirectory',return_value=CleanupFailure()), \
                 patch.object(module.subprocess,'run',return_value=ok) as run:
                with self.assertRaises(OSError):
                    module.main()
            data = json.loads(receipt.read_text())
            self.assertEqual(run.call_count,7)
            self.assertEqual(len(data['steps']),7)
            self.assertTrue(all(s['returncode']==0 for s in data['steps']))
            self.assertEqual(data['status'],'failed')
            self.assertEqual(data['failure']['phase'],'cleanup')
            self.assertEqual(data['failure']['error_type'],'OSError')
