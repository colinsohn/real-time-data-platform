"""Synthetic receipt fixtures test rejection logic; real broker evidence comes only from CI."""
import importlib.util
import json
import subprocess
import sys
import tempfile
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('release_acceptance', Path(__file__).resolve().parents[1] / 'scripts/release_acceptance.py')
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)
SHA = 'a' * 40


def fixtures():
    local = {'schema_version':1, 'status':'passed', 'source_commit':SHA,
             'steps':[{'name':s,'returncode':0,'elapsed_seconds':1.0,'output_sha256':'b'*64} for s in gate.STEPS]}
    broker = {'format_version':1, 'audit':'real-broker-sql-restart-replay', 'status':'passed',
              'source_commit':SHA, 'unique_valid_events':120, 'duplicate_valid_inputs':12,
              'invalid_inputs':3, 'input_records':135, 'partitions':3,'unique_rows':120,
              'amount_cents':14760, 'sql_rollback_verified':True,'ledger_replay_already_committed':True,
              'pre_commit_restart_redelivered':135,'post_commit_restart_redelivered':0,
              'dlq_records':6,'dlq_unique_source_records':3,'dlq_delivery_multiplicities':[2,2,2],
              'next_offsets':{'0':66,'1':35,'2':34},
              'input_sha256':'713a7fbd9f3881cc49d7f3d2a137ab8c226a78be3199e54b427336c3729180f2',
              'environment':{'sql_engine':'duckdb','sql_staging_backend':'arrow'}}
    return local, broker


class ReleaseAcceptanceTests(unittest.TestCase):
    def test_technical_pass_cannot_authorize_release(self):
        local, broker = fixtures()
        result = gate.validate(local, broker, SHA)
        self.assertEqual(result['technical_status'], 'passed')
        self.assertIs(result['release_authorized'], False)
        self.assertIs(result['independent_review_required'], True)

    def test_local_missing_failed_stale_or_malformed_evidence_rejected(self):
        for field, value in [('status','failed'),('source_commit','c'*40),('source_commit',None),
                             ('schema_version',True),('steps',[]),('failure',{})]:
            local, broker = fixtures()
            local[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate(local, broker, SHA)
        for field,value in [('returncode',1),('returncode',False),('name','pytest'),
                            ('elapsed_seconds',float('nan')),('output_sha256','')]:
            local, broker = fixtures()
            local['steps'][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate(local, broker, SHA)

    def test_broker_replay_sql_dlq_offsets_and_revision_rejected(self):
        changes = [('source_commit','c'*40),('unique_rows',119),('amount_cents',14759),
                   ('input_records',134),('duplicate_valid_inputs',False),('sql_rollback_verified',1),
                   ('ledger_replay_already_committed',False),('post_commit_restart_redelivered',1),
                   ('pre_commit_restart_redelivered',134),('dlq_unique_source_records',2),
                   ('dlq_records',2),('next_offsets',{'0':66,'1':35,'2':33}),
                   ('environment',{'sql_engine':'sqlite3','sql_staging_backend':'values'})]
        for field,value in changes:
            local, broker = fixtures()
            broker[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate(local, broker, SHA)


    def test_same_total_wrong_partition_offsets_rejected(self):
        for source in ('0', '1', '2'):
            for destination in ('0', '1', '2'):
                if source == destination:
                    continue
                local, broker = fixtures()
                broker['next_offsets'][source] -= 1
                broker['next_offsets'][destination] += 1
                self.assertEqual(sum(broker['next_offsets'].values()), broker['input_records'])
                with self.subTest(source=source, destination=destination), self.assertRaisesRegex(ValueError, 'per-partition'):
                    gate.validate(local, broker, SHA)

    def test_fixture_digest_scope_and_dlq_multiplicities_rejected(self):
        for field, value in [('input_sha256', None), ('input_sha256', '0'*64),
                             ('unique_valid_events', 1), ('unique_valid_events', 121),
                             ('unique_valid_events', 10002), ('dlq_records', 3), ('dlq_records', 7),
                             ('dlq_delivery_multiplicities', None),
                             ('dlq_delivery_multiplicities', [4,1,1]),
                             ('dlq_delivery_multiplicities', [2,2,True])]:
            local, broker = fixtures()
            broker[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                gate.validate(local, broker, SHA)

    def test_other_declared_fixture_sizes_and_frozen_120_input(self):
        # Independent literal oracle captured before moving the fixture implementation.
        expected = gate.fixture_contract(120)
        self.assertEqual(expected['next_offsets'], {'0':66,'1':35,'2':34})
        self.assertEqual(expected['input_sha256'], fixtures()[1]['input_sha256'])
        for n in (12, 300, 9999):
            local, broker = fixtures()
            total = n + n//10 + 3
            broker.update(unique_valid_events=n, duplicate_valid_inputs=n//10,
                          input_records=total, unique_rows=n, amount_cents=123*n,
                          pre_commit_restart_redelivered=total, **gate.fixture_contract(n))
            result = gate.validate(local, broker, SHA)
            self.assertEqual(result['broker_next_offsets'], broker['next_offsets'])
            self.assertIs(result['release_authorized'], False)
            self.assertIs(result['independent_review_required'], True)

    def test_real_cli_without_site_dependencies_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            local, broker = fixtures()
            (root/'local.json').write_text(json.dumps(local))
            (root/'broker.json').write_text(json.dumps(broker))
            command = [sys.executable, '-S', '-B', str(Path(gate.__file__)),
                       '--local', str(root/'local.json'), '--broker', str(root/'broker.json'),
                       '--expected-commit', SHA, '--output', str(root/'result.json')]
            first = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(first.returncode, 0, first.stderr)
            before = (root/'result.json').read_bytes()
            self.assertFalse(json.loads(before)['release_authorized'])
            second = subprocess.run(command, capture_output=True, timeout=10)
            self.assertNotEqual(second.returncode, 0)
            self.assertEqual((root/'result.json').read_bytes(), before)
            broker['next_offsets'] = {'0':65,'1':36,'2':34}
            (root/'broker.json').write_text(json.dumps(broker))
            command[-1] = str(root/'rejected.json')
            rejected = subprocess.run(command, capture_output=True, timeout=10)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertFalse((root/'rejected.json').exists())
