"""Synthetic receipt fixtures test rejection logic; real broker evidence comes only from CI."""
import importlib.util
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
              'dlq_records':6,'dlq_unique_source_records':3,'next_offsets':{'0':99,'1':18,'2':18},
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
                   ('dlq_records',2),('next_offsets',{'0':99,'1':18,'2':17}),
                   ('environment',{'sql_engine':'sqlite3','sql_staging_backend':'values'})]
        for field,value in changes:
            local, broker = fixtures()
            broker[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.validate(local, broker, SHA)
