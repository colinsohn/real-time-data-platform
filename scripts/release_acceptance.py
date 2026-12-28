"""Validate same-revision technical evidence. Never authorizes merge or slot release."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from rt_data_platform.broker_fixture import fixture_contract

STEPS = ['pytest', 'unittest', 'streaming_demo', 'benchmark', 'warehouse_atomicity',
         'offline_cost', 'tenant_skew']


def require(condition, message):
    if not condition:
        raise ValueError(message)


def count(value):
    return type(value) is int and value >= 0


def validate(local, broker, expected_commit):
    require(isinstance(expected_commit, str) and re.fullmatch(r'[0-9a-f]{40}', expected_commit),
            'expected commit must be full lowercase SHA')
    for name, receipt in [('local', local), ('broker', broker)]:
        require(isinstance(receipt, dict), name + ' receipt must be an object')
        require(receipt.get('status') == 'passed', name + ' did not pass')
        require(receipt.get('source_commit') == expected_commit, name + ' revision mismatch/missing')
        require('failure' not in receipt, name + ' contains failure evidence')
    require(type(local.get('schema_version')) is int and local['schema_version'] == 1, 'local schema')
    steps = local.get('steps')
    require(isinstance(steps, list) and len(steps) == len(STEPS), 'missing/extra local gates')
    for expected, step in zip(STEPS, steps):
        require(isinstance(step, dict) and step.get('name') == expected, 'local gate order/name')
        require(type(step.get('returncode')) is int and step['returncode'] == 0, 'local gate failed')
        elapsed = step.get('elapsed_seconds')
        require(type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0, 'invalid elapsed')
        digest = step.get('output_sha256')
        require(isinstance(digest, str) and re.fullmatch(r'[0-9a-f]{64}', digest), 'missing output digest')
    require(type(broker.get('format_version')) is int and broker['format_version'] == 1, 'broker schema')
    require(broker.get('audit') == 'real-broker-sql-restart-replay', 'wrong broker audit')
    for key in ['unique_valid_events', 'duplicate_valid_inputs', 'invalid_inputs', 'input_records',
                'partitions', 'unique_rows', 'amount_cents', 'pre_commit_restart_redelivered',
                'post_commit_restart_redelivered', 'dlq_records', 'dlq_unique_source_records']:
        require(count(broker.get(key)), 'missing/invalid broker count: ' + key)
    n = broker['unique_valid_events']
    require(12 <= n <= 10000 and n % 3 == 0 and broker['partitions'] == 3
            and broker['invalid_inputs'] == 3, 'fixture scope mismatch')
    expected = fixture_contract(n)
    require(broker.get('input_sha256') == expected['input_sha256'], 'fixture input digest mismatch/missing')
    require(broker['duplicate_valid_inputs'] == n // 10, 'duplicate input count mismatch')
    total = n + n // 10 + 3
    require(broker['input_records'] == total and broker['unique_rows'] == n
            and broker['amount_cents'] == 123 * n, 'input/SQL conservation mismatch')
    require(broker.get('sql_rollback_verified') is True and broker.get('ledger_replay_already_committed') is True,
            'rollback/replay evidence missing')
    require(broker['pre_commit_restart_redelivered'] == total
            and broker['post_commit_restart_redelivered'] == 0, 'restart replay mismatch')
    require(broker['dlq_unique_source_records'] == 3 and broker['dlq_records'] == 6, 'DLQ provenance mismatch')
    deliveries = broker.get('dlq_delivery_multiplicities')
    require(isinstance(deliveries, list) and len(deliveries) == 3
            and all(type(v) is int and v == 2 for v in deliveries), 'DLQ replay multiplicity mismatch/missing')
    offsets = broker.get('next_offsets')
    require(isinstance(offsets, dict) and len(offsets) == 3 and {str(k) for k in offsets} == {'0','1','2'}
            and all(count(v) for v in offsets.values()) and offsets == expected['next_offsets'],
            'per-partition fixture offset mismatch')
    env = broker.get('environment', {})
    require(isinstance(env, dict), 'invalid broker environment')
    require(env.get('sql_engine') == 'duckdb' and env.get('sql_staging_backend') == 'arrow', 'wrong SQL path')
    return {'schema_version':1, 'technical_status':'passed', 'source_commit':expected_commit,
            'local_gates':STEPS, 'broker_unique_rows':n, 'broker_amount_cents':123*n,
            'broker_input_sha256':expected['input_sha256'], 'broker_next_offsets':expected['next_offsets'],
            'broker_dlq_delivery_multiplicities':deliveries,
            'independent_review_required':True, 'release_authorized':False,
            'scope':'Receipt consistency checks in same-run CI, not signed provenance, independent review, '
                    'merge authorization or active-slot release. Single disposable broker only.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--local', type=Path, required=True)
    parser.add_argument('--broker', type=Path, required=True)
    parser.add_argument('--expected-commit', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    raw_local, raw_broker = args.local.read_bytes(), args.broker.read_bytes()
    result = validate(json.loads(raw_local), json.loads(raw_broker), args.expected_commit)
    result['receipt_sha256'] = {'local':hashlib.sha256(raw_local).hexdigest(),
                                'broker':hashlib.sha256(raw_broker).hexdigest()}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x') as output:
        output.write(json.dumps(result, indent=2)+'\n')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
