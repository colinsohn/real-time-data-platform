"""Deterministic disposable-broker inputs and their exact receipt contract."""
from collections import Counter
import hashlib
import json

from .kafka_log import partition_for_key


def fixture(events):
    if type(events) is not int or not 12 <= events <= 10000 or events % 3:
        raise ValueError('events must be a multiple of three in [12, 10000]')
    valid = [{'schema_version': '1.0', 'event_id': f'broker-{i}',
              'tenant_id': f'tenant-{i % 12}', 'event_type': 'payment_captured',
              'event_ts': '2026-12-11T00:00:00Z', 'session_id': 'smoke',
              'amount_cents': 123, 'latency_ms': 1, 'attributes': {'synthetic': True}}
             for i in range(events)]
    return valid + valid[:events // 10] + [{'tenant_id': f'invalid-{i}'} for i in range(3)]


def fixture_contract(events):
    payloads = fixture(events)
    partitions = Counter(partition_for_key(p['tenant_id'], 3) for p in payloads)
    return {'input_sha256': hashlib.sha256(b'\n'.join(
                json.dumps(p, sort_keys=True).encode() for p in payloads)).hexdigest(),
            'next_offsets': {str(p): partitions[p] for p in range(3)}}
