"""Required disposable Kafka/Redpanda integration audit, never a simulator fallback."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform
import tempfile
import time
import uuid
import zlib

from rt_data_platform.contract import validate_raw_event
from rt_data_platform.data_quality import DataQualityGate
from rt_data_platform.kafka_log import KafkaRecord, partition_for_key
from rt_data_platform.warehouse import SQLWarehouseLoader


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def fixture(events):
    if not 12 <= events <= 10000 or events % 3:
        raise ValueError("events must be a multiple of three in [12, 10000]")
    valid = [{"schema_version": "1.0", "event_id": f"broker-{i}",
              "tenant_id": f"tenant-{i % 12}", "event_type": "payment_captured",
              "event_ts": "2026-12-11T00:00:00Z", "session_id": "smoke",
              "amount_cents": 123, "latency_ms": 1, "attributes": {"synthetic": True}}
             for i in range(events)]
    return valid + valid[:events // 10] + [{"tenant_id": f"invalid-{i}"} for i in range(3)]


def normalize_message(message):
    """Preserve real broker coordinates while applying the existing contract."""
    event, error = validate_raw_event(message.value, ingested_at_ms=1796947200000)
    if error is not None:
        return None, {"source_topic": message.topic, "source_partition": message.partition,
                      "source_offset": message.offset, "error": error.to_dict()}
    value = {"topic": message.topic, "partition": message.partition, "offset": message.offset,
             "key": message.key.decode("utf-8"), "value": event.to_dict(),
             "timestamp_ms": event.event_ts_ms}
    crc = zlib.crc32(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()) & 0xFFFFFFFF
    return KafkaRecord(**value, crc32=crc), None


def collect(consumer, count, timeout=45):
    deadline, messages = time.monotonic() + timeout, []
    while len(messages) < count and time.monotonic() < deadline:
        batch = consumer.poll(timeout_ms=500, max_records=count - len(messages))
        messages.extend(m for records in batch.values() for m in records)
    require(len(messages) == count, f"broker returned {len(messages)} records; expected {count}")
    return sorted(messages, key=lambda m: (m.partition, m.offset))


def check_coordinates(messages, topic, expected_offsets):
    actual = Counter((m.partition, m.offset) for m in messages)
    expected = Counter((p, offset) for p, end in expected_offsets.items() for offset in range(end))
    require(actual == expected and all(m.topic == topic for m in messages),
            "missing, duplicate, out-of-range or wrong-topic broker coordinates")


def run_audit(bootstrap, events=120):
    # Import failure is fatal. Unit tests alone cannot certify a broker run.
    import kafka
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.structs import OffsetAndMetadata
    require(bool(bootstrap), "an explicit disposable broker bootstrap address is required")
    payloads = fixture(events)
    started = time.perf_counter()
    prefix = "portfolio-smoke-" + uuid.uuid4().hex
    topic, dlq, group = prefix + "-input", prefix + "-dlq", prefix + "-group"
    common = {"bootstrap_servers": bootstrap, "request_timeout_ms": 10000,
              "api_version_auto_timeout_ms": 10000}
    admin = KafkaAdminClient(**common)
    producer = consumer = dlq_reader = loader = None
    created = False
    try:
        admin.create_topics([NewTopic(topic, 3, 1), NewTopic(dlq, 1, 1)], timeout_ms=15000)
        created = True
        producer = KafkaProducer(**common, acks="all", retries=3, max_block_ms=10000)
        expected_offsets = {p: 0 for p in range(3)}
        for payload in payloads:
            key = payload["tenant_id"].encode()
            part = partition_for_key(payload["tenant_id"], 3)
            metadata = producer.send(topic, key=key, value=json.dumps(payload).encode(), partition=part).get(timeout=15)
            require(metadata.partition == part and metadata.offset == expected_offsets[part],
                    "producer acknowledgement coordinate mismatch")
            expected_offsets[part] += 1
        require(all(expected_offsets.values()), "fixture must exercise every partition")
        producer.flush(timeout=15)

        def new_consumer():
            return KafkaConsumer(topic, **common, group_id=group, enable_auto_commit=False,
                                 auto_offset_reset="earliest", session_timeout_ms=6000,
                                 heartbeat_interval_ms=1000, max_poll_interval_ms=120000)

        def committed(c):
            return {p: c.committed(TopicPartition(topic, p), timeout_ms=10000) for p in range(3)}

        def records_and_quarantine(messages):
            records = []
            for message in messages:
                record, error = normalize_message(message)
                if record is not None:
                    require(record.verify_crc(), "normalized record checksum mismatch")
                    records.append(record)
                else:
                    source = f"{message.topic}:{message.partition}:{message.offset}"
                    producer.send(dlq, key=source.encode(), value=json.dumps(error).encode(), partition=0).get(timeout=15)
            producer.flush(timeout=15)
            return records

        consumer = new_consumer()
        first = collect(consumer, len(payloads))
        check_coordinates(first, topic, expected_offsets)
        require(consumer.assignment() == {TopicPartition(topic, p) for p in range(3)},
                "real group coordinator did not assign all three partitions")
        require(all(v is None for v in committed(consumer).values()), "unexpected initial broker commit")
        normalized = records_and_quarantine(first)
        with tempfile.TemporaryDirectory(prefix="broker-warehouse-") as tmp:
            db = Path(tmp) / "warehouse.duckdb"
            loader = SQLWarehouseLoader(db, prefer_duckdb=True)
            require(loader.use_duckdb, "DuckDB is required for this integration audit")
            # A real SQL failure must not leave rows or commit broker offsets.
            real = loader.conn

            class FailLedger:
                def execute(self, sql, *args, **kwargs):
                    if "INSERT INTO batch_commit_ledger" in sql:
                        raise OSError("injected SQL-to-broker boundary failure")
                    return real.execute(sql, *args, **kwargs)

                def __getattr__(self, name):
                    return getattr(real, name)

            loader.conn = FailLedger()
            try:
                loader.load_micro_batch("broker-batch", normalized, next_offsets_override=expected_offsets)
            except OSError:
                pass
            else:
                raise RuntimeError("SQL fault injection did not execute")
            finally:
                loader.conn = real
            require(loader.core_event_count() == 0 and loader.fetch_batch_ledger() == [], "SQL rollback failed")
            require(all(v is None for v in committed(consumer).values()), "broker advanced after SQL failure")
            loaded = loader.load_micro_batch("broker-batch", normalized, next_offsets_override=expected_offsets,
                                            quality_gate=DataQualityGate())
            require(not loaded.quality_blocked and loaded.new_unique_events_inserted == events,
                    "warehouse promotion did not conserve unique valid events")
            require(loader.total_amount_cents() == events * 123, "warehouse amount conservation failed")
            # Restart after SQL success but BEFORE broker commit. SQL and Kafka
            # are deliberately separate transactions: the broker must redeliver.
            loader.conn.close()
            loader = None
            consumer.close(autocommit=False, timeout_ms=10000)
            consumer = new_consumer()
            replay = collect(consumer, len(payloads))
            check_coordinates(replay, topic, expected_offsets)
            require([(m.partition, m.offset, m.key, m.value) for m in first] ==
                    [(m.partition, m.offset, m.key, m.value) for m in replay], "restart replay changed input")
            replay_records = records_and_quarantine(replay)
            loader = SQLWarehouseLoader(db, prefer_duckdb=True)
            retried = loader.load_micro_batch("broker-batch", replay_records, next_offsets_override=expected_offsets)
            require(retried.already_committed and retried.new_unique_events_inserted == 0,
                    "warehouse ledger did not recognize the exact replay")
            require(loader.core_event_count() == events and loader.total_amount_cents() == events * 123,
                    "restart/replay duplicated or lost SQL rows/cents")
            checkpoints = loader.reconcile_checkpoint_offsets()
            require(checkpoints == expected_offsets, "SQL ledger checkpoint mismatch")
            consumer.commit({TopicPartition(topic, p): OffsetAndMetadata(off, "", -1)
                             for p, off in checkpoints.items()}, timeout_ms=10000)
            require(committed(consumer) == expected_offsets, "broker did not persist the next offsets")
            consumer.close(autocommit=False, timeout_ms=10000)
            consumer = new_consumer()
            deadline = time.monotonic() + 30
            while not consumer.assignment() and time.monotonic() < deadline:
                require(not consumer.poll(timeout_ms=500), "committed input was unexpectedly redelivered")
            require(len(consumer.assignment()) == 3, "restart group assignment timed out")
            require(committed(consumer) == expected_offsets, "broker restart lost committed offsets")
            require(all(consumer.position(TopicPartition(topic, p)) == off for p, off in expected_offsets.items()),
                    "consumer did not resume at committed next offsets")
            require(not consumer.poll(timeout_ms=1000), "unexpected post-commit records")
            dlq_reader = KafkaConsumer(dlq, **common, group_id=None, enable_auto_commit=False,
                                       auto_offset_reset="earliest")
            quarantined = collect(dlq_reader, 6)
            identities = Counter(m.key.decode() for m in quarantined)
            require(len(identities) == 3 and set(identities.values()) == {2},
                    "expected at-least-once DLQ replay identities were not preserved")
            for m in quarantined:
                q = json.loads(m.value)
                require(m.key.decode() == f"{q['source_topic']}:{q['source_partition']}:{q['source_offset']}"
                        and q["error"]["reason_code"] == "MISSING_REQUIRED_FIELD", "DLQ provenance mismatch")
            report = {"source_commit": os.environ.get("GITHUB_SHA") or None, "format_version": 1, "status": "passed", "audit": "real-broker-sql-restart-replay",
                      "environment": {"python": platform.python_version(), "kafka_python": kafka.__version__,
                                      "broker_api_version": list(consumer.config["api_version"]),
                                      "sql_engine": loader.engine_name, "sql_staging_backend": loader.staging_backend},
                      "unique_valid_events": events, "duplicate_valid_inputs": events // 10,
                      "invalid_inputs": 3, "input_records": len(payloads), "partitions": 3,
                      "next_offsets": expected_offsets, "unique_rows": loader.core_event_count(),
                      "amount_cents": loader.total_amount_cents(), "sql_rollback_verified": True,
                      "pre_commit_restart_redelivered": len(replay), "ledger_replay_already_committed": True,
                      "post_commit_restart_redelivered": 0, "dlq_records": len(quarantined),
                      "dlq_unique_source_records": len(identities),
                      "input_sha256": hashlib.sha256(b"\n".join(json.dumps(p, sort_keys=True).encode() for p in payloads)).hexdigest(),
                      "elapsed_seconds": round(time.perf_counter() - started, 6),
                      "scope": "single disposable broker, one active consumer, orderly client restart at SQL-before-offset boundary; no concurrent rebalance, broker crash, replication, throughput or Kafka/SQL distributed atomicity claim; DLQ delivery is at-least-once"}
    finally:
        if loader is not None:
            loader.conn.close()
        for client in (consumer, dlq_reader):
            if client is not None:
                client.close(autocommit=False, timeout_ms=10000)
        if producer is not None:
            producer.close(timeout=10)
        if created:
            admin.delete_topics([topic, dlq], timeout_ms=15000)
        admin.close()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"))
    parser.add_argument("--events", type=int, default=120)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not args.bootstrap:
        parser.error("--bootstrap or KAFKA_BOOTSTRAP_SERVERS is required (disposable broker only)")
    result = json.dumps(run_audit(args.bootstrap, args.events), sort_keys=True) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as output:
            output.write(result)
    print(result, end="")
