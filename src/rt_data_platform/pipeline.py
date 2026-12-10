"""End-to-end streaming pipeline coordinating schema validation, partitioned Kafka topics,
dead-letter quarantine, SQL warehouse deduplication, and atomic offset commits."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from .contract import DeadLetterRecord, validate_raw_event
from .data_quality import DataQualityGate
from .flow_control import TenantRateLimiter
from .kafka_log import KafkaRecord, PartitionedTopicLog
from .warehouse import BatchLoadResult, BigQueryCompiler, SQLWarehouseLoader


class PartitionWatermarkTracker:
    """Tracks per-partition event-time watermarks with bounded out-of-orderness tolerance."""

    def __init__(self, num_partitions: int, max_out_of_orderness_ms: int = 300_000) -> None:
        if num_partitions <= 0:
            raise ValueError("num_partitions must be >= 1")
        if max_out_of_orderness_ms < 0:
            raise ValueError("max_out_of_orderness_ms must be >= 0")
        self.num_partitions = num_partitions
        self.max_out_of_orderness_ms = int(max_out_of_orderness_ms)
        self._max_event_ts_ms: Dict[int, int] = {}
        self._watermark_ms: Dict[int, int] = {}
        self.late_events_count: int = 0

    def observe_and_check_late(self, partition: int, event_ts_ms: int) -> Tuple[bool, int]:
        """Update partition watermark and return (is_late, current_partition_watermark_ms).

        An event is considered late if its timestamp is strictly less than the partition's
        current watermark before observing the event.
        """
        current_wm = self._watermark_ms.get(partition, 0)
        if partition in self._watermark_ms and event_ts_ms < current_wm:
            self.late_events_count += 1
            return True, current_wm

        prev_max = self._max_event_ts_ms.get(partition, event_ts_ms)
        new_max = max(prev_max, int(event_ts_ms))
        self._max_event_ts_ms[partition] = new_max
        new_wm = max(0, new_max - self.max_out_of_orderness_ms)
        self._watermark_ms[partition] = max(current_wm, new_wm)
        return False, self._watermark_ms[partition]

    def partition_watermarks(self) -> Dict[int, int]:
        return dict(self._watermark_ms)

    def min_aligned_watermark_ms(self) -> int:
        if not self._watermark_ms:
            return 0
        return min(self._watermark_ms.values())


@dataclass
class SessionWindow:
    """Dynamic inactivity-gap session window tracking event count, total cents, and interval bounds."""

    tenant_id: str
    session_id: str
    start_ts_ms: int
    end_ts_ms: int
    event_count: int
    total_amount_cents: int
    event_ids: List[str]


class InactivitySessionWindowizer:
    """Stateful session windowizer that merges split intervals when out-of-order bridge events arrive."""

    def __init__(self, inactivity_gap_ms: int = 300_000) -> None:
        if inactivity_gap_ms < 0:
            raise ValueError("inactivity_gap_ms must be >= 0")
        self.inactivity_gap_ms = int(inactivity_gap_ms)
        self._windows: Dict[Tuple[str, str], List[SessionWindow]] = {}
        self._seen_event_ids: set[str] = set()
        self.merges_performed: int = 0

    def observe(
        self,
        event_id: str,
        tenant_id: str,
        session_id: str,
        event_ts_ms: int,
        amount_cents: int,
    ) -> List[SessionWindow]:
        """Insert an event into its (tenant_id, session_id) session timeline and coalesce any bridged intervals."""
        if event_id in self._seen_event_ids:
            return list(self._windows.get((tenant_id, session_id), ()))
        self._seen_event_ids.add(event_id)

        key = (str(tenant_id), str(session_id))
        intervals = self._windows.setdefault(key, [])
        intervals.append(
            SessionWindow(
                tenant_id=str(tenant_id),
                session_id=str(session_id),
                start_ts_ms=int(event_ts_ms),
                end_ts_ms=int(event_ts_ms),
                event_count=1,
                total_amount_cents=int(amount_cents),
                event_ids=[str(event_id)],
            )
        )
        intervals.sort(key=lambda w: (w.start_ts_ms, w.end_ts_ms))

        merged: List[SessionWindow] = []
        for win in intervals:
            if not merged:
                merged.append(win)
                continue
            prev = merged[-1]
            if win.start_ts_ms <= prev.end_ts_ms + self.inactivity_gap_ms:
                prev.start_ts_ms = min(prev.start_ts_ms, win.start_ts_ms)
                prev.end_ts_ms = max(prev.end_ts_ms, win.end_ts_ms)
                prev.event_count += win.event_count
                prev.total_amount_cents += win.total_amount_cents
                prev.event_ids.extend(win.event_ids)
                self.merges_performed += 1
            else:
                merged.append(win)

        self._windows[key] = merged
        return list(merged)

    def get_sessions(self, tenant_id: str, session_id: str) -> List[SessionWindow]:
        return list(self._windows.get((str(tenant_id), str(session_id)), ()))

    def all_sessions(self) -> List[SessionWindow]:
        out: List[SessionWindow] = []
        for key in sorted(self._windows.keys()):
            out.extend(self._windows[key])
        return out


@dataclass(frozen=True)
class IngestionSummary:
    """Result of validating and producing raw payloads into primary and DLQ topics."""

    total_submitted: int
    valid_produced: int
    dead_letter_produced: int


@dataclass(frozen=True)
class ThrottledIngestionSummary:
    """Result of rate-limited ingestion preserving rejected payloads for caller retry."""

    total_submitted: int
    valid_produced: int
    dead_letter_produced: int
    rate_limited_rejected: int
    rejected_by_tenant: Dict[str, int]
    max_retry_after_sec: float
    rate_limited_payloads: Tuple[Any, ...]


@dataclass(frozen=True)
class DeadLetterReplayResult:
    """Summary of transactional dead-letter repair and warehouse backfill replay."""

    dlq_records_inspected: int
    repaired_and_replayed: int
    unrepairable_skipped: int
    warehouse_inserted: int
    duplicates_dropped: int
    replayed_quarantine_ids: Tuple[str, ...]
    skipped_quarantine_ids: Tuple[str, ...]
    dlq_offsets_committed: Dict[int, int]


class StreamingPipeline:
    """Coordinates producer validation, partitioned Kafka storage, and two-phase SQL warehouse commits."""

    def __init__(
        self,
        num_partitions: int = 8,
        storage_dir: Optional[Path] = None,
        db_path: Optional[Path] = None,
        consumer_group: str = "cg-warehouse-loader-v1",
        gcp_project: str = "portfolio-analytics-prod",
        bq_dataset: str = "realtime_telemetry",
        max_out_of_orderness_ms: Optional[int] = None,
        rate_limiter: Optional[TenantRateLimiter] = None,
        quality_gate: Optional[DataQualityGate] = None,
    ) -> None:
        self.num_partitions = num_partitions
        self.consumer_group = consumer_group
        self.max_out_of_orderness_ms = max_out_of_orderness_ms
        self.rate_limiter = rate_limiter
        self.quality_gate = quality_gate
        self.watermark_tracker: Optional[PartitionWatermarkTracker] = (
            PartitionWatermarkTracker(
                num_partitions=num_partitions,
                max_out_of_orderness_ms=max_out_of_orderness_ms,
            )
            if max_out_of_orderness_ms is not None
            else None
        )
        self.raw_topic = PartitionedTopicLog(
            topic="events.raw.v1",
            num_partitions=num_partitions,
            storage_dir=storage_dir,
        )
        self.dlq_topic = PartitionedTopicLog(
            topic="events.dlq.v1",
            num_partitions=max(1, num_partitions // 2),
            storage_dir=storage_dir,
        )
        self.warehouse = SQLWarehouseLoader(db_path=db_path, prefer_duckdb=True)
        self.bq_compiler = BigQueryCompiler(project_id=gcp_project, dataset_id=bq_dataset)
        self._batch_seq = 0

    def ingest_raw_events(
        self,
        payloads: Sequence[Union[str, bytes, Mapping[str, Any]]],
        ingested_at_ms: Optional[int] = None,
    ) -> IngestionSummary:
        """Validate raw event payloads and route them to events.raw.v1 or events.dlq.v1."""
        valid_count = 0
        dlq_count = 0
        for item in payloads:
            event, dlq = validate_raw_event(item, ingested_at_ms=ingested_at_ms)
            if event is not None:
                self.raw_topic.produce(
                    key=event.tenant_id,
                    value=event.to_dict(),
                    timestamp_ms=event.event_ts_ms,
                )
                valid_count += 1
            elif dlq is not None:
                self.dlq_topic.produce(
                    key=dlq.reason_code,
                    value=dlq.to_dict(),
                    timestamp_ms=dlq.ingested_at_ms,
                )
                dlq_count += 1
        return IngestionSummary(
            total_submitted=len(payloads),
            valid_produced=valid_count,
            dead_letter_produced=dlq_count,
        )

    def ingest_raw_events_throttled(
        self,
        payloads: Sequence[Union[str, bytes, Mapping[str, Any]]],
        rate_limiter: Optional[TenantRateLimiter] = None,
        ingested_at_ms: Optional[int] = None,
    ) -> ThrottledIngestionSummary:
        """Validate and produce events while enforcing per-tenant + global token-bucket backpressure.

        Rate-limited valid events are returned explicitly in `rate_limited_payloads` for client
        backoff/retry rather than dropped or misrouted into the schema dead-letter queue.
        """
        limiter = rate_limiter or self.rate_limiter
        if limiter is None:
            raise ValueError("rate_limiter must be configured on StreamingPipeline or passed explicitly")

        valid_count = 0
        dlq_count = 0
        rejected_payloads: List[Any] = []
        rejected_by_tenant: Dict[str, int] = {}
        max_retry_after = 0.0

        for item in payloads:
            event, dlq = validate_raw_event(item, ingested_at_ms=ingested_at_ms)
            if event is not None:
                decision = limiter.try_acquire(event.tenant_id, tokens=1.0)
                if not decision.allowed:
                    rejected_payloads.append(item)
                    rejected_by_tenant[event.tenant_id] = (
                        rejected_by_tenant.get(event.tenant_id, 0) + 1
                    )
                    if decision.retry_after_sec > max_retry_after:
                        max_retry_after = decision.retry_after_sec
                    continue
                self.raw_topic.produce(
                    key=event.tenant_id,
                    value=event.to_dict(),
                    timestamp_ms=event.event_ts_ms,
                )
                valid_count += 1
            elif dlq is not None:
                self.dlq_topic.produce(
                    key=dlq.reason_code,
                    value=dlq.to_dict(),
                    timestamp_ms=dlq.ingested_at_ms,
                )
                dlq_count += 1

        return ThrottledIngestionSummary(
            total_submitted=len(payloads),
            valid_produced=valid_count,
            dead_letter_produced=dlq_count,
            rate_limited_rejected=len(rejected_payloads),
            rejected_by_tenant=dict(sorted(rejected_by_tenant.items())),
            max_retry_after_sec=round(max_retry_after, 6),
            rate_limited_payloads=tuple(rejected_payloads),
        )

    def process_next_micro_batch(
        self,
        max_records: int = 500,
        commit_offsets: bool = True,
        batch_id: Optional[str] = None,
        quality_gate: Optional[DataQualityGate] = None,
    ) -> BatchLoadResult:
        """Poll uncommitted records, enforce watermarks if configured, deduplicate & load into SQL, and commit offsets.

        If commit_offsets=False (simulating a worker crash after warehouse commit but before
        Kafka offset commit), a subsequent call or recover_uncommitted_offsets() can reconcile
        from the warehouse batch_commit_ledger or re-poll idempotently.
        """
        if batch_id is None:
            self._batch_seq += 1
            batch_id = f"batch-{self._batch_seq:05d}"
        records: Sequence[KafkaRecord] = self.raw_topic.poll_uncommitted(
            consumer_group=self.consumer_group,
            max_records=max_records,
        )
        all_polled_offsets: Dict[int, int] = {}
        on_time_records: List[KafkaRecord] = []
        late_dropped = 0

        for rec in records:
            all_polled_offsets[rec.partition] = max(
                all_polled_offsets.get(rec.partition, 0), rec.offset + 1
            )
            if self.watermark_tracker is not None:
                is_late, wm_ms = self.watermark_tracker.observe_and_check_late(
                    rec.partition, int(rec.value["event_ts_ms"])
                )
                if is_late:
                    late_dropped += 1
                    dlq_rec = DeadLetterRecord(
                        reason_code="LATE_EVENT_BEYOND_WATERMARK",
                        error_detail=f"event_ts_ms={rec.value['event_ts_ms']} < partition_watermark_ms={wm_ms}",
                        raw_payload=json.dumps(rec.value, sort_keys=True),
                        ingested_at_ms=int(rec.timestamp_ms),
                        schema_version_attempted=str(rec.value.get("schema_version", "1.0")),
                        replay_eligible=True,
                    )
                    self.dlq_topic.produce(
                        key=dlq_rec.reason_code,
                        value=dlq_rec.to_dict(),
                        timestamp_ms=dlq_rec.ingested_at_ms,
                    )
                    continue
            on_time_records.append(rec)

        active_gate = quality_gate if quality_gate is not None else self.quality_gate
        result = self.warehouse.load_micro_batch(
            batch_id=batch_id,
            records=on_time_records,
            late_events_dropped=late_dropped,
            next_offsets_override=all_polled_offsets,
            quality_gate=active_gate,
        )
        if commit_offsets and result.next_offsets and not result.quality_blocked:
            self.raw_topic.commit_offsets(
                consumer_group=self.consumer_group,
                next_offsets=result.next_offsets,
            )
        return result

    def recover_offsets_from_ledger(self) -> Dict[int, int]:
        """Reconcile and commit Kafka consumer offsets from the SQL warehouse batch_commit_ledger."""
        ledger_offsets = self.warehouse.reconcile_checkpoint_offsets()
        if ledger_offsets:
            self.raw_topic.commit_offsets(
                consumer_group=self.consumer_group,
                next_offsets=ledger_offsets,
            )
        return ledger_offsets

    def replay_dead_letters(
        self,
        max_records: int = 500,
        replay_consumer_group: str = "cg-dlq-replayer-v1",
        assume_utc_for_naive_ts: bool = False,
        allow_late_backfill: bool = True,
        repair_fn: Optional[Callable[[Mapping[str, Any]], Optional[Mapping[str, Any]]]] = None,
        commit_dlq_offsets: bool = True,
        batch_id: Optional[str] = None,
    ) -> DeadLetterReplayResult:
        """Inspect uncommitted events.dlq.v1 records, repair eligible payloads, load deduplicated backfill, and commit DLQ offsets.

        Invariants:
        - Non-replayable records (e.g. MALFORMED_JSON, UNSUPPORTED_SCHEMA_VERSION) are skipped unless repair_fn returns a valid dict.
        - Every repaired payload is re-validated against validate_raw_event() before entering the warehouse.
        - Warehouse deduplication by event_id ensures replaying an already-committed event adds 0 duplicate rows/cents.
        - DLQ offsets are committed atomically only after warehouse backfill completes.
        """
        dlq_records = self.dlq_topic.poll_uncommitted(
            consumer_group=replay_consumer_group,
            max_records=max_records,
        )
        if not dlq_records:
            return DeadLetterReplayResult(
                dlq_records_inspected=0,
                repaired_and_replayed=0,
                unrepairable_skipped=0,
                warehouse_inserted=0,
                duplicates_dropped=0,
                replayed_quarantine_ids=(),
                skipped_quarantine_ids=(),
                dlq_offsets_committed={},
            )

        replayed_kafka_records: List[KafkaRecord] = []
        replayed_ids: List[str] = []
        skipped_ids: List[str] = []
        dlq_next_offsets: Dict[int, int] = {}

        for rec in dlq_records:
            dlq_next_offsets[rec.partition] = max(
                dlq_next_offsets.get(rec.partition, 0), rec.offset + 1
            )
            dlq_val = rec.value
            qid = str(dlq_val.get("quarantine_id", f"dlq-p{rec.partition}-o{rec.offset}"))
            reason = str(dlq_val.get("reason_code", ""))
            replay_eligible = bool(dlq_val.get("replay_eligible", False))

            candidate_obj: Optional[Mapping[str, Any]] = None
            if repair_fn is not None:
                candidate_obj = repair_fn(dlq_val)
            elif replay_eligible:
                try:
                    parsed = json.loads(str(dlq_val.get("raw_payload", "")))
                except Exception:
                    parsed = None
                if isinstance(parsed, dict):
                    if reason == "LATE_EVENT_BEYOND_WATERMARK" and allow_late_backfill:
                        repaired = dict(parsed)
                        if isinstance(repaired.get("attributes_json"), str) and "attributes" not in repaired:
                            try:
                                repaired["attributes"] = json.loads(repaired["attributes_json"])
                            except Exception:
                                repaired["attributes"] = {}
                        candidate_obj = repaired
                    elif reason == "INVALID_TIMESTAMP" and assume_utc_for_naive_ts:
                        ts_val = str(parsed.get("event_ts", "")).strip()
                        if ts_val and not ts_val.endswith("Z") and "+" not in ts_val and "-" not in ts_val[10:]:
                            repaired = dict(parsed)
                            repaired["event_ts"] = ts_val + "Z"
                            candidate_obj = repaired

            if candidate_obj is None:
                skipped_ids.append(qid)
                continue

            event, err_dlq = validate_raw_event(candidate_obj, ingested_at_ms=rec.timestamp_ms)
            if event is None or err_dlq is not None:
                skipped_ids.append(qid)
                continue

            replayed_kafka_records.append(
                KafkaRecord(
                    topic="events.dlq.replay.v1",
                    partition=rec.partition,
                    offset=rec.offset,
                    key=event.tenant_id,
                    value=event.to_dict(),
                    timestamp_ms=event.event_ts_ms,
                    crc32=rec.crc32,
                )
            )
            replayed_ids.append(qid)

        inserted = 0
        duplicates = 0
        if replayed_kafka_records:
            if batch_id is None:
                self._batch_seq += 1
                batch_id = f"dlq-replay-{self._batch_seq:05d}"
            load_res = self.warehouse.load_micro_batch(
                batch_id=batch_id,
                records=replayed_kafka_records,
                record_offsets=False,
            )
            inserted = load_res.new_unique_events_inserted
            duplicates = load_res.duplicates_dropped

        committed_dlq: Dict[int, int] = {}
        if commit_dlq_offsets and dlq_next_offsets:
            self.dlq_topic.commit_offsets(
                consumer_group=replay_consumer_group,
                next_offsets=dlq_next_offsets,
            )
            committed_dlq = dlq_next_offsets

        return DeadLetterReplayResult(
            dlq_records_inspected=len(dlq_records),
            repaired_and_replayed=len(replayed_ids),
            unrepairable_skipped=len(skipped_ids),
            warehouse_inserted=inserted,
            duplicates_dropped=duplicates,
            replayed_quarantine_ids=tuple(replayed_ids),
            skipped_quarantine_ids=tuple(skipped_ids),
            dlq_offsets_committed=committed_dlq,
        )

    def diagnostics(self) -> Dict[str, Any]:
        """Return end-to-end topic watermarks, consumer lag, DLQ depth, and warehouse totals."""
        dlq_watermarks = self.dlq_topic.high_watermarks()
        return {
            "sql_engine": self.warehouse.engine_name,
            "num_partitions": self.num_partitions,
            "consumer_group": self.consumer_group,
            "raw_topic_watermarks": self.raw_topic.high_watermarks(),
            "raw_topic_total_records": sum(self.raw_topic.high_watermarks().values()),
            "consumer_lag_by_partition": self.raw_topic.consumer_lag(self.consumer_group),
            "consumer_total_lag": sum(self.raw_topic.consumer_lag(self.consumer_group).values()),
            "dlq_total_records": sum(dlq_watermarks.values()),
            "warehouse_unique_events": self.warehouse.core_event_count(),
            "warehouse_total_amount_cents": self.warehouse.total_amount_cents(),
        }
