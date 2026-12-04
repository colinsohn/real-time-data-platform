"""End-to-end streaming pipeline coordinating schema validation, partitioned Kafka topics,
dead-letter quarantine, SQL warehouse deduplication, and atomic offset commits."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from .contract import DeadLetterRecord, validate_raw_event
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
    ) -> None:
        self.num_partitions = num_partitions
        self.consumer_group = consumer_group
        self.max_out_of_orderness_ms = max_out_of_orderness_ms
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

    def process_next_micro_batch(
        self,
        max_records: int = 500,
        commit_offsets: bool = True,
        batch_id: Optional[str] = None,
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

        result = self.warehouse.load_micro_batch(
            batch_id=batch_id,
            records=on_time_records,
            late_events_dropped=late_dropped,
            next_offsets_override=all_polled_offsets,
        )
        if commit_offsets and result.next_offsets:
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
