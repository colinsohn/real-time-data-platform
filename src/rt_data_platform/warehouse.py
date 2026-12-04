"""SQL Warehouse Loader (DuckDB / SQLite execution) and BigQuery Standard SQL DDL/MERGE compiler."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional, Sequence

from .kafka_log import KafkaRecord

try:
    import duckdb  # type: ignore

    HAS_DUCKDB = True
except ImportError:  # pragma: no cover
    duckdb = None  # type: ignore
    HAS_DUCKDB = False


@dataclass(frozen=True)
class BatchLoadResult:
    """Metrics returned from loading and deduplicating a single Kafka micro-batch."""

    batch_id: str
    records_received: int
    new_unique_events_inserted: int
    duplicates_dropped: int
    next_offsets: Dict[int, int]
    batch_sha256: str = ""
    already_committed: bool = False
    late_events_dropped: int = 0


def compute_batch_sha256(records: Sequence[KafkaRecord]) -> str:
    """Compute a deterministic SHA-256 manifest digest over ordered Kafka micro-batch records."""
    canonical_items = [
        f"{rec.topic}:{rec.partition}:{rec.offset}:{rec.value.get('event_id', '')}:{rec.crc32}"
        for rec in records
    ]
    payload = "|".join(canonical_items).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class BigQueryCompiler:
    """Generates production BigQuery Standard SQL DDL and idempotent staging MERGE queries."""

    def __init__(self, project_id: str, dataset_id: str) -> None:
        self.project_id = project_id
        self.dataset_id = dataset_id

    def fq_table(self, table_name: str) -> str:
        return f"`{self.project_id}.{self.dataset_id}.{table_name}`"

    def compile_core_ddl(self) -> str:
        core = self.fq_table("core_telemetry_events")
        mart = self.fq_table("mart_tenant_hourly_metrics")
        return f"""-- BigQuery Partitioned & Clustered Core Events Table
CREATE TABLE IF NOT EXISTS {core} (
  event_id STRING NOT NULL,
  schema_version STRING NOT NULL,
  tenant_id STRING NOT NULL,
  event_type STRING NOT NULL,
  event_ts TIMESTAMP NOT NULL,
  event_ts_ms INT64 NOT NULL,
  event_date DATE NOT NULL,
  event_hour_utc INT64 NOT NULL,
  session_id STRING NOT NULL,
  amount_cents INT64 NOT NULL,
  latency_ms FLOAT64 NOT NULL,
  attributes_json JSON,
  kafka_topic STRING NOT NULL,
  kafka_partition INT64 NOT NULL,
  kafka_offset INT64 NOT NULL,
  batch_id STRING NOT NULL
)
PARTITION BY event_date
CLUSTER BY tenant_id, event_type
OPTIONS (
  require_partition_filter = TRUE,
  description = 'Deduplicated streaming telemetry events keyed by event_id'
);

-- BigQuery Incremental Hourly Tenant Metrics Mart
CREATE TABLE IF NOT EXISTS {mart} (
  event_date DATE NOT NULL,
  event_hour_utc INT64 NOT NULL,
  tenant_id STRING NOT NULL,
  event_type STRING NOT NULL,
  event_count INT64 NOT NULL,
  distinct_sessions INT64 NOT NULL,
  total_amount_cents INT64 NOT NULL,
  avg_latency_ms FLOAT64 NOT NULL,
  max_latency_ms FLOAT64 NOT NULL,
  min_event_ts STRING NOT NULL,
  max_event_ts STRING NOT NULL
)
PARTITION BY event_date
CLUSTER BY tenant_id, event_type;
"""

    def compile_idempotent_merge(
        self,
        staging_table: str = "stg_telemetry_events",
        partition_dates: Optional[Sequence[str]] = None,
    ) -> str:
        core = self.fq_table("core_telemetry_events")
        stg = self.fq_table(staging_table)
        pruning_clause = ""
        if partition_dates:
            normalized_dates = sorted({str(d).strip() for d in partition_dates if str(d).strip()})
            if normalized_dates:
                quoted = ", ".join(f"DATE '{d}'" for d in normalized_dates)
                pruning_clause = f"\n   AND target.event_date IN ({quoted})"
        return f"""-- Idempotent At-Least-Once Deduplicating MERGE into BigQuery Core Table
MERGE INTO {core} AS target
USING (
  SELECT * EXCEPT(row_num)
  FROM (
    SELECT
      *,
      ROW_NUMBER() OVER (
        PARTITION BY event_id
        ORDER BY kafka_partition ASC, kafka_offset ASC
      ) AS row_num
    FROM {stg}
  )
  WHERE row_num = 1
) AS source
ON target.event_id = source.event_id
   AND target.event_date = source.event_date{pruning_clause}
WHEN NOT MATCHED THEN
  INSERT (
    event_id, schema_version, tenant_id, event_type, event_ts, event_ts_ms,
    event_date, event_hour_utc, session_id, amount_cents, latency_ms,
    attributes_json, kafka_topic, kafka_partition, kafka_offset, batch_id
  )
  VALUES (
    source.event_id, source.schema_version, source.tenant_id, source.event_type,
    source.event_ts, source.event_ts_ms, source.event_date, source.event_hour_utc,
    source.session_id, source.amount_cents, source.latency_ms,
    source.attributes_json, source.kafka_topic, source.kafka_partition,
    source.kafka_offset, source.batch_id
  );
"""

    @staticmethod
    def estimate_partition_pruning_savings(
        total_table_partitions: int,
        touched_partition_dates: Sequence[str],
        avg_partition_bytes: int = 128 * 1024 * 1024,
    ) -> Dict[str, Any]:
        """Quantify BigQuery bytes-scanned reduction from static target.event_date partition pruning."""
        if total_table_partitions <= 0:
            raise ValueError("total_table_partitions must be >= 1")
        if avg_partition_bytes < 0:
            raise ValueError("avg_partition_bytes must be >= 0")
        unique_touched = len({str(d).strip() for d in touched_partition_dates if str(d).strip()})
        scanned_partitions = min(total_table_partitions, max(1, unique_touched))
        unpruned_bytes = total_table_partitions * avg_partition_bytes
        pruned_bytes = scanned_partitions * avg_partition_bytes
        saved_bytes = max(0, unpruned_bytes - pruned_bytes)
        reduction_ratio = (saved_bytes / unpruned_bytes) if unpruned_bytes > 0 else 0.0
        return {
            "total_table_partitions": total_table_partitions,
            "scanned_partitions": scanned_partitions,
            "unpruned_bytes": unpruned_bytes,
            "pruned_bytes": pruned_bytes,
            "saved_bytes": saved_bytes,
            "bytes_reduction_ratio": round(reduction_ratio, 6),
        }


class SQLWarehouseLoader:
    """Analytical SQL warehouse loader executing staging deduplication and hourly mart rollups."""

    def __init__(self, db_path: Optional[Path] = None, prefer_duckdb: bool = True) -> None:
        self.use_duckdb = bool(prefer_duckdb and HAS_DUCKDB)
        if self.use_duckdb:
            target = str(db_path) if db_path is not None else ":memory:"
            self.conn = duckdb.connect(target)
        else:
            target = str(db_path) if db_path is not None else ":memory:"
            self.conn = sqlite3.connect(target)
        self._init_schema()

    @property
    def engine_name(self) -> str:
        return "duckdb" if self.use_duckdb else "sqlite3"

    def _init_schema(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS stg_telemetry_events (
                batch_id VARCHAR NOT NULL,
                event_id VARCHAR NOT NULL,
                schema_version VARCHAR NOT NULL,
                tenant_id VARCHAR NOT NULL,
                event_type VARCHAR NOT NULL,
                event_ts VARCHAR NOT NULL,
                event_ts_ms BIGINT NOT NULL,
                event_date VARCHAR NOT NULL,
                event_hour_utc INTEGER NOT NULL,
                session_id VARCHAR NOT NULL,
                amount_cents BIGINT NOT NULL,
                latency_ms DOUBLE NOT NULL,
                attributes_json VARCHAR NOT NULL,
                kafka_topic VARCHAR NOT NULL,
                kafka_partition INTEGER NOT NULL,
                kafka_offset BIGINT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS core_telemetry_events (
                event_id VARCHAR PRIMARY KEY,
                schema_version VARCHAR NOT NULL,
                tenant_id VARCHAR NOT NULL,
                event_type VARCHAR NOT NULL,
                event_ts VARCHAR NOT NULL,
                event_ts_ms BIGINT NOT NULL,
                event_date VARCHAR NOT NULL,
                event_hour_utc INTEGER NOT NULL,
                session_id VARCHAR NOT NULL,
                amount_cents BIGINT NOT NULL,
                latency_ms DOUBLE NOT NULL,
                attributes_json VARCHAR NOT NULL,
                kafka_topic VARCHAR NOT NULL,
                kafka_partition INTEGER NOT NULL,
                kafka_offset BIGINT NOT NULL,
                batch_id VARCHAR NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS mart_tenant_hourly_metrics (
                event_date VARCHAR NOT NULL,
                event_hour_utc INTEGER NOT NULL,
                tenant_id VARCHAR NOT NULL,
                event_type VARCHAR NOT NULL,
                event_count BIGINT NOT NULL,
                distinct_sessions BIGINT NOT NULL,
                total_amount_cents BIGINT NOT NULL,
                avg_latency_ms DOUBLE NOT NULL,
                max_latency_ms DOUBLE NOT NULL,
                min_event_ts VARCHAR NOT NULL,
                max_event_ts VARCHAR NOT NULL,
                PRIMARY KEY (event_date, event_hour_utc, tenant_id, event_type)
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS batch_commit_ledger (
                batch_id VARCHAR PRIMARY KEY,
                batch_sha256 VARCHAR NOT NULL,
                records_received BIGINT NOT NULL,
                new_unique_events_inserted BIGINT NOT NULL,
                duplicates_dropped BIGINT NOT NULL,
                late_events_dropped BIGINT NOT NULL,
                next_offsets_json VARCHAR NOT NULL,
                committed_at_utc VARCHAR NOT NULL
            )
            """
        )

    def load_micro_batch(
        self,
        batch_id: str,
        records: Sequence[KafkaRecord],
        late_events_dropped: int = 0,
        next_offsets_override: Optional[Dict[int, int]] = None,
    ) -> BatchLoadResult:
        """Stage a Kafka micro-batch, deduplicate by event_id in SQL, record the batch ledger, and refresh the hourly mart."""
        existing = self.conn.execute(
            """
            SELECT batch_sha256, records_received, new_unique_events_inserted,
                   duplicates_dropped, late_events_dropped, next_offsets_json
            FROM batch_commit_ledger
            WHERE batch_id = ?
            """,
            (batch_id,),
        ).fetchone()

        batch_sha256 = compute_batch_sha256(records)
        if existing is not None:
            saved_sha, saved_recv, _, _, saved_late, saved_offsets_json = existing
            if str(saved_sha) != batch_sha256:
                raise ValueError(
                    f"Batch ledger SHA-256 conflict for {batch_id}: expected {saved_sha}, got {batch_sha256}"
                )
            parsed_offsets = {int(k): int(v) for k, v in json.loads(str(saved_offsets_json)).items()}
            return BatchLoadResult(
                batch_id=batch_id,
                records_received=int(saved_recv),
                new_unique_events_inserted=0,
                duplicates_dropped=int(saved_recv),
                next_offsets=parsed_offsets,
                batch_sha256=batch_sha256,
                already_committed=True,
                late_events_dropped=int(saved_late),
            )

        if not records:
            resolved_offsets = dict(next_offsets_override) if next_offsets_override else {}
            return BatchLoadResult(
                batch_id=batch_id,
                records_received=0,
                new_unique_events_inserted=0,
                duplicates_dropped=0,
                next_offsets=resolved_offsets,
                batch_sha256=batch_sha256,
                already_committed=False,
                late_events_dropped=late_events_dropped,
            )

        rows = []
        next_offsets: Dict[int, int] = {}
        for rec in records:
            val = rec.value
            rows.append(
                (
                    batch_id,
                    val["event_id"],
                    val["schema_version"],
                    val["tenant_id"],
                    val["event_type"],
                    val["event_ts"],
                    int(val["event_ts_ms"]),
                    val["event_date"],
                    int(val["event_hour_utc"]),
                    val["session_id"],
                    int(val["amount_cents"]),
                    float(val["latency_ms"]),
                    val["attributes_json"],
                    rec.topic,
                    int(rec.partition),
                    int(rec.offset),
                )
            )
            next_offsets[rec.partition] = max(
                next_offsets.get(rec.partition, 0), rec.offset + 1
            )

        before_count = self.core_event_count()

        self.conn.execute("DELETE FROM stg_telemetry_events WHERE batch_id = ?", (batch_id,))
        chunk_size = 250
        for start in range(0, len(rows), chunk_size):
            chunk = rows[start : start + chunk_size]
            placeholders = ", ".join(["(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"] * len(chunk))
            flat_params = [item for tup in chunk for item in tup]
            self.conn.execute(
                f"""
                INSERT INTO stg_telemetry_events (
                    batch_id, event_id, schema_version, tenant_id, event_type,
                    event_ts, event_ts_ms, event_date, event_hour_utc, session_id,
                    amount_cents, latency_ms, attributes_json, kafka_topic,
                    kafka_partition, kafka_offset
                ) VALUES {placeholders}
                """,
                flat_params,
            )

        # Deduplicate intra-batch via ROW_NUMBER() and cross-batch via NOT EXISTS on core_telemetry_events
        self.conn.execute(
            """
            INSERT INTO core_telemetry_events (
                event_id, schema_version, tenant_id, event_type, event_ts,
                event_ts_ms, event_date, event_hour_utc, session_id, amount_cents,
                latency_ms, attributes_json, kafka_topic, kafka_partition,
                kafka_offset, batch_id
            )
            SELECT
                s.event_id, s.schema_version, s.tenant_id, s.event_type, s.event_ts,
                s.event_ts_ms, s.event_date, s.event_hour_utc, s.session_id, s.amount_cents,
                s.latency_ms, s.attributes_json, s.kafka_topic, s.kafka_partition,
                s.kafka_offset, s.batch_id
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY event_id
                        ORDER BY kafka_partition ASC, kafka_offset ASC
                    ) AS rn
                FROM stg_telemetry_events
                WHERE batch_id = ?
            ) AS s
            WHERE s.rn = 1
              AND NOT EXISTS (
                  SELECT 1
                  FROM core_telemetry_events AS c
                  WHERE c.event_id = s.event_id
              )
            """,
            (batch_id,),
        )

        # Rebuild affected dates in mart_tenant_hourly_metrics
        self.conn.execute("DELETE FROM mart_tenant_hourly_metrics")
        self.conn.execute(
            """
            INSERT INTO mart_tenant_hourly_metrics (
                event_date, event_hour_utc, tenant_id, event_type,
                event_count, distinct_sessions, total_amount_cents,
                avg_latency_ms, max_latency_ms, min_event_ts, max_event_ts
            )
            SELECT
                event_date,
                event_hour_utc,
                tenant_id,
                event_type,
                COUNT(*) AS event_count,
                COUNT(DISTINCT session_id) AS distinct_sessions,
                 COALESCE(SUM(amount_cents), 0) AS total_amount_cents,
                ROUND(AVG(latency_ms), 3) AS avg_latency_ms,
                ROUND(MAX(latency_ms), 3) AS max_latency_ms,
                MIN(event_ts) AS min_event_ts,
                MAX(event_ts) AS max_event_ts
            FROM core_telemetry_events
            GROUP BY event_date, event_hour_utc, tenant_id, event_type
            """
        )
        self.conn.execute("DELETE FROM stg_telemetry_events WHERE batch_id = ?", (batch_id,))

        after_count = self.core_event_count()
        inserted = after_count - before_count
        duplicates = len(records) - inserted
        if next_offsets_override is not None:
            for part, off in next_offsets_override.items():
                next_offsets[int(part)] = max(next_offsets.get(int(part), 0), int(off))

        committed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        self.conn.execute(
            """
            INSERT INTO batch_commit_ledger (
                batch_id, batch_sha256, records_received, new_unique_events_inserted,
                duplicates_dropped, late_events_dropped, next_offsets_json, committed_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch_id,
                batch_sha256,
                len(records),
                inserted,
                duplicates,
                int(late_events_dropped),
                json.dumps({str(k): int(v) for k, v in sorted(next_offsets.items())}, sort_keys=True),
                committed_at,
            ),
        )
        if not self.use_duckdb:
            self.conn.commit()

        return BatchLoadResult(
            batch_id=batch_id,
            records_received=len(records),
            new_unique_events_inserted=inserted,
            duplicates_dropped=duplicates,
            next_offsets=next_offsets,
            batch_sha256=batch_sha256,
            already_committed=False,
            late_events_dropped=int(late_events_dropped),
        )

    def fetch_batch_ledger(self) -> List[Dict[str, Any]]:
        """Return all committed micro-batch manifests in chronological order."""
        rows = self.conn.execute(
            """
            SELECT batch_id, batch_sha256, records_received, new_unique_events_inserted,
                   duplicates_dropped, late_events_dropped, next_offsets_json, committed_at_utc
            FROM batch_commit_ledger
            ORDER BY batch_id ASC
            """
        ).fetchall()
        result: List[Dict[str, Any]] = []
        for r in rows:
            result.append(
                {
                    "batch_id": r[0],
                    "batch_sha256": r[1],
                    "records_received": int(r[2]),
                    "new_unique_events_inserted": int(r[3]),
                    "duplicates_dropped": int(r[4]),
                    "late_events_dropped": int(r[5]),
                    "next_offsets": {int(k): int(v) for k, v in json.loads(str(r[6])).items()},
                    "committed_at_utc": r[7],
                }
            )
        return result

    def reconcile_checkpoint_offsets(self) -> Dict[int, int]:
        """Reconstruct the highest warehouse-committed Kafka offset per partition from the batch ledger."""
        checkpoints: Dict[int, int] = {}
        for entry in self.fetch_batch_ledger():
            for part, off in entry["next_offsets"].items():
                checkpoints[part] = max(checkpoints.get(part, 0), off)
        return checkpoints

    def core_event_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM core_telemetry_events").fetchone()
        return int(row[0]) if row else 0

    def total_amount_cents(self) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM core_telemetry_events"
        ).fetchone()
        return int(row[0]) if row else 0

    def fetch_hourly_mart(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT
                event_date, event_hour_utc, tenant_id, event_type,
                event_count, distinct_sessions, total_amount_cents,
                avg_latency_ms, max_latency_ms, min_event_ts, max_event_ts
            FROM mart_tenant_hourly_metrics
            ORDER BY event_date ASC, event_hour_utc ASC, tenant_id ASC, event_type ASC
            """
        ).fetchall()
        cols = [
            "event_date",
            "event_hour_utc",
            "tenant_id",
            "event_type",
            "event_count",
            "distinct_sessions",
            "total_amount_cents",
            "avg_latency_ms",
            "max_latency_ms",
            "min_event_ts",
            "max_event_ts",
        ]
        return [dict(zip(cols, r)) for r in rows]

    def compute_window_aggregations(
        self,
        window_size_sec: int = 60,
        slide_size_sec: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """Compute tumbling or sliding event-time window aggregations (e.g. 60s, 300s, 3600s) over core events.

        When slide_size_sec is None or equal to window_size_sec, computes disjoint tumbling windows
        whose sum of event_count and total_amount_cents strictly equals core_telemetry_events.
        When slide_size_sec < window_size_sec, expands each event into the overlapping sliding windows
        [window_start_ms, window_end_ms) of length window_size_sec aligned to slide_size_sec multiples.
        """
        if window_size_sec <= 0:
            raise ValueError("window_size_sec must be > 0")
        slide_sec = window_size_sec if slide_size_sec is None else int(slide_size_sec)
        if slide_sec <= 0 or slide_sec > window_size_sec or (window_size_sec % slide_sec) != 0:
            raise ValueError("slide_size_sec must be a positive divisor of window_size_sec")

        window_ms = int(window_size_sec) * 1000
        slide_ms = int(slide_sec) * 1000
        overlap_factor = window_ms // slide_ms

        if overlap_factor == 1:
            rows = self.conn.execute(
                """
                SELECT
                    (event_ts_ms / ?) * ? AS window_start_ms,
                    ((event_ts_ms / ?) * ?) + ? AS window_end_ms,
                    tenant_id,
                    event_type,
                    COUNT(*) AS event_count,
                    COUNT(DISTINCT session_id) AS distinct_sessions,
                    COALESCE(SUM(amount_cents), 0) AS total_amount_cents,
                    ROUND(AVG(latency_ms), 3) AS avg_latency_ms
                FROM core_telemetry_events
                GROUP BY 1, 2, 3, 4
                ORDER BY window_start_ms ASC, tenant_id ASC, event_type ASC
                """,
                (window_ms, window_ms, window_ms, window_ms, window_ms),
            ).fetchall()
        else:
            # Generate k in 0..(overlap_factor - 1) via SQL UNION ALL so both DuckDB and SQLite execute natively
            offsets_union = " UNION ALL ".join(f"SELECT {k} AS k" for k in range(overlap_factor))
            rows = self.conn.execute(
                f"""
                WITH hop_offsets AS ({offsets_union}),
                expanded AS (
                    SELECT
                        ((c.event_ts_ms / ?) - h.k) * ? AS window_start_ms,
                        (((c.event_ts_ms / ?) - h.k) * ?) + ? AS window_end_ms,
                        c.tenant_id,
                        c.event_type,
                        c.session_id,
                        c.amount_cents,
                        c.latency_ms
                    FROM core_telemetry_events AS c
                    CROSS JOIN hop_offsets AS h
                )
                SELECT
                    window_start_ms,
                    window_end_ms,
                    tenant_id,
                    event_type,
                    COUNT(*) AS event_count,
                    COUNT(DISTINCT session_id) AS distinct_sessions,
                    COALESCE(SUM(amount_cents), 0) AS total_amount_cents,
                    ROUND(AVG(latency_ms), 3) AS avg_latency_ms
                FROM expanded
                GROUP BY 1, 2, 3, 4
                ORDER BY window_start_ms ASC, tenant_id ASC, event_type ASC
                """,
                (slide_ms, slide_ms, slide_ms, slide_ms, window_ms),
            ).fetchall()

        result: List[Dict[str, Any]] = []
        for r in rows:
            result.append(
                {
                    "window_start_ms": int(r[0]),
                    "window_end_ms": int(r[1]),
                    "window_size_sec": int(window_size_sec),
                    "slide_size_sec": int(slide_sec),
                    "tenant_id": str(r[2]),
                    "event_type": str(r[3]),
                    "event_count": int(r[4]),
                    "distinct_sessions": int(r[5]),
                    "total_amount_cents": int(r[6]),
                    "avg_latency_ms": float(r[7]),
                }
            )
        return result
