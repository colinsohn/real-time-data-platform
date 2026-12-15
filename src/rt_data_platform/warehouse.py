"""SQL Warehouse Loader (DuckDB / SQLite execution) and BigQuery Standard SQL DDL/MERGE compiler."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import uuid
from typing import Any, Dict, List, Optional, Sequence

from .data_quality import DataQualityGate
from .kafka_log import KafkaRecord

try:
    import duckdb  # type: ignore

    HAS_DUCKDB = True
except ImportError:  # pragma: no cover
    duckdb = None  # type: ignore
    HAS_DUCKDB = False


class WarehouseTransactionStateError(RuntimeError):
    """Rollback could not be confirmed; reopen and reconcile before more work."""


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
    quality_passed: bool = True
    quality_blocked: bool = False
    quality_report: Optional[Dict[str, Any]] = None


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

    def compile_scd2_point_in_time_enrichment(self) -> str:
        """Compile BigQuery Standard SQL DDL and point-in-time SCD Type 2 enrichment query."""
        core = self.fq_table("core_telemetry_events")
        dim = self.fq_table("dim_tenant_tier_scd2")
        return f"""-- BigQuery SCD Type 2 Tenant Tier Dimension & Point-in-Time Enrichment
CREATE TABLE IF NOT EXISTS {dim} (
  surrogate_key STRING NOT NULL,
  tenant_id STRING NOT NULL,
  tier STRING NOT NULL,
  discount_bps INT64 NOT NULL,
  region STRING NOT NULL,
  valid_from_ms INT64 NOT NULL,
  valid_to_ms INT64,
  is_current BOOL NOT NULL,
  version_seq INT64 NOT NULL
)
CLUSTER BY tenant_id, valid_from_ms;

SELECT
  e.event_id,
  e.tenant_id,
  e.event_ts_ms,
  e.amount_cents,
  COALESCE(d.tier, 'unknown') AS point_in_time_tier,
  COALESCE(d.discount_bps, 0) AS point_in_time_discount_bps,
  DIV(e.amount_cents * (10000 - COALESCE(d.discount_bps, 0)), 10000) AS net_amount_cents,
  d.version_seq AS dimension_version_seq
FROM {core} AS e
LEFT JOIN {dim} AS d
  ON e.tenant_id = d.tenant_id
 AND e.event_ts_ms >= d.valid_from_ms
 AND (d.valid_to_ms IS NULL OR e.event_ts_ms < d.valid_to_ms);
"""


class SQLWarehouseLoader:
    """Analytical SQL warehouse loader executing staging deduplication and hourly mart rollups."""

    def __init__(self, db_path: Optional[Path] = None, prefer_duckdb: bool = True,
                 duckdb_staging: str = "arrow") -> None:
        if duckdb_staging not in ("arrow", "values"):
            raise ValueError("duckdb_staging must be arrow or values")
        self.use_duckdb = bool(prefer_duckdb and HAS_DUCKDB)
        self.staging_backend = duckdb_staging if self.use_duckdb else "values"
        if self.use_duckdb:
            target = str(db_path) if db_path is not None else ":memory:"
            self.conn = duckdb.connect(target)
        else:
            target = str(db_path) if db_path is not None else ":memory:"
            self.conn = sqlite3.connect(target, check_same_thread=False)
        self._transaction_broken = False
        self._init_schema()

    def _insert_staging_rows(self, rows) -> None:
        columns = ("batch_id", "event_id", "schema_version", "tenant_id", "event_type",
                   "event_ts", "event_ts_ms", "event_date", "event_hour_utc", "session_id",
                   "amount_cents", "latency_ms", "attributes_json", "kafka_topic",
                   "kafka_partition", "kafka_offset")
        column_sql = ", ".join(columns)
        if self.staging_backend == "arrow":
            import pyarrow as pa
            types = [pa.string()] * len(columns)
            for index in (6, 8, 10, 14, 15):
                types[index] = pa.int64()
            types[11] = pa.float64()
            # Build explicit typed columns; never rely on inferred null/numeric
            # types or SQL interpolation of event values. Caller owns the SQL tx.
            table = pa.Table.from_arrays(
                [pa.array([row[i] for row in rows], type=kind, from_pandas=False)
                 for i, kind in enumerate(types)], names=list(columns))
            name = "_rt_stage_" + uuid.uuid4().hex
            try:
                self.conn.register(name, table)
                self.conn.execute(f'INSERT INTO stg_telemetry_events ({column_sql}) SELECT {column_sql} FROM "{name}"')
            finally:
                try:
                    # Also clean up if registration succeeded but its caller
                    # observed an error/acknowledgement loss.
                    self.conn.unregister(name)
                except Exception as error:
                    self._transaction_broken = True
                    raise WarehouseTransactionStateError(
                        "Arrow view cleanup failed; close/reopen before retrying") from error
        else:
            # Retain the exact 250-row parameterized path as SQLite fallback and
            # explicit DuckDB comparison mode. No implicit Arrow-error fallback.
            for start in range(0, len(rows), 250):
                chunk = rows[start:start + 250]
                placeholders = ", ".join(["(" + ", ".join(["?"] * 16) + ")"] * len(chunk))
                self.conn.execute(f"INSERT INTO stg_telemetry_events ({column_sql}) VALUES {placeholders}",
                                  [item for row in chunk for item in row])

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
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dq_audit_log (
                batch_id VARCHAR NOT NULL,
                passed INTEGER NOT NULL,
                blocked_promotion INTEGER NOT NULL,
                staged_rows BIGINT NOT NULL,
                baseline_core_rows BIGINT NOT NULL,
                checks_json VARCHAR NOT NULL,
                evaluated_at_utc VARCHAR NOT NULL
            )
            """
        )

    def load_micro_batch(
        self,
        batch_id: str,
        records: Sequence[KafkaRecord],
        late_events_dropped: int = 0,
        next_offsets_override: Optional[Dict[int, int]] = None,
        record_offsets: bool = True,
        quality_gate: Optional[DataQualityGate] = None,
    ) -> BatchLoadResult:
        """Commit staging, quality audit, core/mart, checkpoint and ledger together.

        The loader owns this transaction; an existing caller transaction is
        rejected before BEGIN or any rollback handler is installed. A blocked
        quality gate commits only its audit/cleanup and does not advance offsets.
        Kafka/log offsets remain a separate post-SQL commit, recovered by ledger.
        """
        if self._transaction_broken:
            raise WarehouseTransactionStateError("Reopen the warehouse and reconcile its ledger before retrying")
        # DuckDB has no Python in_transaction property. Two separate autocommit
        # statements have different transaction IDs; a caller-owned transaction
        # retains the same ID. Detect it before nested BEGIN can abort it.
        if self.use_duckdb:
            first = self.conn.execute("SELECT txid_current()").fetchone()[0]
            second = self.conn.execute("SELECT txid_current()").fetchone()[0]
            caller_transaction = first == second
        else:
            caller_transaction = self.conn.in_transaction
        if caller_transaction:
            raise RuntimeError("load_micro_batch requires an idle, exclusively owned connection")
        self.conn.execute("BEGIN TRANSACTION")
        try:
            result = self._load_micro_batch_in_transaction(
                batch_id, records, late_events_dropped, next_offsets_override,
                record_offsets, quality_gate,
            )
            self.conn.execute("COMMIT")
            return result
        except BaseException as error:
            try:
                self.conn.execute("ROLLBACK")
            except Exception:
                # E.g. COMMIT succeeded but its acknowledgement was lost. Never
                # claim rollback or keep processing an uncertain connection.
                self._transaction_broken = True
                raise WarehouseTransactionStateError(
                    "Warehouse transaction outcome uncertain; close/reopen and reconcile the ledger"
                ) from error
            raise

    def _load_micro_batch_in_transaction(
        self,
        batch_id: str,
        records: Sequence[KafkaRecord],
        late_events_dropped: int = 0,
        next_offsets_override: Optional[Dict[int, int]] = None,
        record_offsets: bool = True,
        quality_gate: Optional[DataQualityGate] = None,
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
            if record_offsets:
                next_offsets[rec.partition] = max(
                    next_offsets.get(rec.partition, 0), rec.offset + 1
                )

        before_count = self.core_event_count()

        self.conn.execute("DELETE FROM stg_telemetry_events WHERE batch_id = ?", (batch_id,))
        self._insert_staging_rows(rows)

        quality_passed = True
        quality_report_dict: Optional[Dict[str, Any]] = None
        if quality_gate is not None:
            dq_report = quality_gate.evaluate_staging_batch(self.conn, batch_id)
            quality_passed = dq_report.passed
            quality_report_dict = dq_report.to_dict()
            self.conn.execute(
                """
                INSERT INTO dq_audit_log (
                    batch_id, passed, blocked_promotion, staged_rows,
                    baseline_core_rows, checks_json, evaluated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dq_report.batch_id,
                    1 if dq_report.passed else 0,
                    1 if dq_report.blocked_promotion else 0,
                    dq_report.staged_rows,
                    dq_report.baseline_core_rows,
                    json.dumps(quality_report_dict["checks"], sort_keys=True),
                    dq_report.evaluated_at_utc,
                ),
            )
            if dq_report.blocked_promotion:
                self.conn.execute("DELETE FROM stg_telemetry_events WHERE batch_id = ?", (batch_id,))
                return BatchLoadResult(
                    batch_id=batch_id,
                    records_received=len(records),
                    new_unique_events_inserted=0,
                    duplicates_dropped=0,
                    next_offsets={},
                    batch_sha256=batch_sha256,
                    already_committed=False,
                    late_events_dropped=int(late_events_dropped),
                    quality_passed=False,
                    quality_blocked=True,
                    quality_report=quality_report_dict,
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
        return BatchLoadResult(
            batch_id=batch_id,
            records_received=len(records),
            new_unique_events_inserted=inserted,
            duplicates_dropped=duplicates,
            next_offsets=next_offsets,
            batch_sha256=batch_sha256,
            already_committed=False,
            late_events_dropped=int(late_events_dropped),
            quality_passed=quality_passed,
            quality_blocked=False,
            quality_report=quality_report_dict,
        )

    def fetch_dq_audit_log(self) -> List[Dict[str, Any]]:
        """Return all data-quality gate evaluation entries in chronological order."""
        rows = self.conn.execute(
            """
            SELECT batch_id, passed, blocked_promotion, staged_rows,
                   baseline_core_rows, checks_json, evaluated_at_utc
            FROM dq_audit_log
            ORDER BY evaluated_at_utc ASC, batch_id ASC
            """
        ).fetchall()
        out: List[Dict[str, Any]] = []
        for r in rows:
            out.append(
                {
                    "batch_id": r[0],
                    "passed": bool(r[1]),
                    "blocked_promotion": bool(r[2]),
                    "staged_rows": int(r[3]),
                    "baseline_core_rows": int(r[4]),
                    "checks": json.loads(str(r[5])),
                    "evaluated_at_utc": r[6],
                }
            )
        return out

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

    def export_parquet_micro_batch(
        self,
        output_path: Path,
        compression: str = "ZSTD",
        batch_id: Optional[str] = None,
        manifest_path: Optional[Path] = None,
    ) -> Dict[str, Any]:
        """Export deduplicated core events to an atomic Parquet file with SHA-256 and conservation manifest."""
        if not self.use_duckdb:
            raise RuntimeError("Columnar Parquet export requires DuckDB")

        codec = str(compression).upper().strip()
        allowed_codecs = {"ZSTD", "SNAPPY", "GZIP", "UNCOMPRESSED"}
        if codec not in allowed_codecs:
            raise ValueError(f"Unsupported Parquet compression '{compression}'; expected one of {sorted(allowed_codecs)}")

        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        resolved_manifest = (
            Path(manifest_path)
            if manifest_path is not None
            else target.with_name(target.stem + ".manifest.json")
        )

        # Fetch canonical rows to compute honest raw NDJSON byte baseline & SQL conservation totals
        if batch_id is not None:
            sql_rows = self.conn.execute(
                """
                SELECT event_id, schema_version, tenant_id, event_type, event_ts,
                       event_ts_ms, event_date, event_hour_utc, session_id, amount_cents,
                       latency_ms, attributes_json, kafka_topic, kafka_partition,
                       kafka_offset, batch_id
                FROM core_telemetry_events
                WHERE batch_id = ?
                ORDER BY event_ts_ms ASC, event_id ASC
                """,
                (batch_id,),
            ).fetchall()
        else:
            sql_rows = self.conn.execute(
                """
                SELECT event_id, schema_version, tenant_id, event_type, event_ts,
                       event_ts_ms, event_date, event_hour_utc, session_id, amount_cents,
                       latency_ms, attributes_json, kafka_topic, kafka_partition,
                       kafka_offset, batch_id
                FROM core_telemetry_events
                ORDER BY event_ts_ms ASC, event_id ASC
                """
            ).fetchall()

        col_names = [
            "event_id",
            "schema_version",
            "tenant_id",
            "event_type",
            "event_ts",
            "event_ts_ms",
            "event_date",
            "event_hour_utc",
            "session_id",
            "amount_cents",
            "latency_ms",
            "attributes_json",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "batch_id",
        ]
        raw_json_bytes = sum(
            len((json.dumps(dict(zip(col_names, row)), sort_keys=True) + "\n").encode("utf-8"))
            for row in sql_rows
        )
        expected_row_count = len(sql_rows)
        expected_total_cents = sum(int(row[9]) for row in sql_rows)

        # Write to sibling temporary file, fsync, and atomically replace target
        fd, tmp_name = tempfile.mkstemp(
            dir=str(target.parent),
            prefix=target.name + ".",
            suffix=".tmp",
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            escaped_tmp = str(tmp_path).replace("'", "''")
            if batch_id is not None:
                escaped_bid = str(batch_id).replace("'", "''")
                query = (
                    "SELECT event_id, schema_version, tenant_id, event_type, event_ts, "
                    "event_ts_ms, event_date, event_hour_utc, session_id, amount_cents, "
                    "latency_ms, attributes_json, kafka_topic, kafka_partition, "
                    f"kafka_offset, batch_id FROM core_telemetry_events WHERE batch_id = '{escaped_bid}' "
                    "ORDER BY event_ts_ms ASC, event_id ASC"
                )
            else:
                query = (
                    "SELECT event_id, schema_version, tenant_id, event_type, event_ts, "
                    "event_ts_ms, event_date, event_hour_utc, session_id, amount_cents, "
                    "latency_ms, attributes_json, kafka_topic, kafka_partition, "
                    "kafka_offset, batch_id FROM core_telemetry_events "
                    "ORDER BY event_ts_ms ASC, event_id ASC"
                )
            self.conn.execute(
                f"COPY ({query}) TO '{escaped_tmp}' (FORMAT PARQUET, COMPRESSION '{codec}')"
            )
            with open(tmp_path, "rb") as fh:
                os.fsync(fh.fileno())
            os.replace(tmp_path, target)
            tmp_path = None  # type: ignore[assignment]
        finally:
            if tmp_path is not None and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

        # Read-back verification from the published Parquet file
        escaped_target = str(target).replace("'", "''")
        readback = self.conn.execute(
            f"SELECT COUNT(*), COALESCE(SUM(amount_cents), 0) FROM read_parquet('{escaped_target}')"
        ).fetchone()
        pq_rows = int(readback[0]) if readback else 0
        pq_cents = int(readback[1]) if readback else 0
        if pq_rows != expected_row_count or pq_cents != expected_total_cents:
            raise RuntimeError(
                f"Parquet read-back mismatch: rows {pq_rows} vs {expected_row_count}, "
                f"cents {pq_cents} vs {expected_total_cents}"
            )

        parquet_bytes = target.stat().st_size
        sha256_hash = hashlib.sha256(target.read_bytes()).hexdigest()
        compression_ratio = round(raw_json_bytes / max(parquet_bytes, 1), 3) if expected_row_count > 0 else 1.0

        manifest: Dict[str, Any] = {
            "parquet_file": target.name,
            "parquet_path": str(target),
            "compression": codec,
            "batch_id_filter": batch_id,
            "row_count": pq_rows,
            "total_amount_cents": pq_cents,
            "raw_ndjson_bytes": raw_json_bytes,
            "parquet_bytes": parquet_bytes,
            "compression_ratio_vs_ndjson": compression_ratio,
            "parquet_sha256": sha256_hash,
            "exported_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        }

        m_tmp: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=resolved_manifest.parent,
                prefix=resolved_manifest.name + ".",
                suffix=".tmp",
                delete=False,
            ) as mfh:
                m_tmp = Path(mfh.name)
                json.dump(manifest, mfh, indent=2, sort_keys=True)
                mfh.write("\n")
                mfh.flush()
                os.fsync(mfh.fileno())
            os.replace(m_tmp, resolved_manifest)
            m_tmp = None
        finally:
            if m_tmp is not None:
                m_tmp.unlink(missing_ok=True)

        manifest["manifest_path"] = str(resolved_manifest)
        return manifest

    def verify_parquet_manifest(self, manifest_path: Path) -> Dict[str, Any]:
        """Verify Parquet file SHA-256 digest, row count, and financial conservation against its manifest."""
        if not self.use_duckdb:
            raise RuntimeError("Parquet manifest verification requires DuckDB")
        mpath = Path(manifest_path)
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
        pq_path = Path(manifest["parquet_path"])
        if not pq_path.exists():
            pq_path = mpath.parent / str(manifest["parquet_file"])
        if not pq_path.exists():
            raise FileNotFoundError(f"Parquet file missing: {pq_path}")

        actual_sha256 = hashlib.sha256(pq_path.read_bytes()).hexdigest()
        if actual_sha256 != manifest["parquet_sha256"]:
            raise ValueError(
                f"Parquet SHA-256 mismatch for {pq_path.name}: expected {manifest['parquet_sha256']}, got {actual_sha256}"
            )

        escaped = str(pq_path).replace("'", "''")
        readback = self.conn.execute(
            f"SELECT COUNT(*), COALESCE(SUM(amount_cents), 0) FROM read_parquet('{escaped}')"
        ).fetchone()
        obs_rows = int(readback[0]) if readback else 0
        obs_cents = int(readback[1]) if readback else 0
        if obs_rows != int(manifest["row_count"]) or obs_cents != int(manifest["total_amount_cents"]):
            raise ValueError(
                f"Parquet conservation mismatch: rows {obs_rows} vs {manifest['row_count']}, "
                f"cents {obs_cents} vs {manifest['total_amount_cents']}"
            )
        return {
            "verified": True,
            "parquet_file": pq_path.name,
            "sha256_match": True,
            "row_count": obs_rows,
            "total_amount_cents": obs_cents,
        }
