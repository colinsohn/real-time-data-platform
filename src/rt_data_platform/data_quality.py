"""SQL Data Quality Assertions & Statistical Drift Monitors blocking staging promotion on anomalies."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import math
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class QualityPolicy:
    """Declarative SQL batch quality and drift thresholds."""

    max_duplicate_ratio: float = 0.50
    max_single_amount_cents: int = 10_000_000
    max_latency_p95_ms: float = 2_000.0
    max_empty_attributes_ratio: float = 0.50
    min_batch_rows_for_drift: int = 20
    min_baseline_rows_for_drift: int = 50
    max_amount_mean_zscore: float = 4.0
    max_latency_mean_zscore: float = 4.0
    min_baseline_std_floor: float = 1.0
    allowed_event_types: Tuple[str, ...] = (
        "payment_authorized",
        "payment_captured",
        "refund_issued",
        "checkout_started",
        "api_request",
    )


@dataclass(frozen=True)
class QualityCheckResult:
    """Single SQL assertion or drift check outcome."""

    name: str
    passed: bool
    severity: str  # "BLOCKING" | "WARNING"
    observed_value: float
    threshold: float
    detail: str


@dataclass(frozen=True)
class BatchQualityReport:
    """Complete data-quality evaluation report for a staged micro-batch."""

    batch_id: str
    passed: bool
    blocked_promotion: bool
    staged_rows: int
    baseline_core_rows: int
    checks: Tuple[QualityCheckResult, ...]
    evaluated_at_utc: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "passed": self.passed,
            "blocked_promotion": self.blocked_promotion,
            "staged_rows": self.staged_rows,
            "baseline_core_rows": self.baseline_core_rows,
            "checks": [asdict(c) for c in self.checks],
            "evaluated_at_utc": self.evaluated_at_utc,
        }


class DataQualityGate:
    """Evaluates SQL data quality and distribution-drift assertions over stg_telemetry_events
    against historical core_telemetry_events before promoting a micro-batch."""

    def __init__(self, policy: Optional[QualityPolicy] = None) -> None:
        self.policy = policy or QualityPolicy()

    def evaluate_staging_batch(self, conn: Any, batch_id: str) -> BatchQualityReport:
        """Run all configured SQL quality gates and drift monitors on `stg_telemetry_events` for `batch_id`."""
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

        summary_row = conn.execute(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT event_id) AS distinct_event_ids,
                SUM(CASE WHEN amount_cents < 0 THEN 1 ELSE 0 END) AS negative_amounts,
                COALESCE(MAX(amount_cents), 0) AS max_amount_cents,
                SUM(CASE WHEN latency_ms < 0 THEN 1 ELSE 0 END) AS negative_latencies,
                SUM(CASE WHEN event_id = '' OR tenant_id = '' OR session_id = '' THEN 1 ELSE 0 END) AS blank_keys,
                SUM(CASE WHEN attributes_json = '{}' OR attributes_json = '' THEN 1 ELSE 0 END) AS empty_attrs,
                COALESCE(AVG(CAST(amount_cents AS DOUBLE)), 0.0) AS mean_amount_cents,
                COALESCE(AVG(CAST(latency_ms AS DOUBLE)), 0.0) AS mean_latency_ms
            FROM stg_telemetry_events
            WHERE batch_id = ?
            """,
            (batch_id,),
        ).fetchone()

        total_rows = int(summary_row[0]) if summary_row and summary_row[0] is not None else 0
        if total_rows == 0:
            return BatchQualityReport(
                batch_id=batch_id,
                passed=True,
                blocked_promotion=False,
                staged_rows=0,
                baseline_core_rows=0,
                checks=(),
                evaluated_at_utc=now_utc,
            )

        distinct_ids = int(summary_row[1])
        negative_amounts = int(summary_row[2])
        max_amount_cents = int(summary_row[3])
        negative_latencies = int(summary_row[4])
        blank_keys = int(summary_row[5])
        empty_attrs = int(summary_row[6])
        batch_mean_amount = float(summary_row[7])
        batch_mean_latency = float(summary_row[8])

        # Cross-batch duplicates already present in core_telemetry_events
        cross_dup_row = conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT DISTINCT s.event_id
                FROM stg_telemetry_events AS s
                INNER JOIN core_telemetry_events AS c
                  ON c.event_id = s.event_id
                WHERE s.batch_id = ?
            ) AS overlap_ids
            """,
            (batch_id,),
        ).fetchone()
        cross_batch_dups = int(cross_dup_row[0]) if cross_dup_row and cross_dup_row[0] is not None else 0
        new_unique_rows = max(0, distinct_ids - cross_batch_dups)
        total_duplicate_rows = max(0, total_rows - new_unique_rows)
        duplicate_ratio = total_duplicate_rows / total_rows

        # Event-type domain validation in SQL
        placeholders = ", ".join(["?"] * len(self.policy.allowed_event_types))
        unknown_type_row = conn.execute(
            f"""
            SELECT COUNT(*)
            FROM stg_telemetry_events
            WHERE batch_id = ?
              AND event_type NOT IN ({placeholders})
            """,
            (batch_id, *self.policy.allowed_event_types),
        ).fetchone()
        unknown_event_types = int(unknown_type_row[0]) if unknown_type_row else 0

        # Exact p95 latency computed deterministically in SQL-ordered values (works in both DuckDB & SQLite)
        lat_rows = conn.execute(
            """
            SELECT latency_ms
            FROM stg_telemetry_events
            WHERE batch_id = ?
            ORDER BY latency_ms ASC
            """,
            (batch_id,),
        ).fetchall()
        lat_vals = [float(r[0]) for r in lat_rows]
        p95_idx = min(len(lat_vals) - 1, max(0, int(math.ceil(0.95 * len(lat_vals))) - 1))
        latency_p95 = lat_vals[p95_idx] if lat_vals else 0.0

        # Historical baseline stats from core_telemetry_events for drift detection
        # Use AVG(x) and AVG(x*x) - AVG(x)^2 so the exact same SQL executes identically on DuckDB & SQLite.
        base_row = conn.execute(
            """
            SELECT
                COUNT(*) AS n,
                COALESCE(AVG(CAST(amount_cents AS DOUBLE)), 0.0) AS mean_amt,
                COALESCE(AVG(CAST(amount_cents AS DOUBLE) * CAST(amount_cents AS DOUBLE)), 0.0) AS mean_amt_sq,
                COALESCE(AVG(CAST(latency_ms AS DOUBLE)), 0.0) AS mean_lat,
                COALESCE(AVG(CAST(latency_ms AS DOUBLE) * CAST(latency_ms AS DOUBLE)), 0.0) AS mean_lat_sq
            FROM core_telemetry_events
            """
        ).fetchone()
        baseline_n = int(base_row[0]) if base_row and base_row[0] is not None else 0
        base_mean_amt = float(base_row[1]) if base_row else 0.0
        base_var_amt = max(0.0, float(base_row[2]) - base_mean_amt * base_mean_amt) if base_row else 0.0
        base_std_amt = max(self.policy.min_baseline_std_floor, math.sqrt(base_var_amt))
        base_mean_lat = float(base_row[3]) if base_row else 0.0
        base_var_lat = max(0.0, float(base_row[4]) - base_mean_lat * base_mean_lat) if base_row else 0.0
        base_std_lat = max(self.policy.min_baseline_std_floor, math.sqrt(base_var_lat))

        checks: List[QualityCheckResult] = [
            QualityCheckResult(
                name="non_empty_required_keys",
                passed=(blank_keys == 0),
                severity="BLOCKING",
                observed_value=float(blank_keys),
                threshold=0.0,
                detail=f"blank_keys={blank_keys} out of {total_rows} staged rows",
            ),
            QualityCheckResult(
                name="non_negative_monetary_amounts",
                passed=(negative_amounts == 0),
                severity="BLOCKING",
                observed_value=float(negative_amounts),
                threshold=0.0,
                detail=f"negative_amount_rows={negative_amounts}",
            ),
            QualityCheckResult(
                name="max_single_amount_bound",
                passed=(max_amount_cents <= self.policy.max_single_amount_cents),
                severity="BLOCKING",
                observed_value=float(max_amount_cents),
                threshold=float(self.policy.max_single_amount_cents),
                detail=f"max_amount_cents={max_amount_cents} <= {self.policy.max_single_amount_cents}",
            ),
            QualityCheckResult(
                name="non_negative_latency",
                passed=(negative_latencies == 0),
                severity="BLOCKING",
                observed_value=float(negative_latencies),
                threshold=0.0,
                detail=f"negative_latency_rows={negative_latencies}",
            ),
            QualityCheckResult(
                name="allowed_event_type_domain",
                passed=(unknown_event_types == 0),
                severity="BLOCKING",
                observed_value=float(unknown_event_types),
                threshold=0.0,
                detail=f"unknown_event_types={unknown_event_types}",
            ),
            QualityCheckResult(
                name="batch_duplicate_ratio",
                passed=(duplicate_ratio <= self.policy.max_duplicate_ratio),
                severity="BLOCKING",
                observed_value=round(duplicate_ratio, 6),
                threshold=self.policy.max_duplicate_ratio,
                detail=f"duplicate_rows={total_duplicate_rows}/{total_rows} ({duplicate_ratio:.4f})",
            ),
            QualityCheckResult(
                name="latency_p95_sla",
                passed=(latency_p95 <= self.policy.max_latency_p95_ms),
                severity="BLOCKING",
                observed_value=round(latency_p95, 3),
                threshold=self.policy.max_latency_p95_ms,
                detail=f"staged_p95_latency_ms={latency_p95:.3f} <= {self.policy.max_latency_p95_ms:.3f}",
            ),
            QualityCheckResult(
                name="empty_attributes_ratio",
                passed=((empty_attrs / total_rows) <= self.policy.max_empty_attributes_ratio),
                severity="WARNING",
                observed_value=round(empty_attrs / total_rows, 6),
                threshold=self.policy.max_empty_attributes_ratio,
                detail=f"empty_attrs={empty_attrs}/{total_rows}",
            ),
        ]

        # Statistical drift checks (batch mean vs historical population mean, normalized by standard error)
        if (
            total_rows >= self.policy.min_batch_rows_for_drift
            and baseline_n >= self.policy.min_baseline_rows_for_drift
        ):
            se_amt = max(self.policy.min_baseline_std_floor, base_std_amt / math.sqrt(total_rows))
            amt_z = abs(batch_mean_amount - base_mean_amt) / se_amt
            checks.append(
                QualityCheckResult(
                    name="amount_mean_drift_zscore",
                    passed=(amt_z <= self.policy.max_amount_mean_zscore),
                    severity="BLOCKING",
                    observed_value=round(amt_z, 4),
                    threshold=self.policy.max_amount_mean_zscore,
                    detail=(
                        f"batch_mean={batch_mean_amount:.2f} vs baseline_mean={base_mean_amt:.2f} "
                        f"(baseline_std={base_std_amt:.2f}, se={se_amt:.2f}, z={amt_z:.3f})"
                    ),
                )
            )

            se_lat = max(self.policy.min_baseline_std_floor, base_std_lat / math.sqrt(total_rows))
            lat_z = abs(batch_mean_latency - base_mean_lat) / se_lat
            checks.append(
                QualityCheckResult(
                    name="latency_mean_drift_zscore",
                    passed=(lat_z <= self.policy.max_latency_mean_zscore),
                    severity="BLOCKING",
                    observed_value=round(lat_z, 4),
                    threshold=self.policy.max_latency_mean_zscore,
                    detail=(
                        f"batch_mean={batch_mean_latency:.2f} vs baseline_mean={base_mean_lat:.2f} "
                        f"(baseline_std={base_std_lat:.2f}, se={se_lat:.2f}, z={lat_z:.3f})"
                    ),
                )
            )

        blocked = any((not c.passed) and c.severity == "BLOCKING" for c in checks)
        all_passed = all(c.passed for c in checks)

        return BatchQualityReport(
            batch_id=batch_id,
            passed=all_passed,
            blocked_promotion=blocked,
            staged_rows=total_rows,
            baseline_core_rows=baseline_n,
            checks=tuple(checks),
            evaluated_at_utc=now_utc,
        )


def serialize_quality_report(report: BatchQualityReport) -> str:
    return json.dumps(report.to_dict(), sort_keys=True)
