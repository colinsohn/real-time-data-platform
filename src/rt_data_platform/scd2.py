"""Point-in-Time Slowly Changing Dimension Type 2 (SCD2) Enrichment Store.

Maintains non-overlapping half-open [valid_from_ms, valid_to_ms) customer tier
history in DuckDB or SQLite and enriches streaming telemetry events strictly
as of each event's event_ts_ms (preventing future dimension leakage on both
historical and late-arriving records).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import sqlite3
from typing import Any, Dict, List, Optional

from .warehouse import SQLWarehouseLoader

ALLOWED_TIERS = frozenset({"free", "growth", "enterprise", "strategic"})


@dataclass(frozen=True)
class SCD2VersionRecord:
    """Single immutable SCD Type 2 version row for a tenant."""

    surrogate_key: str
    tenant_id: str
    tier: str
    discount_bps: int
    region: str
    valid_from_ms: int
    valid_to_ms: Optional[int]
    is_current: bool
    version_seq: int


@dataclass(frozen=True)
class EnrichedEventRecord:
    """Telemetry event enriched with its point-in-time customer tier dimension."""

    event_id: str
    tenant_id: str
    event_type: str
    event_ts_ms: int
    amount_cents: int
    tier: str
    discount_bps: int
    net_amount_cents: int
    region: str
    dimension_version_seq: Optional[int]
    matched_point_in_time: bool
    as_of_valid_from_ms: Optional[int]
    as_of_valid_to_ms: Optional[int]


@dataclass(frozen=True)
class SCD2InvariantReport:
    """Audit result verifying half-open non-overlapping contiguous SCD2 intervals."""

    tenants_checked: int
    total_versions: int
    valid: bool
    violations: List[str]


class CustomerTierSCD2Store:
    """Transactional SCD Type 2 dimension table and point-in-time SQL enrichment engine."""

    def __init__(self, warehouse: SQLWarehouseLoader) -> None:
        self.warehouse = warehouse
        self.conn = warehouse.conn
        self.use_duckdb = warehouse.use_duckdb
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dim_tenant_tier_scd2 (
                surrogate_key VARCHAR PRIMARY KEY,
                tenant_id VARCHAR NOT NULL,
                tier VARCHAR NOT NULL,
                discount_bps INTEGER NOT NULL,
                region VARCHAR NOT NULL,
                valid_from_ms BIGINT NOT NULL,
                valid_to_ms BIGINT,
                is_current INTEGER NOT NULL,
                version_seq INTEGER NOT NULL
            )
            """
        )
        if not self.use_duckdb:
            self.conn.commit()

    def _in_caller_transaction(self) -> bool:
        if self.use_duckdb:
            first = self.conn.execute("SELECT txid_current()").fetchone()[0]
            second = self.conn.execute("SELECT txid_current()").fetchone()[0]
            return first == second
        assert isinstance(self.conn, sqlite3.Connection)
        return bool(self.conn.in_transaction)

    def upsert_tier_change(
        self,
        tenant_id: str,
        tier: str,
        effective_from_ms: int,
        discount_bps: int = 0,
        region: str = "global",
    ) -> SCD2VersionRecord:
        """Close the tenant's current version at effective_from_ms and open a new version.

        Enforces strict monotonic half-open [valid_from_ms, valid_to_ms) intervals:
        - Rejects unknown tiers, negative timestamps, or discount_bps outside [0, 10000].
        - Rejects backdated/overlapping effective_from_ms <= current valid_from_ms unless
          an identical state is replayed at the exact same effective_from_ms (idempotent).
        """
        norm_tenant = str(tenant_id).strip()
        if not norm_tenant:
            raise ValueError("tenant_id must be a non-empty string")
        norm_tier = str(tier).strip().lower()
        if norm_tier not in ALLOWED_TIERS:
            raise ValueError(f"Unsupported tier '{tier}'; expected one of {sorted(ALLOWED_TIERS)}")
        eff_ms = int(effective_from_ms)
        if eff_ms < 0:
            raise ValueError("effective_from_ms must be >= 0")
        bps = int(discount_bps)
        if not (0 <= bps <= 10_000):
            raise ValueError("discount_bps must be in [0, 10000]")
        norm_region = str(region).strip() or "global"

        if self._in_caller_transaction():
            raise RuntimeError("upsert_tier_change requires an idle connection")

        self.conn.execute("BEGIN TRANSACTION")
        try:
            current_row = self.conn.execute(
                """
                SELECT surrogate_key, tenant_id, tier, discount_bps, region,
                       valid_from_ms, valid_to_ms, is_current, version_seq
                FROM dim_tenant_tier_scd2
                WHERE tenant_id = ? AND is_current = 1
                """,
                (norm_tenant,),
            ).fetchone()

            if current_row is not None:
                (
                    cur_key,
                    cur_tenant,
                    cur_tier,
                    cur_bps,
                    cur_region,
                    cur_from,
                    cur_to,
                    _cur_flag,
                    cur_seq,
                ) = current_row
                if (
                    int(cur_from) == eff_ms
                    and str(cur_tier) == norm_tier
                    and int(cur_bps) == bps
                    and str(cur_region) == norm_region
                ):
                    self.conn.execute("COMMIT")
                    return SCD2VersionRecord(
                        surrogate_key=str(cur_key),
                        tenant_id=str(cur_tenant),
                        tier=str(cur_tier),
                        discount_bps=int(cur_bps),
                        region=str(cur_region),
                        valid_from_ms=int(cur_from),
                        valid_to_ms=int(cur_to) if cur_to is not None else None,
                        is_current=True,
                        version_seq=int(cur_seq),
                    )
                if eff_ms <= int(cur_from):
                    raise ValueError(
                        f"SCD2 violation for tenant '{norm_tenant}': effective_from_ms={eff_ms} "
                        f"must be strictly greater than current valid_from_ms={cur_from}"
                    )
                if (
                    str(cur_tier) == norm_tier
                    and int(cur_bps) == bps
                    and str(cur_region) == norm_region
                ):
                    # Attribute values did not change; keep existing version cleanly.
                    self.conn.execute("COMMIT")
                    return SCD2VersionRecord(
                        surrogate_key=str(cur_key),
                        tenant_id=str(cur_tenant),
                        tier=str(cur_tier),
                        discount_bps=int(cur_bps),
                        region=str(cur_region),
                        valid_from_ms=int(cur_from),
                        valid_to_ms=int(cur_to) if cur_to is not None else None,
                        is_current=True,
                        version_seq=int(cur_seq),
                    )

                self.conn.execute(
                    """
                    UPDATE dim_tenant_tier_scd2
                    SET valid_to_ms = ?, is_current = 0
                    WHERE surrogate_key = ?
                    """,
                    (eff_ms, cur_key),
                )
                next_seq = int(cur_seq) + 1
            else:
                next_seq = 1

            surrogate_key = f"{norm_tenant}:v{next_seq:04d}"
            self.conn.execute(
                """
                INSERT INTO dim_tenant_tier_scd2 (
                    surrogate_key, tenant_id, tier, discount_bps, region,
                    valid_from_ms, valid_to_ms, is_current, version_seq
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, 1, ?)
                """,
                (surrogate_key, norm_tenant, norm_tier, bps, norm_region, eff_ms, next_seq),
            )
            self.conn.execute("COMMIT")
            return SCD2VersionRecord(
                surrogate_key=surrogate_key,
                tenant_id=norm_tenant,
                tier=norm_tier,
                discount_bps=bps,
                region=norm_region,
                valid_from_ms=eff_ms,
                valid_to_ms=None,
                is_current=True,
                version_seq=next_seq,
            )
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def fetch_history(self, tenant_id: Optional[str] = None) -> List[SCD2VersionRecord]:
        """Return ordered SCD Type 2 version history for one or all tenants."""
        if tenant_id is not None:
            rows = self.conn.execute(
                """
                SELECT surrogate_key, tenant_id, tier, discount_bps, region,
                       valid_from_ms, valid_to_ms, is_current, version_seq
                FROM dim_tenant_tier_scd2
                WHERE tenant_id = ?
                ORDER BY version_seq ASC
                """,
                (str(tenant_id),),
            ).fetchall()
        else:
            rows = self.conn.execute(
                """
                SELECT surrogate_key, tenant_id, tier, discount_bps, region,
                       valid_from_ms, valid_to_ms, is_current, version_seq
                FROM dim_tenant_tier_scd2
                ORDER BY tenant_id ASC, version_seq ASC
                """
            ).fetchall()
        return [
            SCD2VersionRecord(
                surrogate_key=str(r[0]),
                tenant_id=str(r[1]),
                tier=str(r[2]),
                discount_bps=int(r[3]),
                region=str(r[4]),
                valid_from_ms=int(r[5]),
                valid_to_ms=int(r[6]) if r[6] is not None else None,
                is_current=bool(r[7]),
                version_seq=int(r[8]),
            )
            for r in rows
        ]

    def verify_interval_invariants(self) -> SCD2InvariantReport:
        """Audit half-open interval contiguity, non-overlap, and single-current-version invariants."""
        history = self.fetch_history()
        by_tenant: Dict[str, List[SCD2VersionRecord]] = {}
        for rec in history:
            by_tenant.setdefault(rec.tenant_id, []).append(rec)

        violations: List[str] = []
        for tenant, versions in sorted(by_tenant.items()):
            versions.sort(key=lambda v: v.valid_from_ms)
            current_rows = [v for v in versions if v.is_current]
            if len(current_rows) != 1:
                violations.append(
                    f"tenant={tenant} expected 1 current version, found {len(current_rows)}"
                )
            for idx, v in enumerate(versions):
                is_last = idx == len(versions) - 1
                if is_last:
                    if not v.is_current or v.valid_to_ms is not None:
                        violations.append(
                            f"tenant={tenant} latest version {v.surrogate_key} must have is_current=True and valid_to_ms=None"
                        )
                else:
                    nxt = versions[idx + 1]
                    if v.is_current:
                        violations.append(
                            f"tenant={tenant} historical version {v.surrogate_key} still marked is_current=True"
                        )
                    if v.valid_to_ms is None:
                        violations.append(
                            f"tenant={tenant} historical version {v.surrogate_key} has open valid_to_ms=None"
                        )
                    elif v.valid_to_ms <= v.valid_from_ms:
                        violations.append(
                            f"tenant={tenant} empty/inverted interval [{v.valid_from_ms}, {v.valid_to_ms})"
                        )
                    elif v.valid_to_ms != nxt.valid_from_ms:
                        violations.append(
                            f"tenant={tenant} interval gap/overlap between {v.valid_to_ms} and {nxt.valid_from_ms}"
                        )

        return SCD2InvariantReport(
            tenants_checked=len(by_tenant),
            total_versions=len(history),
            valid=(len(violations) == 0),
            violations=violations,
        )

    def enrich_core_events(self, tenant_id: Optional[str] = None) -> List[EnrichedEventRecord]:
        """Point-in-time temporal SQL LEFT JOIN of core_telemetry_events against dim_tenant_tier_scd2.

        Joins strictly on event_ts_ms in [valid_from_ms, valid_to_ms), failing closed if
        overlapping dimension versions ever cause row fan-out (>1 match per event_id).
        """
        where_clause = "WHERE e.tenant_id = ?" if tenant_id is not None else ""
        params: tuple[Any, ...] = (str(tenant_id),) if tenant_id is not None else ()

        expected_count = int(
            self.conn.execute(
                f"SELECT COUNT(*) FROM core_telemetry_events e {where_clause}",
                params,
            ).fetchone()[0]
        )

        rows = self.conn.execute(
            f"""
            SELECT
                e.event_id,
                e.tenant_id,
                e.event_type,
                e.event_ts_ms,
                e.amount_cents,
                COALESCE(d.tier, 'unknown') AS tier,
                COALESCE(d.discount_bps, 0) AS discount_bps,
                COALESCE(d.region, 'unknown') AS region,
                d.version_seq,
                CASE WHEN d.surrogate_key IS NOT NULL THEN 1 ELSE 0 END AS matched,
                d.valid_from_ms,
                d.valid_to_ms
            FROM core_telemetry_events e
            LEFT JOIN dim_tenant_tier_scd2 d
              ON e.tenant_id = d.tenant_id
             AND e.event_ts_ms >= d.valid_from_ms
             AND (d.valid_to_ms IS NULL OR e.event_ts_ms < d.valid_to_ms)
            {where_clause}
            ORDER BY e.event_ts_ms ASC, e.event_id ASC
            """,
            params,
        ).fetchall()

        if len(rows) != expected_count:
            raise RuntimeError(
                f"SCD2 fan-out detected: expected {expected_count} events, temporal join produced {len(rows)} rows"
            )

        enriched: List[EnrichedEventRecord] = []
        for r in rows:
            gross = int(r[4])
            bps = int(r[6])
            net = (gross * (10_000 - bps)) // 10_000
            enriched.append(
                EnrichedEventRecord(
                    event_id=str(r[0]),
                    tenant_id=str(r[1]),
                    event_type=str(r[2]),
                    event_ts_ms=int(r[3]),
                    amount_cents=gross,
                    tier=str(r[5]),
                    discount_bps=bps,
                    net_amount_cents=net,
                    region=str(r[7]),
                    dimension_version_seq=int(r[8]) if r[8] is not None else None,
                    matched_point_in_time=bool(r[9]),
                    as_of_valid_from_ms=int(r[10]) if r[10] is not None else None,
                    as_of_valid_to_ms=int(r[11]) if r[11] is not None else None,
                )
            )
        return enriched

    def compute_tier_revenue_mart(self) -> List[Dict[str, Any]]:
        """Aggregate gross and discounted net revenue strictly by point-in-time customer tier."""
        rows = self.conn.execute(
            """
            SELECT
                COALESCE(d.tier, 'unknown') AS tier,
                COUNT(*) AS event_count,
                COALESCE(SUM(e.amount_cents), 0) AS gross_amount_cents,
                COALESCE(SUM(CAST((e.amount_cents * (10000 - COALESCE(d.discount_bps, 0))) / 10000 AS BIGINT)), 0)
                    AS net_amount_cents,
                AVG(e.latency_ms) AS avg_latency_ms
            FROM core_telemetry_events e
            LEFT JOIN dim_tenant_tier_scd2 d
              ON e.tenant_id = d.tenant_id
             AND e.event_ts_ms >= d.valid_from_ms
             AND (d.valid_to_ms IS NULL OR e.event_ts_ms < d.valid_to_ms)
            GROUP BY COALESCE(d.tier, 'unknown')
            ORDER BY tier ASC
            """
        ).fetchall()
        return [
            {
                "tier": str(r[0]),
                "event_count": int(r[1]),
                "gross_amount_cents": int(r[2]),
                "net_amount_cents": int(r[3]),
                "avg_latency_ms": round(float(r[4] or 0.0), 3),
            }
            for r in rows
        ]

    def detect_future_leakage_delta(self) -> Dict[str, Any]:
        """Compare point-in-time SCD2 join vs. naive current-state join to quantify prevented leakage."""
        pit_rows = self.enrich_core_events()
        naive_rows = self.conn.execute(
            """
            SELECT
                e.event_id,
                COALESCE(d.tier, 'unknown') AS naive_tier,
                COALESCE(d.discount_bps, 0) AS naive_bps,
                e.amount_cents
            FROM core_telemetry_events e
            LEFT JOIN dim_tenant_tier_scd2 d
              ON e.tenant_id = d.tenant_id
             AND d.is_current = 1
            ORDER BY e.event_ts_ms ASC, e.event_id ASC
            """
        ).fetchall()
        naive_by_id = {str(r[0]): (str(r[1]), int(r[2]), int(r[3])) for r in naive_rows}

        tier_mismatches = 0
        pit_net_cents = 0
        naive_net_cents = 0
        unmatched_pit_events = 0
        for ev in pit_rows:
            pit_net_cents += ev.net_amount_cents
            if not ev.matched_point_in_time:
                unmatched_pit_events += 1
            naive_tier, naive_bps, gross = naive_by_id[ev.event_id]
            naive_net_cents += (gross * (10_000 - naive_bps)) // 10_000
            if naive_tier != ev.tier:
                tier_mismatches += 1

        return {
            "total_events_evaluated": len(pit_rows),
            "unmatched_pre_onboarding_events": unmatched_pit_events,
            "naive_current_join_tier_mismatches": tier_mismatches,
            "point_in_time_net_cents": pit_net_cents,
            "naive_current_net_cents": naive_net_cents,
            "prevented_net_revenue_distortion_cents": abs(pit_net_cents - naive_net_cents),
            "invariant_audit": asdict(self.verify_interval_invariants()),
        }
