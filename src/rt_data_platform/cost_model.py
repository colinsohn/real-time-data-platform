"""Offline ingestion component model: Decimal arithmetic, no SDK/network/cloud calls."""
from dataclasses import asdict, dataclass, fields
from datetime import date
from decimal import Decimal, ROUND_CEILING, localcontext
import hashlib
import json
from pathlib import Path

D = Decimal
GIB = 2 ** 30
MIB = 2 ** 20


def decimal_value(value, name):
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a finite nonnegative number")
    try:
        result = D(str(value))
    except Exception as error:
        raise ValueError(f"invalid {name}") from error
    if not result.is_finite() or result < 0 or result > D("1e12"):
        raise ValueError(f"{name} must be finite and in [0, 1e12]")
    return result


def integer_value(value, name, minimum=0, maximum=10 ** 9):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer in [{minimum}, {maximum}]")
    return value


@dataclass(frozen=True)
class Workload:
    # GiB is the API's assumed billable representation, not protobuf wire bytes.
    bq_billable_gib_per_month: object = "10240"
    parquet_fraction_of_bq_bytes: object = "0.2"
    other_account_write_gib: object = "0"
    billing_month_days: int = 30
    interval_seconds: int = 300
    tables: int = 1
    max_load_attempts: int = 1
    target_object_mib: int = 64
    live_retention_hours: object = "24"
    soft_delete_retention_hours: object = "168"
    assumed_class_b_reads_per_object_per_attempt: int = 2
    assumed_load_seconds_per_attempt: object = "30"
    assumed_write_visibility_seconds: object = "1"
    p95_sla_seconds: object = "120"
    other_table_jobs_per_day: int = 0
    other_project_jobs_per_day: int = 0

    def __post_init__(self):
        integer_limits = {"billing_month_days": (28, 31), "interval_seconds": (1, 2678400),
                          "tables": (1, 100000), "max_load_attempts": (1, 100),
                          "target_object_mib": (1, 1048576),
                          "assumed_class_b_reads_per_object_per_attempt": (0, 10000),
                          "other_table_jobs_per_day": (0, 10 ** 9), "other_project_jobs_per_day": (0, 10 ** 9)}
        for field in fields(self):
            value = getattr(self, field.name)
            if field.name in integer_limits:
                integer_value(value, field.name, *integer_limits[field.name])
            else:
                object.__setattr__(self, field.name, decimal_value(value, field.name))
        if not 0 < self.parquet_fraction_of_bq_bytes <= 10:
            raise ValueError("Parquet fraction must be in (0,10]; expansion is allowed")


def load_rates(path):
    raw = Path(path).read_bytes()
    rates = json.loads(raw)
    if rates.get("schema_version") != 1 or rates.get("currency") != "USD" or rates.get("region") != "us-central1":
        raise ValueError("unsupported rate snapshot scope/schema")
    for name in ("storage_write_usd_per_gib", "storage_write_free_gib_per_billing_month",
                 "gcs_standard_usd_per_gib_hour", "gcs_class_a_usd_per_1000", "gcs_class_b_usd_per_1000"):
        decimal_value(rates[name], name)
    for name in ("load_jobs_per_table_per_day", "load_jobs_per_project_per_day"):
        integer_value(rates[name], name, 1)
    if not rates.get("verified_on_pacific") or not rates.get("sources"):
        raise ValueError("rate date and primary-source provenance are required")
    date.fromisoformat(rates["verified_on_pacific"])
    covered = {field for source in rates["sources"] for field in source["fields"]}
    required = {k for k in rates if k.startswith(("storage_write_", "gcs_", "load_jobs_"))}
    if not required <= covered:
        raise ValueError("rate/limit provenance is incomplete")
    return rates, hashlib.sha256(raw).hexdigest()


def ceil(value):
    return int(value.to_integral_value(rounding=ROUND_CEILING))


def text(value):
    return format(value.quantize(D("0.000000001")), "f")


def estimate(workload, rates):
    """One hypothetical steady-state billing month, equal nonempty table streams.

    Free allowance is account-scoped. GCS free credits are not applied. Load
    processing uses the free shared pool. Quota checks cover daily budgets only.
    """
    w = workload
    with localcontext() as context:
        context.prec = 60
        volume = w.bq_billable_gib_per_month
        compressed_gib = volume * w.parquet_fraction_of_bq_bytes
        seconds = w.billing_month_days * 86400
        full, tail = divmod(seconds, w.interval_seconds)
        active = volume > 0
        per_table_batches = (full + bool(tail)) if active else 0
        target = w.target_object_mib * MIB

        def objects_for(duration):
            return ceil(compressed_gib * GIB * duration / seconds / w.tables / target) if duration and active else 0

        objects = w.tables * (full * objects_for(w.interval_seconds) + objects_for(tail))
        attempts = per_table_batches * w.tables * w.max_load_attempts
        # One upload per object, one assumed LIST per attempted load; failed
        # loads reuse existing objects. Reads per attempt are an input, not an
        # observation of BigQuery's Parquet range-read behavior.
        class_a = objects + attempts
        class_b = objects * w.max_load_attempts * w.assumed_class_b_reads_per_object_per_attempt
        storage = compressed_gib * (w.live_retention_hours + w.soft_delete_retention_hours) * D(rates["gcs_standard_usd_per_gib_hour"])
        a_cost = D(class_a) / 1000 * D(rates["gcs_class_a_usd_per_1000"])
        b_cost = D(class_b) / 1000 * D(rates["gcs_class_b_usd_per_1000"])
        remaining_free = max(D(0), D(rates["storage_write_free_gib_per_billing_month"]) - w.other_account_write_gib)
        billable = max(D(0), volume - remaining_free)
        write_cost = billable * D(rates["storage_write_usd_per_gib"])
        batch_cost = storage + a_cost + b_cost
        daily_per_table = ceil(D(86400) / w.interval_seconds) * w.max_load_attempts if active else 0
        daily_project = daily_per_table * w.tables
        table_budget = daily_per_table + w.other_table_jobs_per_day <= rates["load_jobs_per_table_per_day"]
        project_budget = daily_project + w.other_project_jobs_per_day <= rates["load_jobs_per_project_per_day"]
        wait_window = D(min(seconds, w.interval_seconds))
        p95 = wait_window * D("0.95") + w.assumed_load_seconds_per_attempt * w.max_load_attempts if active else None
        serial = not active or w.assumed_load_seconds_per_attempt * w.max_load_attempts <= w.interval_seconds
        sla = p95 is None or p95 <= w.p95_sla_seconds
        inputs = {k: str(v) if isinstance(v, D) else v for k, v in asdict(w).items()}
        return {"inputs": inputs, "parquet_gib": text(compressed_gib),
                "storage_write": {"account_allowance_remaining_gib": text(remaining_free),
                                  "chargeable_gib": text(billable), "ingestion_component_usd": text(write_cost),
                                  "assumed_visibility_seconds": text(w.assumed_write_visibility_seconds) if active else None,
                                  "assumed_sla_met": not active or w.assumed_write_visibility_seconds <= w.p95_sla_seconds},
                "gcs_batch": {"objects": objects, "load_attempts": attempts, "class_a_operations": class_a,
                              "class_b_operations": class_b, "storage_component_usd": text(storage),
                              "class_a_component_usd": text(a_cost), "class_b_component_usd": text(b_cost),
                              "included_components_usd": text(batch_cost), "load_processing_usd": "0.000000000",
                              "daily_attempts_per_table_envelope": daily_per_table, "daily_attempts_project_envelope": daily_project,
                              "table_daily_budget_within_snapshot": table_budget, "project_daily_budget_within_snapshot": project_budget,
                              "assumed_uniform_arrival_p95_seconds_if_no_queue": text(p95) if p95 is not None else None,
                              "assumed_serial_load_budget_sustainable": serial, "assumed_sla_met": sla,
                              "within_all_modeled_constraints": table_budget and project_budget and serial and sla},
                "cheaper_included_components_only": "equal" if batch_cost == write_cost else "gcs_batch" if batch_cost < write_cost else "storage_write"}
