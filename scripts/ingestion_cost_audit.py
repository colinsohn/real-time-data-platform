"""Reproduce hypothetical ingestion component costs/constraints with zero cloud calls."""
import argparse
import hashlib
import json
from pathlib import Path

from rt_data_platform.cost_model import Workload, estimate, load_rates

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / "config/gcp_ingestion_rates_2026-12-13.json"


def run_audit(snapshot=SNAPSHOT):
    rates, rate_hash = load_rates(snapshot)
    rows = [estimate(Workload(bq_billable_gib_per_month=str(volume), interval_seconds=interval,
                              tables=tables, max_load_attempts=attempts), rates)
            for volume in (512, 10240, 102400) for interval in (60, 300, 900)
            for tables in (1, 100) for attempts in (1, 2)]
    return {"format_version": 1, "kind": "offline_hypothetical_component_model", "rates": rates,
            "rate_snapshot_sha256": rate_hash,
            "model_source_sha256": hashlib.sha256((ROOT / "src/rt_data_platform/cost_model.py").read_bytes()).hexdigest(),
            "scenarios": rows,
            "scope": "alternative steady-state monthly scenarios, not summed account usage or measured cloud bills/latency; uniform arrivals and serial fixed-duration load attempts; excludes BigQuery destination storage/query/merge, compute/orchestration, non-colocated networking, extra range reads/metadata/versions, negotiated prices/taxes; shared-pool capacity has no latency guarantee; only daily load budgets checked"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, default=SNAPSHOT)
    parser.add_argument("--workload", type=Path, help="Explicit hypothetical Workload JSON; unknown fields fail")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.workload:
        rates, digest = load_rates(args.snapshot)
        result = {"kind": "offline_hypothetical_component_model", "rate_snapshot_sha256": digest,
                  "rates": rates, "scenario": estimate(Workload(**json.loads(args.workload.read_text())), rates)}
    else:
        result = run_audit(args.snapshot)
    encoded = json.dumps(result, indent=2) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8") as output:
            output.write(encoded)
    print(encoded, end="")
