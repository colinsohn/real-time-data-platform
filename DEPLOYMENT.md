# Offline ingestion decision model

No cloud infrastructure is deployed by this repository. The Day 17 artifact is
an executable, zero-spend **component model**, not a quoted bill, cloud benchmark
or deployment recommendation. It compares gRPC BigQuery Storage Write API
ingestion with Parquet objects in co-located regional GCS Standard storage and
BigQuery shared-pool loads. No credentials, Google SDK or network calls are used
by the calculator.

## Reproduction and provenance

```bash
python -m pip install -r requirements.txt
PYTHONPATH=src python -B scripts/ingestion_cost_audit.py --output /tmp/new-cost-model.json
cmp reports/ingestion_cost_model_2026-12-13.json /tmp/new-cost-model.json
pytest -v
```

The output contains 36 **alternative**, independently evaluated scenarios:
512 / 10,240 / 102,400 GiB per billing month; 60 / 300 / 900 second intervals;
one /100 tables; and one /two total load attempts per scheduled batch. They are
not summed into one billing account. The report binds the model and immutable
dated rate snapshot using SHA-256. CI requires byte-for-byte reproduction.
Outputs are created exclusively, so rerunning against existing evidence fails.

Custom input uses `--workload workload.json`; omitted fields use `Workload`
defaults, unknown fields and invalid numbers fail. For example:

```json
{"bq_billable_gib_per_month": "10240", "interval_seconds": 60,
 "tables": 1, "max_load_attempts": 2, "other_account_write_gib": "2048"}
```

Rate inputs were checked against primary documentation on **December 13, 2026
(Pacific)** and frozen in
[`config/gcp_ingestion_rates_2026-12-13.json`](config/gcp_ingestion_rates_2026-12-13.json).
Refresh by adding a newly dated snapshot and regenerating evidence; do not
silently relabel the old results. Scope: USD list prices, `us-central1`, GCS
Standard/flat namespace, co-located storage/dataset, shared-pool loads.

| Frozen rate/limit | Value | Primary source |
| --- | ---: | --- |
| gRPC Storage Write API | $0.025/GiB; first 2 TiB/account/month free | [BigQuery pricing](https://cloud.google.com/bigquery/pricing) |
| GCS Standard storage | $0.000027397/GiB-hour | [GCS pricing](https://cloud.google.com/storage/pricing) |
| GCS Class A /Class B operations | $0.005 /$0.0004 per 1,000 | [GCS pricing](https://cloud.google.com/storage/pricing) |
| Load attempts/table/day; project/day | 1,500; 100,000, including failed attempts | [Load limits](https://docs.cloud.google.com/bigquery/quotas#load_jobs) |

Shared-pool load processing has no ingestion fee and no guaranteed capacity or
throughput; dedicated reservations differ. Destination storage and queries remain
separate costs ([pricing details](https://cloud.google.com/bigquery/pricing)).
Soft-deleted GCS objects remain billable; seven days is the documented default
([soft delete](https://docs.cloud.google.com/storage/docs/soft-delete)).

## Explicit hypothetical inputs

The default horizon is a **30-day hypothetical billing month**, not a December
invoice. `bq_billable_gib_per_month` is the API's assumed billable representation;
it is not compressed Parquet size, protobuf wire bytes or event counts. Parquet
bytes use an independently assumed fraction `0.2`; the repository's historical
local compression measurement is not substituted for a cloud billing ratio.

Defaults assume continuous uniform arrivals, equal nonempty streams per table,
64 MiB object targets, 24 hours of live object retention plus 168 hours of
soft-deleted retention, no previously consumed account streaming allowance,
and no other table/project load jobs. Each object is uploaded once and reused
on retry; each load attempt adds one assumed LIST and two assumed reads/object.
Actual range reads, uploads, metadata operations and lifecycle delay can differ.
These are workload assumptions, not observed Google operation counts.

Cost includes storage over each uploaded object's entire assumed lifetime. For
stationary repeated months, this is the steady-state monthly storage component;
it is not a cold-start calendar invoice. Extra versions, metadata, copies,
undeleted objects or delayed lifecycle execution require additional inputs.
GCS free credits are deliberately not applied; the shared streaming allowance is
reduced by `other_account_write_gib` rather than allocated afresh to every project.

The assumed service times are **30 seconds per attempted load**, **one second
for streaming visibility**, and a **120-second p95 freshness target**. No cloud
latency was measured. A successful model constraint check is not an availability
or latency guarantee.

## Equations and constraints

Use binary units: GiB=`2^30` bytes, MiB=`2^20` bytes. Let `V` be billable GiB,
`F` account free GiB, `U` other account usage, `c` Parquet fraction, `H` total
live+soft-deleted hours, and `r` the corresponding unit rate.

- Streaming ingestion component: `max(0, V - max(0, F-U)) * write_rate`.
- GCS object-lifetime storage component: `V*c*H*hourly_storage_rate`.
- Objects are rounded up **per nonempty table/batch**, including the final
  partial batch. Changing table fan-out therefore changes tiny-object overhead.
- Class A: one upload/object plus one LIST/attempted load; Class B: configured
  reads/object/attempt. Operations are priced per 1,000, without rounding to
  whole packs of 1,000.
- Conservative daily load-attempt budget: `ceil(86400/interval)*attempts` per
  table, multiplied by tables for the project, plus explicitly supplied other
  jobs. These daily budget checks do not cover burst replenishment, metadata
  update rates, source-file limits, Storage Write throughput, other quotas or
  competing shared-pool workloads.
- Conditional no-queue p95: `0.95*min(interval,horizon) + attempts*load_seconds`,
  under uniform arrivals and fixed service/attempt budgets. Serial service must
  also fit in the interval. When it does not, queue growth makes that latency
  calculation unsuitable; the model marks the serial constraint false.

For a partial final batch, the latency calculation uses the longest batch window:
it is a conservative no-queue p95 envelope, not the exact mixed-window percentile.

All arithmetic uses Decimal; monetary strings retain nine decimal places for
reproduction, not as a claim of invoice precision. Empty ingress has no phantom
objects/jobs/cost/latency. `cheaper_included_components_only` orders only the
modeled charges; it is not a recommended architecture.

## Calculated examples, not observed bills

One table, one attempt/load, default assumptions:

| Billable volume/month | Interval | Streaming ingestion USD | GCS included components USD | Assumed no-queue batch p95 | All modeled constraints |
| --- | ---: | ---: | ---: | ---: | --- |
| 512 GiB | 60 s | 0 | 1.005206938 | 87 s | pass |
| 10,240 GiB | 60 s | 204.80 | 11.239498752 | 87 s | pass |
| 10,240 GiB | 300 s | 204.80 | 11.016586752 | 315 s | freshness fails |
| 10,240 GiB | 900 s | 204.80 | 10.987786752 | 885 s | freshness fails |

At 60 seconds there are 1,440 scheduled attempts/table/day: only 60 remain under
the daily snapshot limit before other jobs. Budgeting two attempts raises that to
2,880 and fails the per-table check. One hundred tables at 60 seconds require
144,000 attempts/project/day even without retries and fail the project check.
Thus price alone cannot choose the ingestion method. At small volume, remaining
streaming allowance can outweigh batch object overhead. At larger volume,
batching may lower these components while sacrificing freshness or quota margin.

## Exclusions and evidence still needed before deployment

Excluded: BigQuery destination storage/query/MERGE charges; worker, Kafka,
orchestration and monitoring compute; non-colocated networking; negotiated rates,
taxes and currency conversion; extra GCS operations/metadata/versions; capacity
reservations. The comparison does not implement either cloud writer or loader,
nor verify schema-dependent billed representation, end-to-end cloud durability,
exactly-once behavior or account-specific quotas. It does not authorize spending.

Before a separately authorized deployment, profile actual schemas/object sizes,
verify location and account allowance, choose retention/recovery requirements,
measure append/visibility/load latency under competing traffic, verify full quota
headroom and model all excluded costs. Current simulator and separate real-broker
PR evidence must remain distinct from these hypothetical cloud calculations.
