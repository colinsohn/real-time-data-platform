# Real-Time Data Platform (`real-time-data-platform`)

## Typed Arrow staging and measured reference comparison

DuckDB now stages micro-batches through explicit PyArrow columns and one
`INSERT ... SELECT` inside the existing SQL transaction. SQLite retains the
250-row parameterized path. `SQLWarehouseLoader(duckdb_staging="values")` keeps
that reference path on DuckDB for comparisons; the default is `"arrow"`. There
is no silent fallback if Arrow conversion/import fails. The repository pins
PyArrow 21.0.0; the normal and broker images install the same runtime requirement.

```bash
PYTHONPATH=.:src python -B scripts/staging_benchmark.py --events 2000 --repeats 5 --output /tmp/new-staging-audit.json
```

The [December 14 measured report](reports/staging_vectorization_2026-12-14.json)
compares the same single 2,000-event synthetic batch (246,000 cents), one DuckDB
SQL thread, new file database per sample, one warmup/backend and five alternating
timed pairs. Timers include the full `load_micro_batch` transaction, Arrow
construction/copies/registration, DQ, deduplication, mart and ledger work. Fixture
generation, schema/init, first imports, replay and separate cProfile diagnostics
are excluded. Exact core/mart/ledger digests and replay conservation are required;
declared input cardinality is checked so a capped poll cannot shrink the workload.

| Local dependency environment | VALUES-250 median | Arrow median | Within-environment ratio |
| --- | ---: | ---: | ---: |
| Minimal runtime, no NumPy/pandas | 2.21165 s | 0.03268 s | 67.68x |
| NumPy 2.3.5 +pandas 2.3.3 | 0.19708 s | 0.02728 s | 7.23x |

The minimal-runtime profile shows repeated optional-import resolution on the
parameter path, amplifying its ratio. These are bounded, same-host comparisons,
not a universal speedup or production/broker/cloud throughput. Cold-start and
small-batch latency, other schemas, concurrency and memory peaks remain unmeasured.
The NumPy/pandas packages were installed only in a separate benchmark environment,
not added as project runtime requirements. CI checks conservation and emits its
own timings without a brittle speed threshold or replacing the historical report.

Temporary Arrow view names are unique per call. Views are unregistered after
success or insertion/registration-acknowledgement errors; cleanup failure poisons
the loader until close/reopen. Existing rollback, caller-transaction, DQ-block,
ledger and post-SQL broker-offset semantics are preserved. Five new test methods
cover chunk boundaries, duplicate replay, DuckDB/SQLite parity, exact large
integers/Unicode, missing Arrow, rollback, view cleanup and poison/reopen recovery.
Arrow adds batch-sized column buffers; this is not zero-copy or constant-memory
ingestion. Connection ownership remains exclusive.

Implementation references: [DuckDB Arrow import](https://duckdb.org/docs/1.4/guides/python/import_arrow)
and [PyArrow typed tables](https://arrow.apache.org/docs/21.0/python/generated/pyarrow.Table.html).

## Offline ingestion cost and freshness model

The [deployment analysis](DEPLOYMENT.md) and
[reproducible 36-scenario report](reports/ingestion_cost_model_2026-12-13.json)
compare selected Storage Write API and GCS Parquet/shared-pool load components
using dated primary-source prices and explicit assumptions. Decimal arithmetic,
account-shared allowance, object rounding, live/soft-deleted storage, retry/fan-out
load budgets and conditional freshness checks are tested. No cloud resources,
SDK calls, measured cloud latency or invoice prediction are involved.

```bash
PYTHONPATH=src python -B scripts/ingestion_cost_audit.py --output /tmp/new-cost-model.json
cmp reports/ingestion_cost_model_2026-12-13.json /tmp/new-cost-model.json
```

End-to-end **real-time event streaming, partitioned Kafka log engine, dead-letter quarantine, DuckDB SQL micro-batch deduplication, and BigQuery Standard SQL staging compiler** in Python, SQL, and Docker.

The default Python demo uses the deterministic local log engine. The separate
Compose integration gate below uses an actual Redpanda broker and Kafka client;
the local simulator is never a fallback for that gate.

## Required real-broker integration gate

```bash
docker compose config --quiet
docker compose up --build --abort-on-container-exit --exit-code-from stream-worker
docker compose cp stream-worker:/tmp/broker_smoke.json /tmp/broker_smoke.json
docker compose down --volumes --remove-orphans
```

Use a disposable Compose project. The broker's plaintext host listener binds only
to `127.0.0.1:19092`; the worker uses `redpanda:9092` on the Compose network. A
health check gates worker startup. The dedicated image installs pinned
`kafka-python==2.2.17`, leaving the standard runtime image unchanged. The existing
Redpanda `v24.2.8` image is retained as a reproducible test fixture, not a
production deployment recommendation. No cloud service or credentials are used.

`scripts/broker_smoke.py` creates uniquely named input/DLQ topics and a consumer
group on that disposable broker. It requires actual broker acknowledgements and
group assignment; it fails on missing dependencies, timeouts or conservation
errors. It checks:

- Three partitions receive 120 unique valid synthetic events, 12 duplicate valid
  deliveries and three invalid payloads, with exact topic/partition/offset bounds.
- An injected SQL ledger-write failure rolls back the warehouse without advancing
  broker offsets. Retrying the batch conserves 120 rows and 14,760 cents.
- Closing/reopening the SQL loader and Kafka consumer after SQL commit but before
  broker commit redelivers all 135 records. The persisted SQL ledger recognizes
  the exact replay and inserts zero additional rows.
- Synchronous broker commits use the next offset for every consumed partition,
  including invalid inputs. A further consumer restart resumes at those offsets
  with no redelivery and zero remaining input lag.
- Invalid records retain source coordinates in the real DLQ topic. The replay
  deliberately creates six DLQ messages for three source records; DLQ delivery
  is at-least-once, with stable source keys for downstream deduplication.

The required GitHub Actions broker job runs this gate, prints diagnostics,
uploads the measured JSON receipt and removes its own containers/volumes even
after failure. The ordinary 53-test local suite includes three new contract
checks; those tests alone do not certify a broker run. Missing Docker locally
must be reported as unverified rather than passed. To run the client directly,
install both requirements files and supply `--bootstrap` explicitly, targeting
only a disposable broker; it creates/deletes its unique topics.

This is a single-broker, single-active-consumer correctness audit with orderly
client restarts. It does not verify concurrent rebalance/fencing, abrupt broker
failure, replication, production throughput, a general production adapter or
atomic transactions spanning Kafka and SQL. The measured elapsed time includes
startup/group coordination and is not a throughput benchmark. Offset semantics
follow the [Kafka consumer API](https://kafka-python.readthedocs.io/en/2.2.17/apidoc/KafkaConsumer.html).

---

## Architecture Overview

```mermaid
flowchart LR
    P["Multi-Tenant Event Producers\n(JSON Telemetry & Payments)"] --> V["Schema Contract Validator\n(contract.py · v1.0)"]
    V -->|Invalid / Poison Pill| DLQ["Kafka Dead-Letter Topic\n(events.dlq.v1)"]
    V -->|Valid TelemetryEvent| M["Kafka Murmur2 Partitioner\nkey = tenant_id"]
    M --> K["Partitioned Topic Log\n(events.raw.v1 · P0..Pn-1\nCRC32 Frame Integrity)"]
    K -->|Consumer Group Poll\ncg-warehouse-loader-v1| S["SQL Staging Table\n(stg_telemetry_events)"]
    S -->|ROW_NUMBER() OVER (PARTITION BY event_id)\n+ NOT EXISTS / BigQuery MERGE| C["Deduplicated Core Table\n(core_telemetry_events)"]
    C --> H["Hourly Tenant Mart\n(mart_tenant_hourly_metrics)"]
    C -->|After SQL Commit Succeeds| O["Atomic Consumer Offset Commit"]
```

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the full technical architecture, CRC32 log framing, two-phase at-least-once offset commit protocol, and BigQuery partitioning/clustering design, and [`ROADMAP.md`](ROADMAP.md) for the 21-day development roadmap.

---

## Fresh-Clone Quickstart & Runnable Demonstration

```bash
git clone https://github.com/colinsohn/real-time-data-platform.git
cd real-time-data-platform

# 1. Create a virtual environment and install package + dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .

# 2. Run unit and integration test suite
pytest -v

# 3. Run the streaming ingestion, crash-before-offset-commit recovery & BigQuery SQL demo
python -B -m rt_data_platform.cli demo

# 4. Run the reproducible 11,200-payload benchmark
python -B -m rt_data_platform.cli benchmark --output reports/benchmark_day01.json

# 5. Run the disk-backed crash-recovery chaos suite, Parquet compression audit & DLQ replay audit
python -B -m rt_data_platform.cli chaos-audit --output reports/parquet_and_chaos_day08.json

# 6. Run the multi-tenant flow-control, bounded prefetch & SQL data-quality gate audit
python -B -m rt_data_platform.cli flow-dq-audit --output reports/flow_control_and_dq_day10_11.json

# 7. Run the point-in-time SCD Type 2 enrichment & HTTP/Prometheus observability audit
python -B -m rt_data_platform.cli scd2-obs-audit --output reports/scd2_and_observability_day15_16.json
```

---

## Runnable Demonstration Output (`python -B -m rt_data_platform.cli demo`)

The demo ingests 5 raw payloads (3 unique valid events across tenants `acme-pay` and `globex-cloud`, 1 duplicate retry of `evt-demo-001`, and 1 corrupted JSON poison-pill payload), simulates a **worker crash after the SQL warehouse commit but before the Kafka consumer offset commit**, and shows the restarted worker re-polling from uncommitted offset `0` with **zero duplicate rows or double-counted cents**:

```json
=== 1. Ingestion & Schema Validation ===
{
  "total_submitted": 5,
  "valid_produced": 4,
  "dead_letter_produced": 1
}

=== 2. First Micro-Batch (Simulated Crash Before Kafka Offset Commit) ===
{
  "batch_id": "batch-00001",
  "records_received": 4,
  "new_unique_events_inserted": 3,
  "duplicates_dropped": 1,
  "next_offsets": {
    "0": 1,
    "3": 3
  }
}

=== 3. Recovery Micro-Batch (Re-Polled Uncommitted Offsets -> 0 Duplicate Rows Added) ===
{
  "batch_id": "batch-00002",
  "records_received": 4,
  "new_unique_events_inserted": 0,
  "duplicates_dropped": 4,
  "next_offsets": {
    "0": 1,
    "3": 3
  }
}
```

---

## Reproducible Performance Benchmark ([`reports/benchmark_day01.json`](reports/benchmark_day01.json))

Measured on Apple Silicon (`arm64`, Python 3.14.7, DuckDB 1.4.2, `seed = 20261126`) across **11,200 submitted payloads** (`10,000` unique valid events, `1,000` duplicate at-least-once deliveries, and `200` malformed/invalid payloads across `8` Kafka partitions and `1,000`-record micro-batches):

| Metric | Measured Value | Verification Invariant |
| --- | ---: | --- |
| **Producer Validation + Murmur2 Partitioning + CRC32 Log Append** | **46,232.53 payloads/sec** (`0.2423 s`) | `11,000` routed to `events.raw.v1`, `200` quarantined in `events.dlq.v1` |
| **DuckDB SQL Micro-Batch Staging, `ROW_NUMBER()` Deduplication & Mart Refresh** | **762.63 records/sec** (`11` batches) | `10,000` unique rows inserted, `1,000` duplicate retries dropped |
| **Micro-Batch Commit Latency (`1,000` records/batch)** | `p50 = 1,297.83 ms`, `p95 = 1,360.62 ms`, `p99 = 1,367.87 ms` | Atomic batch staging + deduplication + hourly rollup refresh |
| **Financial Amount Conservation (`amount_cents`)** | **`99,957,248` cents** (`$999,572.48`) | Exact 100% match with ground-truth unique valid events (`0` cents lost or double-counted) |
| **Final Consumer Group Lag (`cg-warehouse-loader-v1`)** | **`0` records** across all 8 partitions | All committed offsets match topic high watermarks |

---

## BigQuery Standard SQL Schema & Idempotent `MERGE` ([`sql/bigquery_schema.sql`](sql/bigquery_schema.sql))

The BigQuery compiler (`BigQueryCompiler`) emits partitioned (`PARTITION BY event_date` with `require_partition_filter = TRUE`) and clustered (`CLUSTER BY tenant_id, event_type`) DDL alongside an idempotent staging-to-core `MERGE` query that deduplicates both intra-batch and historical `event_id` collisions.

### Offset checkpoint failure semantics

`PartitionedTopicLog.commit_offsets` validates the entire candidate before any
mutation. Disk-backed checkpoints use a flushed, fsynced sibling temporary file,
an atomic replacement, then a directory fsync. Before replacement, validation or
I/O errors preserve the previous snapshot and in-memory offsets. After replacement,
`OffsetCommitDurabilityError` means the new snapshot is visible and memory agrees,
but power-loss durability could not be confirmed; inspect or retry the same offsets.
A process exit around replacement leaves a complete old or new snapshot. Staging
files left by a killed process are ignored on restart. One writer owns each storage
directory; this does not provide concurrent-writer coordination or guarantees for
filesystems that lack atomic replacement/fsync semantics. Topic append durability
is separate and is not strengthened by this checkpoint change.

---

## Columnar Parquet Sink, DLQ Replay & Chaos Recovery Audit ([`reports/parquet_and_chaos_day08.json`](reports/parquet_and_chaos_day08.json))

Measured on Apple Silicon (`arm64`, Python 3.13.2, DuckDB, `seed = 20261205`) across `2,000` unique events (`+200` duplicates, `+40` invalid payloads) over `8` disk-backed partitions:

- **Crash-Injection & Subprocess Recovery**: `5` alternating crash-before-offset-commit injections across `9` micro-batches (recovered via `3` SQL `batch_commit_ledger` reconciliations and `2` idempotent replays) plus a real subprocess `os._exit(73)` kill at the `os.replace()` offset-checkpoint boundary preserved exact `2,000/2,000` unique events, `19,949,897` conserved cents, and `0` final consumer lag.
- **Columnar Parquet Micro-Batch Sink** (`935,239` bytes raw NDJSON baseline, atomic temp-file + `fsync` + `os.replace`, SHA-256 + read-back conservation manifest verified):
  - `ZSTD`: `41,606` bytes (**`22.48x`** compression vs. NDJSON, `124.8 ms`)
  - `SNAPPY`: `77,471` bytes (**`12.07x`** compression vs. NDJSON, `103.2 ms`)
  - `UNCOMPRESSED`: `204,178` bytes (**`4.58x`** columnar layout savings vs. NDJSON, `102.1 ms`)
- **Transactional DLQ Repair & Replay (`replay_dead_letters`)**: Replays eligible `LATE_EVENT_BEYOND_WATERMARK` and repairable `INVALID_TIMESTAMP` records via out-of-band `events.dlq.replay.v1` backfill with `event_id` deduplication, safely skips unrepairable `MALFORMED_JSON`, and never advances or skips unconsumed `events.raw.v1` consumer offsets.

## Cooperative consumer-group handoff simulation

`ConsumerGroupSimulator` (`src/rt_data_platform/consumer_group.py`) assigns every
partition to one member, balances counts within one partition, and retains existing
ownership where possible. Joining/leaving first invokes synchronous pre-revocation
hooks on the old owner, then publishes the new assignment generation. Hooks receive
an old `AssignmentLease` and the revoked partition tuple so buffered warehouse work
can be flushed and offsets committed before transfer. Every membership change
invalidates old leases, including leases for retained partitions: refresh with
`assignment(member_id)` before the next poll/commit.

`poll(lease)` filters to owned partitions; `commit_offsets(lease, offsets)` rejects
stale generations, leases from another coordinator instance, and unowned partitions.
Hooks can commit with their old lease while polling/membership changes are paused.
A hook exception preserves old membership/generation, but already-persisted flushes
cannot be rolled back; hooks must be safe to retry. Hooks run synchronously under
the coordinator lock and must not wait for another thread needing that coordinator.

Reproduce the disk-log/SQL handoff audit:

```sh
PYTHONPATH=.:src python -B scripts/rebalance_demo.py --events 400 --output /tmp/rebalance_audit.json
```

The command uses a fresh temporary log/database, exercises three joins and two
leaves with buffered records, rejects a stale-owner commit, drains remaining work,
and verifies row/cents conservation plus zero lag after restarting the log. Output
files must be new; the measured local result is separately scoped in
[`reports/rebalance_smoke.json`](reports/rebalance_smoke.json).

This is a single in-process coordinator simulation. All participating consumers
must use the same live instance; direct topic access bypasses its fencing. Membership
is not persisted, and simultaneous independent coordinators are not coordinated.
It does not implement Kafka's wire protocol, broker membership/failure detection,
asynchronous two-round rebalance protocol, distributed consensus, or fencing of
external warehouse/side effects. Real broker/container integration remains a
separate roadmap milestone. Topic offset durability retains its single-writer
filesystem limits; this change does not strengthen append-log durability.

---

## Multi-Tenant Flow Control, Bounded Prefetch & Fail-Closed SQL Data Quality Gates ([`reports/flow_control_and_dq_day10_11.json`](reports/flow_control_and_dq_day10_11.json))

- **Two-Tier Atomic Rate Limiting (`src/rt_data_platform/flow_control.py`)**: `TenantRateLimiter` enforces both a global cluster token bucket and per-tenant token buckets atomically (never consuming global tokens when a noisy tenant is rejected, and never consuming a tenant's tokens when the global bucket rejects). `StreamingPipeline.ingest_raw_events_throttled()` returns rejected valid payloads explicitly in `rate_limited_payloads` with `retry_after_sec` rather than dropping them or polluting `events.dlq.v1`.
- **Bounded Prefetch Hysteresis & AIMD Lag Backpressure**: `BoundedPrefetchQueue` enforces hard record and UTF-8 byte caps with high-water (`0.80`) / low-water (`0.40`) pause/resume hysteresis to prevent oscillation, while `LagDrivenBackpressureController` adapts consumer batch sizes via AIMD against an exponential moving average of warehouse commit latency and transitions cleanly across `NORMAL`, `THROTTLED`, and `SHED_LOAD`.
- **Fail-Closed SQL Staging Quality & Drift Gates (`src/rt_data_platform/data_quality.py`)**: `DataQualityGate` executes SQL assertions directly against `stg_telemetry_events` and historical `core_telemetry_events` (compatible with both DuckDB and SQLite) before promoting a micro-batch — checking non-empty keys, monetary bounds, allowed event types, intra/cross-batch duplicate ratio, `p95` latency SLA, and statistical z-score drift on batch mean `amount_cents` and `latency_ms`. Any failing `BLOCKING` assertion logs the full check breakdown to `dq_audit_log`, drops the rejected staging batch without mutating `core_telemetry_events` / `mart_tenant_hourly_metrics` / `batch_commit_ledger`, and **withholds Kafka consumer offset commits** so anomalous batches are never silently skipped or promoted.
- **Measured Audit (`python -B -m rt_data_platform.cli flow-dq-audit`)**: On Apple Silicon (`arm64`, Python 3.13.2, DuckDB, `seed = 20261209`, `1,192.97 ms`), `tenant-noisy` had `70/100` burst events throttled while all four well-behaved tenants had `0` throttles (`80/80` admitted); `BoundedPrefetchQueue` capped at `40/40` records (`13,358` bytes) with `1` pause and `1` resume transition; and the SQL `DataQualityGate` promoted `110` healthy baseline events (`216,141` cents) before blocking a `30`-event anomalous drift batch (`latency_p95_sla`, `amount_mean_drift_zscore`, `latency_mean_drift_zscore`) with `0` corrupted rows promoted and `30` uncommitted lag preserved.

## Atomic warehouse batches and uncertain commit outcomes

`SQLWarehouseLoader.load_micro_batch` now owns an explicit SQL transaction covering
staging, quality-audit writes, core promotion, hourly-mart refresh and the batch
checkpoint ledger, on both DuckDB and SQLite. Before SQL commit, an error rolls
back the entire candidate; existing rows and ledger state remain unchanged.
A quality-blocked batch commits its rejection audit and staging cleanup only,
returning no next offsets. The log offset file is still committed **after** SQL;
ledger reconciliation/idempotent replay handle that separate boundary.

The loader requires an idle, exclusively owned connection. Caller-managed or
nested transactions are rejected before starting a batch; they are not silently
committed or rolled back. DuckDB's transaction-ID probe was verified against the
pinned engine; its documented [`txid_current()`](https://duckdb.org/docs/1.4/sql/functions/utility.html)
identifies the current transaction. Do not share the connection with concurrent
callers, and do not issue transaction-control statements from quality callbacks.

If a SQL error can be rolled back, the same loader may retry. If rollback cannot
be confirmed—for example, commit succeeded but its acknowledgement was lost—the
loader raises `WarehouseTransactionStateError` and rejects further batches. Close
it, create a fresh loader, inspect/reconcile the ledger and retry idempotently.
An exception in this case does **not** imply that the batch was rolled back.
This is a local SQL guarantee, not a distributed SQL/Kafka transaction or fencing
of external side effects.

```sh
PYTHONPATH=.:src python -B scripts/warehouse_atomicity_audit.py --events 200 --output /tmp/warehouse_atomicity.json
```

The command uses fresh temporary DuckDB/SQLite files, injects a ledger-write
failure after promotion, verifies rollback after reopening, then checks retry,
replay and row/cents conservation. Output must be new. The measured result is in
[`reports/warehouse_atomicity_audit.json`](reports/warehouse_atomicity_audit.json).
The unit suite additionally exercises real process exits before ledger commit,
failure boundaries, caller-owned transactions and lost commit acknowledgements.

---

## Point-in-Time SCD Type 2 Enrichment & Pipeline Observability ([`reports/scd2_and_observability_day15_16.json`](reports/scd2_and_observability_day15_16.json))

- **Zero-Leakage Temporal Enrichment (`src/rt_data_platform/scd2.py`)**: `CustomerTierSCD2Store` manages transactional half-open `[valid_from_ms, valid_to_ms)` customer tier history in `dim_tenant_tier_scd2` (compatible with both DuckDB and SQLite), rejects backdated/overlapping tier transitions, verifies interval contiguity (`verify_interval_invariants`), and joins `core_telemetry_events` strictly on `event_ts_ms` with fail-closed 1:1 fan-out detection. Pre-onboarding events stay `tier = "unknown"` and late-arriving historical events backfilled through DLQ replay match their true historical tier rather than leaking the tenant's current upgraded tier. `BigQueryCompiler.compile_scd2_point_in_time_enrichment()` emits matching BigQuery Standard SQL DDL and temporal `LEFT JOIN` SQL.
- **Consumer Lag, Watermark Skew & Prometheus/HTTP Endpoints (`src/rt_data_platform/observability.py`)**: `PipelineObservabilityCollector` collects per-partition consumer lag, lag skew ratio, per-partition event-time watermarks, `watermark_skew_ms = max(wm) - min(wm)`, DLQ ratio, and SQL DQ pass/block counts. `ObservabilityHttpServer` (restricted to loopback addresses) serves `GET /healthz` (`200 OK` or `503 Service Unavailable` on SLA breach), `GET /diagnostics` (JSON), and `GET /metrics` (Prometheus `0.0.4` text exposition format) with `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`.
- **Measured Audit (`python -B -m rt_data_platform.cli scd2-obs-audit`)**: On Apple Silicon (`arm64`, Python 3.13.2, DuckDB 1.5.2, `seed = 20261211`, `1,526.105 ms`), `182/182` events conserved exact 1:1 temporal enrichment across `6` SCD2 versions (`0` interval violations), pre-onboarding event isolated as `unknown`, late-arriving historical backfill matched `free` (`v1`), and point-in-time joins prevented `77` naive current-state tier mismatches and `$1,344.43` (`134,443` cents) of net revenue distortion. Live loopback `/diagnostics` served `25` requests at `p50 = 4.457 ms` / `p95 = 6.154 ms`, `/metrics` emitted `17` Prometheus series, and `/healthz` flagged `503 degraded` when `watermark_skew_ms = 110,000 ms` exceeded the `10,000 ms` threshold.

## Tenant skew stress audit

Run `PYTHONPATH=src python -B -m rt_data_platform.skew_benchmark --output /tmp/tenant-skew.json`.
The seeded uniform and Zipf(1.5) fixtures each use 128 fixed tenant keys, eight
partitions, 500-record batches and one SQL thread. Three alternating-order
measured runs follow one warmup per scenario. Each fresh local pipeline verifies
row/cents conservation, empty DLQ and zero final lag. Reports include per-partition
loads, max/mean skew, raw timing samples and fixture hashes.
See `reports/tenant_skew_stress.json` for the measured 3,000-event fixture.
Timing includes validation, local produce and SQL drain, excluding construction,
fixture generation, final SQL checks and cleanup. This single-caller in-memory
log/embedded SQL audit does not measure real broker parallelism or production
capacity; one seed/key mapping cannot establish a general causal throughput effect.
Historical benchmarks have separate provenance and are preserved.

## Fresh-clone walkthrough

See [WALKTHROUGH.md](WALKTHROUGH.md) for the single-command isolated verification and separate real-broker gate.

## Final release evidence

[RELEASE_ACCEPTANCE.md](RELEASE_ACCEPTANCE.md) explains the required same-revision
local/real-broker evidence job and the separate independent-review/capacity gate.
A technical pass does not authorize merge, deployment or slot release.

Numeric ingestion bounds: `amount_cents` must fit nonnegative signed int64
(`[0, 2^63-1]`), and `latency_ms` must convert to a finite nonnegative float.
NaN, infinity and overflowing numeric values are quarantined with the existing
`INVALID_AMOUNT_CENTS` / `INVALID_LATENCY_MS` codes before typed SQL ingestion.
Valid finite latency rounding and maximum int64 amounts remain supported.
