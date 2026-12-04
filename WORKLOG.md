# Work Log (`real-time-data-platform`)

## November 26, 2026 — Day 1: Event Contract, Partitioned Kafka Log Engine, SQL Warehouse Loader & Baseline Benchmark

- Initialized `real-time-data-platform` (Active New Project Slot 1/2) with `ARCHITECTURE.md`, 21-day `ROADMAP.md`, `AGENTS.md`, `WORKLOG.md`, `Dockerfile`, `docker-compose.yml`, `sql/bigquery_schema.sql`, and `.github/workflows/ci.yml`.
- Implemented versioned v1.0 schema contract validator and structured dead-letter router (`src/rt_data_platform/contract.py`), Apache Kafka-compatible 32-bit `murmur2` key partitioner and CRC32-verified partitioned topic log with consumer-group atomic offset commits (`src/rt_data_platform/kafka_log.py`), DuckDB/SQLite micro-batch deduplicating warehouse loader and BigQuery partitioned/clustered DDL & `MERGE` compiler (`src/rt_data_platform/warehouse.py`), end-to-end streaming pipeline (`src/rt_data_platform/pipeline.py`), and CLI demo + seeded benchmark runner (`src/rt_data_platform/cli.py`).
- Added comprehensive unit and integration tests (`tests/test_platform.py`) covering UTC timestamp normalization, dead-letter quarantine reason codes, murmur2 partition determinism, CRC32 disk corruption detection, intra-batch and cross-batch duplicate deduplication, crash-before-offset-commit recovery, BigQuery DDL/MERGE compilation, and financial conservation.

## November 27, 2026 — Day 2: Schema Evolution Registry & Dead-Letter Replay Metadata

- Implemented `FieldSpec`, `SchemaDefinition`, and `SchemaRegistry` (`src/rt_data_platform/contract.py`) enforcing `BACKWARD`, `FORWARD`, and `FULL` compatibility across schema versions (`1.0` and `1.1` with optional `region` attribute).
- Enriched `DeadLetterRecord` with deterministic SHA-256 `quarantine_id`, `schema_version_attempted`, and `replay_eligible` classification, verified by 9/9 unit and integration tests (`tests/test_platform.py`).

## December 4, 2026 — Days 3–7: Event-Time Watermarking, Two-Phase Batch Ledger, Windowed SQL Aggregations, Session Merging & BigQuery Partition Pruning

- Implemented `PartitionWatermarkTracker` (`src/rt_data_platform/pipeline.py`) tracking per-partition event-time watermarks with bounded out-of-orderness tolerance and late-event side-output routing.
- Implemented persistent two-phase `batch_commit_ledger` (`src/rt_data_platform/warehouse.py`) storing `(batch_id, partition_offsets_json, next_offsets_json, payload_sha256)` atomically inside the warehouse transaction with idempotent replay protection.
- Implemented `compute_window_aggregations` (`src/rt_data_platform/warehouse.py`) for tumbling and overlapping sliding event-time windows (`60s`, `300s`, `3600s`) with strict conservation parity against `core_telemetry_events`.
- Implemented `InactivitySessionWindowizer` (`src/rt_data_platform/pipeline.py`) for dynamic inactivity-gap session windows that merge previously split intervals when out-of-order bridge events arrive.
- Implemented `BigQueryCompiler.compile_partition_pruned_merge` (`src/rt_data_platform/warehouse.py`) pushing explicit `target.event_date IN (...)` partition predicates into BigQuery `MERGE` statements.
- Verified 14/14 unit and integration tests passing (`pytest -v`).
