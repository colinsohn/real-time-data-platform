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

## December 4, 2026 — Atomic offset checkpoint repair

- Reconciled live main `06e665a5d99f431054f629ab6a5983f4017105da` (including the newly published Days 3–7 work) in a fresh isolated branch. Mac workspace/current AGY report were unavailable in this environment; no Mac edits were read or overwritten. The user reports recent AGY permission-blocked runs. Remote history was checked again before API publication.
- Fixed partial in-memory mutation on an invalid later partition/offset: build and validate a complete candidate first. Disk-backed snapshots now use sibling temporary file + flush/file fsync + atomic replacement + directory fsync. Failures before replacement preserve old state. Directory-sync failure after replacement raises an explicit `OffsetCommitDurabilityError` with memory matching the visible committed file.
- Added five regression tests with multiple failure cases: in-memory/disk invalid batches, write/fsync/replace failures and retry, post-replacement directory-sync failure, monotonic offsets and multiple groups, and actual subprocess exit before/after replacement followed by restart and continued progress.
- Python 3.12.16 / DuckDB 1.4.2, Linux x86_64: pytest 19/19 and unittest 19/19 passed (same suite, not 38 distinct tests), syntax compilation and `git diff --check` passed. Both recovery demos passed.
- Reproduced the two existing benchmark workloads separately: partitioned-log workload, 5,000 unique + 500 duplicate + 100 invalid payloads, eight partitions/batch 1,000, 5,489.65 end-to-end submitted payloads/sec, 50,593,405 cents conserved, zero lag; watermarked processor workload, 5,000 inputs / 16 partitions / batch 1,000, 17,274.95 end-to-end events/sec, 4,751 unique + 249 duplicates, conservation verified. These are single-run local smoke measurements using the existing workloads, not disk-checkpoint throughput, production capacity, or before/after performance claims. Existing benchmark reports and their distinct provenance were preserved.
- Single-writer scope remains. No broker/container/cloud deployment or physical power-loss test was performed; subprocess exit tests exercise process-crash boundaries. The append log is not made power-loss durable by this repair. Existing Days 8–21 roadmap work remains unfinished; this safety repair does not mark those milestones complete. Self-review is not independent review. Publication/CI receipt belongs in the PR and daily handoff.
