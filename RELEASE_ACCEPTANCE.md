# Technical release evidence and capacity-transition gate

The final roadmap acceptance is **pending independent review**. A green local demo
or CI result alone must not release the platform's active-project slot.

The `release-evidence` CI job waits for both Python verification and real broker
verification. Each job emits a source-commit field, and artifacts are scoped to
run ID **and attempt**. The gate reads those exact artifacts, requires both to
identify the expected workflow revision, validates their schema and conservation
invariants, and retains receipt SHA-256 values. Missing, failed, stale or
inconsistent evidence fails CI. This is consistency checking, not signed
attestation or proof against forged receipts; the CI job graph supplies context.

```sh
python -B scripts/release_acceptance.py \
  --local /tmp/evidence/local/release-walkthrough.json \
  --broker /tmp/evidence/broker/broker_smoke.json \
  --expected-commit FULL_WORKFLOW_SHA \
  --output /tmp/new-release-evidence.json
```

The output path must be new. Local walkthrough/broker receipts outside CI may
have no source commit; the combined gate rejects those as release evidence.
Do not assign an arbitrary revision to pass the check. For pull-request CI, the
workflow revision can be GitHub's test merge commit rather than branch head.

| Acceptance area | Evidence checked | Limits |
| --- | --- | --- |
| Contracts, partitioning, checkpoint/SQL recovery, DQ, temporal enrichment, observability | Complete pytest and unittest suites in walkthrough | Synthetic fixtures, not all production workloads |
| Demo, benchmark, warehouse rollback, offline cost, tenant skew | Seven ordered successful walkthrough gates with valid output hashes and finite timings | Verification timing is not service capacity; cost model is offline |
| Real broker path | Named broker audit, DuckDB Arrow path, input/unique-row/cents conservation | One disposable broker, three partitions, one active consumer |
| Replay and quarantine | SQL rollback, ledger replay, precommit redelivery, zero postcommit redelivery, unique DLQ sources and offsets | Orderly client restart; no broker crash, replication or concurrent rebalance claim |
| Source and run linkage | Same full workflow revision and same-run/attempt artifacts | Consistency checks, not independent provenance authentication |
| Review and capacity transition | Reviewer assesses evidence/limitations on current published head | Remains a separate human/independent review and authorization gate |

A passing result is `technical_status: passed`, **always** accompanied by
`independent_review_required: true` and `release_authorized: false`. It does not
merge, tag, deploy or release capacity. Before changing the two-active-project
allocation, resolve independent review findings and verify all final roadmap
criteria on the actual accepted head. The roadmap's final checkbox remains open.

No cloud API, registry publication, private data, production throughput or
cross-system distributed atomicity claim is part of this gate. Existing reports
retain their dated provenance; new verification runs must not replace historical
benchmark evidence with newer timings under the same identity.
