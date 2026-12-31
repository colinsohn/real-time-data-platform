# Fresh-clone local walkthrough

Prerequisites: Git, Bash, Python 3.10+ with `venv`, and network access for the
pinned packages in requirements.txt. No cloud account or paid service is used.
From a new clone, run:

```sh
git clone https://github.com/colinsohn/real-time-data-platform.git
cd real-time-data-platform
bash scripts/reproduce.sh /tmp/platform-receipt-new.json
```

The receipt must not already exist. The command creates a temporary virtual
environment, installs requirements, runs both complete test runners and then
streaming demo, local benchmark, SQL atomicity, offline cost and tenant-skew
audits. Each check must exit successfully. The environment and temporary audit
outputs are removed; the JSON receipt remains with step return codes, output
hashes, elapsed verification times and framework versions. Errors exit nonzero;
completed steps and failed status remain in the receipt. Bootstrap failures before the coordinator starts may produce no receipt.
Once the coordinator opens a receipt, dependency failures produce readable JSON
with failed status and a dependencies phase. Timeouts and launch failures record
the failing phase/error type while retaining completed steps. Pick a fresh
receipt filename for every attempt. No global Python packages are installed.

For an existing isolated environment with requirements already installed:

```sh
python -B scripts/verify_release.py --output /tmp/platform-receipt-another.json
```

The local walkthrough uses synthetic records, an embedded warehouse and local
partition log. Inspect the demo to follow validation into raw/DLQ topics, SQL
stage-to-core deduplication, aggregate conservation and committed next offsets.
The atomicity audit checks rollback behavior; the cost audit uses an offline
rate snapshot and hypothetical workload, not a live invoice. The skew audit
compares fixed-key uniform and Zipf traffic; verification times are not production
capacity measurements. Historical reports are not regenerated in the checkout.

## Separate real-broker gate

```sh
docker compose config --quiet
docker compose up --build --abort-on-container-exit --exit-code-from stream-worker
```

This needs Docker/Compose and image downloads. Use a disposable clone/project;
inspect the integration receipt and logs before removing that project's containers
and volumes. CI runs the broker gate separately. Passing local verification does
not imply this gate passed, cloud deployment readiness, concurrent rebalance,
broker-crash tolerance or replication guarantees. Final release audit and
independent review remain separate acceptance gates.

A cleanup failure after the last verification gate is still a failed walkthrough.
Success is recorded only after temporary workspace cleanup completes. Such a
failure retains all seven completed step results and identifies phase `cleanup`;
it must not be interpreted as successful release verification.
