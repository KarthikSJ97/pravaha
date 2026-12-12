# Phase 5 delivery plan

Goal: orchestrate long-running data lifecycle jobs with Cadence
(`PROJECT_CONTEXT.md` Phase 5). Cadence is **not** the per-event transport.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0017, optional Compose profile `cadence` (Postgres + server + Web + domain `pravaha`) | Web UI up; `make cadence-domain-describe` |
| **2** | Go worker skeleton, domain client, task list | Worker registers; restart does not crash the server |
| **3** | Snapshot / bootstrap workflow | Idempotent start; visible in Cadence Web |
| **4** | Backfill / replay workflow | Isolated replay run keyed by `replay_run_id` |
| **5** | Spark job workflow (bronze→silver / silver→gold) | Workflow submits existing `make spark-*` jobs; checkpoint skip honored |
| **6** | Validation / reconciliation workflow | Uses Spark DQ report + sink/ETL manifests |
| **7** | Compaction + retention workflows | Inventory (ADR 0016) then bounded compact/delete |
| **8** | Failure tests, worker restart, Phase 5 exit, README **Complete** | [PROJECT_CONTEXT.md](../../PROJECT_CONTEXT.md) Phase 5 checklist |

## Slice 8 verification

```bash
go test -race -count=1 ./src/cadence-worker/... ./src/internal/cadence/...
make build-cadence-worker
make sync-env
make dev-up-cadence
curl -s http://localhost:18087/readyz
make cadence-snapshot REGION=karnataka
make cadence-snapshot REGION=karnataka
make cadence-resume-probe RESUME_ID=slice8-1
make cadence-ping
```

Expect unit tests to cover retry-then-succeed and exhaust-retries. Snapshot
completes without downloading a PBF (`present=false` unless a manifest is
mounted). Second `REGION=karnataka` start is rejected. Resume probe result
`resumed:pong:pong` after `cadence-worker` restart. Cadence Web:
`pravaha/snapshot/karnataka`, `pravaha/resume-probe/slice8-1`.
See [phase-5-exit-criteria.md](phase-5-exit-criteria.md) and
[ADR 0023](../architecture/adr/0023-cadence-snapshot-workflow.md).

## Slice 3 verification

Slice 3 (snapshot) landed with slice 8. Same as `make cadence-snapshot` above.

## Scope notes

- **Kafka** remains the high-volume event path.
- **Spark** still owns distributed ETL; Cadence only starts and watches jobs.
- Workflows must be idempotent, retry-aware, and explicit about input range /
  output version (`PROJECT_CONTEXT.md` §12).
- Slice 1 is **infrastructure only** — no workers or workflow code.
Slice 3 (snapshot) is independent of slice 4 (replay).

## Slice 7 verification

```bash
go test -race -count=1 ./src/cadence-worker/internal/lifecycwf/...
PYTHONPATH=processing/spark python3 -m unittest common.test_compact_apply common.test_retain common.test_submit_server -v
make dev-up-spark
make dev-up-cadence
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline RUN_ID=cadence-compact-a
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 APPLY=true RUN_ID=cadence-compact-b
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 APPLY=true RUN_ID=cadence-compact-c
make cadence-retention PATH_PREFIX=pravaha/replay/run_id=scenario-baseline LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=cadence-retain-a
```

Inventory-only compact completes with `file_count` in the activity summary. Apply writes
`part-compacted-0001.parquet` (or `idempotent_skip=true` if it already exists). Retention
default is dry-run (`apply=false`, `files_deleted=0`). Repeating `RUN_ID=cadence-compact-a`
is rejected. Cadence Web: `pravaha/compact/cadence-compact-a`,
`pravaha/retention/cadence-retain-a`.
See [ADR 0022](../architecture/adr/0022-cadence-compact-retention.md).

## Slice 6 verification

```bash
go test -race -count=1 ./src/cadence-worker/internal/reconcilwf/...
make dev-up-cadence
make cadence-reconcile PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
make cadence-reconcile PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
```

Needs Spark DQ + ETL manifests from slice 5 (or `make spark-osm-*`) and sink
batch manifests for the Bronze `batch_ids`. First run completes
`ReconcileWorkflow` with `passed=true`. Second start rejected (same workflow
id). Cadence Web: domain `pravaha`, workflow id
`pravaha/reconcile/cadence-spark-a`.
See [ADR 0021](../architecture/adr/0021-cadence-reconcile-workflow.md).

## Slice 5 verification

```bash
go test -race -count=1 ./src/cadence-worker/internal/sparkwf/...
PYTHONPATH=processing/spark python3 -m unittest common.test_submit_server -v
make sync-env
make dev-up-spark
make dev-up-cadence
curl -s http://localhost:18089/healthz
make cadence-spark PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
make cadence-spark PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-b
```

Needs bronze on the lake prefix (Phase 4 replay path). First workflow completes
`SparkETLWorkflow` with `idempotent_skip=false` (or true if that partition was
already checkpointed). Second run (new Cadence `run_id`) must show
`idempotent_skip=true` on both jobs. Repeating `RUN_ID=cadence-spark-a` is
rejected (workflow id reuse). Cadence Web: domain `pravaha`, workflow id
`pravaha/spark-etl/cadence-spark-a`.
See [ADR 0020](../architecture/adr/0020-cadence-spark-etl-workflow.md).

## Slice 4 verification

```bash
go test -race -count=1 ./src/cadence-worker/internal/replaywf/...
make dev-up-cadence
make cadence-replay RUN_ID=cadence-slice4-1
make cadence-replay RUN_ID=cadence-slice4-1
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep cadence-slice4-1
```

Expect first run to complete `ReplayWorkflow` with isolated
`pravaha.replay.cadence-slice4-1.*` topics; second start rejected (same workflow
id). Cadence Web: domain `pravaha`, workflow id `pravaha/replay/cadence-slice4-1`.
See [ADR 0019](../architecture/adr/0019-cadence-replay-workflow.md).

## Slice 2 verification

```bash
go test -race -count=1 ./src/internal/cadence/... ./src/cadence-worker/...
make build-cadence-worker
make sync-env
make dev-up-cadence
curl -s http://localhost:18087/readyz
make cadence-tasklist-describe
make cadence-ping
docker compose -f deployments/docker/compose.yaml -f deployments/docker/compose.cadence.yaml --profile cadence restart cadence-worker
curl -s http://localhost:18087/readyz
make cadence-domain-describe
make cadence-tasklist-describe
```

Expect `/readyz` ok, pollers on `pravaha-lifecycle`, `PingWorkflow` completes with `pong`, and domain `pravaha` still registered after worker restart.
See [ADR 0018](../architecture/adr/0018-cadence-go-worker.md).

## Slice 1 verification

```bash
make sync-env
make dev-up-cadence
curl -sI http://localhost:18088/domains | head -n 1
make cadence-domain-describe
```

Expect HTTP 200 from Cadence Web (`/` redirects to `/domains`) and domain `pravaha` with retention 30 days.
See [ADR 0017](../architecture/adr/0017-cadence-in-compose.md) and
[cadence.md](cadence.md).
