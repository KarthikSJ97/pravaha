# Phase 5 exit criteria

Maps `PROJECT_CONTEXT.md` Phase 5 deliverables to this repository. Sign off when each
row is satisfied in **dev Compose** (`make dev-up-cadence`, plus `make dev-up-spark`
where Spark jobs are involved). Cadence is **not** the per-event transport.

| Criterion | Evidence in Pravaha |
|-----------|---------------------|
| Snapshot / bootstrap workflow | `SnapshotWorkflow` (`pravaha/snapshot/<region>`); [ADR 0023](../architecture/adr/0023-cadence-snapshot-workflow.md); download stays `make osm-snapshot-download` |
| Backfill / replay workflow | `ReplayWorkflow`; [ADR 0019](../architecture/adr/0019-cadence-replay-workflow.md); isolated `pravaha.replay.<run_id>.*` |
| Spark job workflow | `SparkETLWorkflow`; [ADR 0020](../architecture/adr/0020-cadence-spark-etl-workflow.md); checkpoint skip honored |
| Validation / reconciliation | `ReconcileWorkflow`; [ADR 0021](../architecture/adr/0021-cadence-reconcile-workflow.md) |
| Compaction workflow | `CompactWorkflow`; [ADR 0022](../architecture/adr/0022-cadence-compact-retention.md) |
| Retention workflow | `RetentionWorkflow`; dry-run default; deletes only original `part-NNNN.parquet` when compacted replacement exists |
| Workflow visibility | Cadence Web http://localhost:18088; workflow ids `pravaha/<kind>/<id>` |
| Failure / retry tests | Cadence testsuite: activity retry then succeed; exhaust retries then fail (`ping`, `sparkwf`, `lifecycwf`, `reconcilwf`, `snapshotwf`) |
| Worker restart does not lose progress | `ResumeProbeWorkflow`: start → restart `cadence-worker` mid-sleep → `resumed:pong:pong` |
| Inputs and output versions traceable | Workflow input JSON (run_id / ingest_date / path_prefix / region); Spark run manifests + ADR 0015 checkpoint; snapshot expected paths/topics |
| Cadence is not per-event transport | Kafka remains the event path; Cadence starts/watches jobs only ([ADR 0017](../architecture/adr/0017-cadence-in-compose.md)) |

## Documented later (not Phase 5 exit)

| Item | Owner / phase |
|------|----------------|
| Cadence activity that downloads the OSM PBF | Connector job; worker does not fetch |
| Hive Metastore + Presto/Trino SQL | [phase-6-exit-criteria.md](phase-6-exit-criteria.md) |
| Multi-worker Cadence failover (distributed-test) | Later |

## Sign-off command

Cadence profile (and Spark gateway for ETL/compact) must already be up.

```bash
go test -race -count=1 ./src/cadence-worker/... ./src/internal/cadence/...
make cadence-snapshot REGION=karnataka
make cadence-resume-probe RESUME_ID=slice8-1
make cadence-ping
```

Expect: unit tests pass (retry + resume-probe); `SnapshotWorkflow` completes
(`present=false` unless a Karnataka manifest is on the worker); resume probe
result `resumed:pong:pong` after worker restart; `PingWorkflow` still `pong`.
Repeating `REGION=karnataka` / `RESUME_ID=slice8-1` is rejected after success.
Cadence Web: `pravaha/snapshot/karnataka`, `pravaha/resume-probe/slice8-1`.

Prior-slice smoke (already verified in slices 4–7) remains:

```bash
make cadence-replay RUN_ID=cadence-slice4-1
make cadence-spark PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
make cadence-reconcile PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline RUN_ID=cadence-compact-a
make cadence-retention PATH_PREFIX=pravaha/replay/run_id=scenario-baseline LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=cadence-retain-a
```

When that holds, mark Phase 5 **Complete** in [README.md](../../README.md).
