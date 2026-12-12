# Cadence (Phase 5)

Cadence orchestrates long-running lifecycle jobs. It is **not** the per-event
transport ([ADR 0017](../architecture/adr/0017-cadence-in-compose.md)).

## Dev profile (slice 1)

Optional Compose profile `cadence` (Postgres + Cadence server + Web + domain
register). Not started by `make dev-up`.

```bash
make dev-up-cadence
make cadence-domain-describe
```

| Service | Host |
|---------|------|
| Cadence Web | http://localhost:18088 (`CADENCE_WEB_HOST_PORT`) |
| Frontend TChannel | `localhost:17933` (`CADENCE_FRONTEND_HOST_PORT`) |
| Frontend gRPC | `localhost:17833` (`CADENCE_GRPC_HOST_PORT`) |
| Postgres | `localhost:15432` (`CADENCE_POSTGRES_HOST_PORT`) |

In-cluster (later workers): `cadence:7933` (TChannel), `cadence:7833` (gRPC).
Domain: **`pravaha`** (`CADENCE_DOMAIN`).

Web talks gRPC (`CADENCE_GRPC_PEERS=cadence:7833`). Local-dev Postgres credentials
are in `.env` (`CADENCE_POSTGRES_USER` / `CADENCE_POSTGRES_PASSWORD`); do not
reuse this instance as an application database.

Persistence: named volume `cadence-postgres-data`. `make dev-down` stops the
profile; `make dev-reset-volumes` deletes the volume.

## Worker (slice 2)

`cadence-worker` polls task list **`pravaha-lifecycle`** (ADR 0018). Slice 2
registers **PingWorkflow** so pollers start; later slices add lifecycle jobs
on the same list.

```bash
make cadence-tasklist-describe
curl -s http://localhost:18087/readyz
make cadence-ping
```

Host: http://localhost:18087 (`PRAVAHA_CADENCE_WORKER_HOST_PORT`). In-cluster the
worker dials `cadence:7933` (TChannel). Restarting the worker must not take down
Cadence server or the `pravaha` domain.

```bash
docker compose -f deployments/docker/compose.yaml -f deployments/docker/compose.cadence.yaml \
  --profile cadence restart cadence-worker
```

## Snapshot / bootstrap (slice 3)

`SnapshotWorkflow` records the Phase 1 bootstrap contract (region, snapshot
topic, expected manifest/alignment paths). It does **not** download the PBF
([ADR 0023](../architecture/adr/0023-cadence-snapshot-workflow.md)). Workflow id
`pravaha/snapshot/<region>`.

```bash
make cadence-snapshot REGION=karnataka
```

`present=false` until `make osm-snapshot-download` has written a manifest the
worker can read. Reusing the same region after success is rejected.

## Resume probe (slice 8)

`ResumeProbeWorkflow` pings, sleeps 20s, then pings again. Start it, restart
`cadence-worker`, and observe `resumed:pong:pong` — history lives on the
Cadence server, not the worker process.

```bash
make cadence-resume-probe RESUME_ID=slice8-1
```

## Replay workflow (slice 4)

`ReplayWorkflow` publishes a dataset onto ADR 0013 isolated topics, keyed by
`replay_run_id` (workflow id `pravaha/replay/<run_id>`). Cadence does not replace
Kafka as the event path.

```bash
make cadence-replay RUN_ID=cadence-slice4-1
```

A completed run_id cannot be started again (workflow id reuse: allow duplicate
only if last run failed). Use a new id for another replay. Optional
`make dev-up-replay` consumes those topics.

## Spark ETL workflow (slice 5)

`SparkETLWorkflow` starts the existing Bronze→Silver then Silver→Gold jobs
(`spark-submit` via the `spark-dev` gateway). Spark still owns ETL and the
ADR 0015 checkpoint; Cadence only starts and watches. Workflow id
`pravaha/spark-etl/<run_id>`.

```bash
make dev-up-spark
make cadence-spark PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
```

A second Cadence start with a **new** `run_id` on the same prefix/date should
complete with `idempotent_skip=true`. Reusing the same Cadence `run_id` after
success is rejected. Host gateway: http://localhost:18089/healthz
(`SPARK_SUBMIT_HOST_PORT`). In-cluster the worker uses `http://spark-dev:18089`.
Spark History Server (job stages after the driver exits): http://localhost:18090.

## Validation / reconciliation (slice 6)

`ReconcileWorkflow` reads Spark DQ reports, Spark ETL manifests, and (for
bronze→silver) sink batch manifests. It does not run Spark. Workflow id
`pravaha/reconcile/<run_id>`.

```bash
make cadence-reconcile PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
```

Result `passed=true` when counts reconcile and DQ `quality.passed` is true.
Reusing the same `run_id` after success is rejected. `cadence-worker` mounts
`hdfs-data` read-only.

## Compaction and retention (slice 7)

`CompactWorkflow` always inventories Silver/Gold (`compact_inventory.py`).
Bounded compact (`APPLY=true`) rewrites **one** partition to
`part-compacted-0001.parquet` without deleting originals. `RetentionWorkflow`
dry-runs by default; `--apply` deletes at most `max_files` original
`part-NNNN.parquet` files **only if** a compacted replacement exists. Bronze is
never compacted or deleted.

```bash
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline RUN_ID=cadence-compact-a
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline \
  LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 APPLY=true RUN_ID=cadence-compact-b
make cadence-retention PATH_PREFIX=pravaha/replay/run_id=scenario-baseline \
  LAYER=gold DATASET=event_counts INGEST_DATE=2026-12-12 RUN_ID=cadence-retain-a
```

Workflow ids: `pravaha/compact/<run_id>`, `pravaha/retention/<run_id>`.
See [ADR 0022](../architecture/adr/0022-cadence-compact-retention.md).

## Exit criteria

[phase-5-exit-criteria.md](phase-5-exit-criteria.md) maps `PROJECT_CONTEXT.md`
Phase 5. Kafka remains the per-event path.
