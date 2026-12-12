# ADR 0020: Cadence Spark ETL workflow

## Status

Accepted (Phase 5 — slice 5)

## Context

Phase 4 Spark jobs already own Bronze→Silver and Silver→Gold (`make spark-osm-*`,
ADR 0014/0015). Phase 5 needs a **durable** start/watch of those jobs without
making Cadence the ETL engine or the per-event transport
(`PROJECT_CONTEXT.md` §12). Checkpoint skip (`idempotent_skip=true`) stays a
Spark concern; the workflow must surface it, not reimplement it.

`cadence-worker` is unprivileged and has no Docker socket. `spark-dev` already
runs as root with Spark and the `hdfs-data` volume.

## Options

1. **Mount docker.sock on cadence-worker** and `docker exec spark-submit` —
   group/UID fragility; extra privilege.
2. **HTTP submit gateway on spark-dev** — Cadence POSTs job args; Spark still
   runs `spark-submit` with the same scripts as `make spark-osm-*`.
3. **Embed Spark in the worker image** — huge image, duplicates the spark
   profile.

## Decision

- Workflow type **`SparkETLWorkflow`** on task list `pravaha-lifecycle`.
- Workflow id **`pravaha/spark-etl/<run_id>`**. Reuse policy
  **AllowDuplicateFailedOnly**. A new Spark `run_id` is required to observe
  ADR 0015 skip on the same `path_prefix` + `ingest_date`.
- Input: `run_id`, `ingest_date`, `path_prefix`, optional `jobs` (default
  `osm-bronze-to-silver` then `osm-silver-to-gold`).
- Activities: **SparkPlan** (validate, resolve lakepaths / checkpoint paths)
  then **SparkSubmit** once per job.
- `spark-dev` runs `processing/spark/common/submit_server.py` (Compose-only).
  `make spark-osm-*` still uses `compose run --entrypoint spark-submit`.
- Cadence is not Spark; skip is Spark’s (`idempotent_skip` in the activity
  result).

## Consequences

- Slice 5 needs both `make dev-up-spark` and `make dev-up-cadence`.
- The submit gateway is local-dev only (no auth). Production would submit to
  Spark REST / YARN / Kubernetes.
- Concurrent `make spark-*` and Cadence submits share one local Spark; the
  gateway serializes its own submits.

## Revisit when

- Cluster Spark (REST/YARN/K8s) replaces local `spark-dev`.
- Snapshot or compaction workflows need additional job ids.
