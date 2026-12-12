# ADR 0021: Cadence validation / reconciliation workflow

## Status

Accepted (Phase 5 — slice 6)

## Context

Phase 4 already writes sink batch manifests (ADR 0011), Spark ETL run manifests,
and Spark DQ reports (`count_reconcile`, `output_present`). Phase 5 needs a
**durable** operator start that reads those artifacts for a bounded Spark
`run_id` + `ingest_date` and does not re-run ETL or become a per-event workflow
(`PROJECT_CONTEXT.md` §8.6, §12).

## Options

1. **Keep `make spark-*` + eyeball JSON** — no Cadence visibility or retry.
2. **Cadence workflow that reads lake metadata** — one workflow per Spark run.
3. **Cadence workflow that re-queries Parquet** — duplicates Spark; heavier.

## Decision

- Workflow type **`ReconcileWorkflow`** on task list `pravaha-lifecycle`.
- Workflow id **`pravaha/reconcile/<run_id>`** (the Spark ETL `run_id`).
  Reuse policy **AllowDuplicateFailedOnly**.
- Input: `run_id`, `ingest_date`, `path_prefix`, optional `jobs` (default
  bronze→silver then silver→gold).
- Activities: **ReconcilePlan** (paths) then **ReconcileCheck** (read JSON).
- Checks: ETL manifest committed; DQ report `quality.passed`; ETL vs DQ
  counts; `accepted+rejected+quarantined == input`; for bronze→silver, sum of
  sink `record_count` for `input.batch_ids` equals Spark `input_records`.
- Cadence-worker mounts `hdfs-data` read-only. Spark still owns ETL; this
  workflow does not call `spark-submit`.
- Failed quality is a **completed** workflow with `passed=false` (visible
  result). Missing artifacts fail the activity (retry).

## Consequences

- Slice 6 needs lake files from a prior Spark run (slice 5 or `make spark-*`).
- Does not compare Kafka metrics; those stay on the benchmark report.

## Revisit when

- Hive/Presto row counts replace file-metadata checks.
- Snapshot bootstrap needs a separate reconcile keyed by snapshot version.
