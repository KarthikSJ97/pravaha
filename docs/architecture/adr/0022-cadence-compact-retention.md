# ADR 0022: Cadence compaction and retention workflows

## Status

Accepted (Phase 5 — slice 7)

## Context

ADR 0016 shipped Silver/Gold **inventory** only. Compaction rewrite and
deletion of superseded `part-NNNN.parquet` were deferred to Phase 5.
`PROJECT_CONTEXT.md` §9 requires compaction as a **controlled, bounded**
workflow and a documented retention window. Cadence must start/watch those
jobs; Spark still owns Parquet rewrite. Bronze NDJSON is never compacted
(ADR 0011 checksums) and must not be deleted by retention.

## Options

1. **Always-on compact of every partition** — races readers; unbounded.
2. **Cadence inventory + optional one-partition compact; separate bounded
   retention** — explicit range, idempotent skip, operator `apply`.
3. **Delete originals in the compact job** — mixes rewrite and destroy.

## Decision

- Workflow **`CompactWorkflow`** id `pravaha/compact/<run_id>`. Always runs
  inventory (`compact_inventory.py`). `--apply` compact is a **second**
  activity (`compact_apply.py`) and requires `layer` (`silver`|`gold`),
  `dataset`, and `ingest_date`. Reuse **AllowDuplicateFailedOnly**.
- Compact apply: if `part-compacted-0001.parquet` exists, skip
  (`idempotent_skip=true`). Else read original `part-NNNN.parquet` only,
  `coalesce(1)` to staging `_compact_run_id=<run_id>/`, promote only if the
  compacted path is absent. Originals stay.
- Workflow **`RetentionWorkflow`** id `pravaha/retention/<run_id>`. Default
  **dry-run**. `--apply` deletes at most `max_files` (default 32) original
  `part-NNNN.parquet` in **one** Silver/Gold partition **and only if** a
  `part-compacted-*.parquet` exists. Never Bronze, never metadata.
- `spark-dev` submit gateway runs inventory/retention as `python3` and compact
  apply as `spark-submit`. Cadence is not the rewrite engine.

## Consequences

- Queries that glob `part-*.parquet` can see both original and compacted files
  until retention apply. Documented; later query layer should prefer compacted.
- Inventory-only compact is the safe default (`APPLY` unset).

## Revisit when

- Hive/Iceberg compaction, or query engines that cannot glob mixed names.
