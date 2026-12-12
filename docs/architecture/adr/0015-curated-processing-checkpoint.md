# ADR 0015: Curated processing checkpoint (Phase 4 slice 4)

## Status

Accepted (Phase 4 — slice 4)

## Context

`PROJECT_CONTEXT.md` §8.3 requires a **curated processing checkpoint** distinct from
source, parser, and HDFS sink checkpoints: last Bronze input range successfully
committed to Silver/Gold. Slice 3 writes Silver Parquet and a `spark-etl-run`
manifest but overwrites `part-*.parquet` on retry. Phase 4 forbids exposing partial
output or silently double-counting a previously committed range.

## Decision

- **Checkpoint file** (under the lake prefix, including replay namespaces):  
  `<prefix>/metadata/checkpoints/spark-etl/<job_id>.checkpoint.json`  
  Contract: `src/contracts/spark-etl-checkpoint/v1`. Helpers: `src/internal/lakepaths`.
- **Value:** per `ingest_date` partition, the sorted Bronze `batch_ids` committed to
  Silver, plus output part paths, run id, transformation version, and counts.
- **Commit order:** write Silver to a run-scoped staging dir → validate counts →
  promote to the deterministic path **only if it does not already exist** → write
  `spark-etl-run` manifest → **then** atomically replace the processing checkpoint.
- **Idempotent retry:** if the checkpoint already covers the current batch set and
  Silver files exist, skip transform and skip rewrite (`idempotent_skip=true`).
- **Incremental:** new Bronze `batch_ids` for the same `ingest_date` write a new
  `part-NNNN.parquet`; existing parts are not overwritten.
- **Crash after promote, before checkpoint:** Silver file is preserved; retry
  completes the manifest and checkpoint without rewriting data.
- **Missing Silver with a covering checkpoint:** re-process that range (recovery).

## Consequences

- Slice 3 Silver already on disk is treated as committed data: first slice-4 run
  may compute counts, will not overwrite the parquet, then records the checkpoint.
- Cadence (Phase 5) can key Spark workflows on this checkpoint without a second cursor.

## Revisit when

- Watermark-based incremental reads, Hive table commits, or multi-dataset jobs
  sharing one checkpoint file.
