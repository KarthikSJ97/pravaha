# ADR 0016: Compaction and small-file controls (Phase 4 slice 7)

## Status

Accepted (Phase 4 — slice 7)

## Context

`PROJECT_CONTEXT.md` §9 requires bounded writer batches, recorded file-size
metrics, and Spark compaction as a **controlled workflow**, not an unbounded
rewrite of the lake. Bronze already lands as sink batches (ADR 0011). Silver and
Gold currently `coalesce(1)` per ETL run, but incremental parts (ADR 0015) can
still accumulate small Parquet files per `ingest_date`. Compaction must not
violate the processing checkpoint: committed `part-*.parquet` is not overwritten
in place.

## Options

1. **Automatic rewrite of each partition** after every ETL run — simple, but
   races with readers and double-publishes committed parts.
2. **Cadence-scheduled unbounded compact** — Phase 5 concern; too early and
   unbounded.
3. **Inventory now; bounded, opt-in compact later** — measure file counts and
   sizes; compact only a named partition when an operator (or later Cadence
   workflow) requests it, writing new files without deleting committed parts.

## Decision

- **Bronze** remains ingestion-owned. Do not compact NDJSON batches: sink
  manifests include checksums (ADR 0011). Small-file control there is **batch
  size / time rolling** in the HDFS sink, not Spark.
- **Silver / Gold** are Spark-owned. Default ETL writes still `coalesce(1)` per
  run. Incremental runs may add `part-0002+`.
- **Small-file metric:** a file below **1 MiB** is counted as small (dev
  heuristic). Query-friendly target size is **32–128 MiB** per part when
  compacting; do not aim for one file per lake.
- **Inventory job (this slice):** `processing/spark/osm/compact_inventory.py`
  walks Silver/Gold `part-*.parquet` and prints file count, total/average bytes,
  small-file count, and files per `ingest_date` partition. It does **not**
  rewrite data.
- **Compact apply (Phase 5 slice 7 / ADR 0022):** read one bounded partition
  (`layer` + `dataset` + `ingest_date`), write staging
  `_compact_run_id=<run_id>/`, promote to `part-compacted-0001.parquet` only if
  that path is absent, then record a `spark-etl-run` manifest + DQ report.
  Original `part-NNNN.parquet` stays until **RetentionWorkflow** deletes them
  (bounded, opt-in `apply`). Queries that glob `part-*.parquet` may see both
  names until retention apply.
- **Orchestration:** Cadence `CompactWorkflow` / `RetentionWorkflow` (ADR 0022);
  Spark owns Parquet rewrite. Compaction is never a per-event or always-on rewrite.

## Consequences

- Phase 4 exit does not require a working compact-rewrite job.
- DQ reports already expose `output_bytes` / `output_file_count` per ETL run
  (slice 6); inventory is the lake-wide view.
- In-place overwrite of Silver/Gold is still forbidden (ADR 0015).

## Revisit when

- Cadence compaction workflow, Hive/Iceberg table compaction, or query engines
  that cannot glob mixed `part-*` and `part-compacted-*` files.
