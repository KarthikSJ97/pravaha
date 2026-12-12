# ADR 0014: Bronze / Silver / Gold HDFS layout (Phase 4)

## Status

Accepted (Phase 4 — slice 1)

## Context

`PROJECT_CONTEXT.md` requires explicit Bronze, Silver, and Gold zones and Spark ETL
that reads **bounded, committed** ingestion inputs. Phase 2 already lands normalized
envelope NDJSON via `osm-hdfs-sink` with commit manifests (ADRs 0010, 0011). Phase 4
must name how those paths relate to the lake zones without breaking live ingestion or
replay isolation (ADR 0013).

## Decision

- **Zone semantics**
  - **Bronze (ingestion-owned):** source-faithful committed batches from the pipeline.
    OSM normalized envelopes: NDJSON batches + sink manifests from `osm-hdfs-sink`.
  - **Silver (Spark-owned):** schema-validated, typed, deduplicated outputs of ETL jobs.
  - **Gold (Spark-owned):** query-oriented aggregates and curated datasets derived from Silver.
- **Physical paths** (under `PRAVAHA_HDFS_DEV_ROOT`, optional replay `path_prefix`):
  - Bronze OSM normalized (unchanged from Phase 2):  
    `<prefix>/normalized/osm/ingest_date=YYYY-MM-DD/batch-<batch_id>.ndjson`  
    Manifests: `<prefix>/metadata/manifests/normalized/osm/<batch_id>.manifest.json`
  - Silver OSM:  
    `<prefix>/silver/osm/<dataset>/ingest_date=YYYY-MM-DD/part-<part_id>.parquet`  
    Manifests: `<prefix>/metadata/manifests/silver/osm/<dataset>/<run_id>.manifest.json`
  - Gold OSM:  
    `<prefix>/gold/osm/<dataset>/…` (partitioning chosen per dataset in later slices)
  - Spark job run records: `<prefix>/metadata/manifests/spark-etl/<job_id>/<run_id>.manifest.json`
- **Contract:** Spark jobs declare input batch/manifest ranges and output paths in
  `src/contracts/spark-etl-run/v1`. Helpers: `src/internal/lakepaths`.
- **Code tree:** Java/Spark jobs live under `processing/spark/` when introduced (slice 2+);
  slice 1 is layout + contracts only.
- **Replay:** Bronze under replay uses existing `pravaha/replay/run_id=<id>/…` prefix;
  Silver/Gold for a replay run nest under the same prefix when needed for benchmarks.

## Consequences

- Phase 2 path strings remain valid; Bronze is a **logical** layer name for those objects.
- Silver/Gold paths are unused until Spark jobs land in Phase 4 slice 2+.
- ETL manifests are separate from per-batch sink manifests to avoid conflating ingestion
  and processing commit boundaries.

## Revisit when

- Parquet vs NDJSON defaults per layer, Hive Metastore registration, or renaming
  `normalized/` to `bronze/` on disk for symmetry.