# Spark ETL (Phase 4)

Pravaha separates **ingestion** (Go services → Kafka → Bronze on HDFS) from **batch
ETL** (Spark → Silver/Gold).

## Layers (ADR 0014)

| Layer | Owner | OSM dev path (live) |
|-------|-------|---------------------|
| Bronze | `osm-hdfs-sink` | `pravaha/normalized/osm/ingest_date=…/batch-*.ndjson` |
| Silver | Spark | `pravaha/silver/osm/<dataset>/ingest_date=…/` |
| Gold | Spark | `pravaha/gold/osm/<dataset>/…` |

Sink batch manifests remain under `pravaha/metadata/manifests/normalized/osm/`.  
Spark job runs use `src/contracts/spark-etl-run/v1` and paths from `src/internal/lakepaths`.

## Dev helpers

```bash
make spark-etl-print-paths
```

## Spark dev profile (slice 2)

Compose profile `spark` mounts the same `hdfs-data` volume as `osm-hdfs-sink` and runs
PySpark in local mode:

```bash
make dev-up-spark
make spark-bronze-dry-run
```

Replay bronze:

```bash
make spark-bronze-dry-run PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Job script: `processing/spark/osm/bronze_read_dry_run.py`.

## OSM bronze→silver (slice 3)

Validates envelope v1, deduplicates on `(source, source_event_id)`, writes Silver Parquet and a
`spark-etl-run` v1 manifest. Invalid rows land under `quarantine/silver/osm/<job_id>/run_id=<run_id>/`.

```bash
make spark-osm-bronze-to-silver INGEST_DATE=2026-12-12 RUN_ID=dev-silver-1
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-silver-1
```

Job script: `processing/spark/osm/bronze_to_silver.py`.

## Processing checkpoint (slice 4)

After Silver is finalized, the job writes
`<prefix>/metadata/checkpoints/spark-etl/<job_id>.checkpoint.json` (ADR 0015).
A retry of the same Bronze `batch_ids` prints `idempotent_skip=true` and does not
rewrite committed Parquet.

```bash
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-a
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-b
```

Delivery: [phase-4-plan.md](phase-4-plan.md).