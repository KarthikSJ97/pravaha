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

Spark History Server (completed `spark-submit` jobs): **http://localhost:18090**
(`SPARK_HISTORY_HOST_PORT`). Cadence Web (http://localhost:18088) shows workflow
start/watch; History shows Spark stages after the driver exits. Skip-path runs
that never start a SparkSession do not appear. Inventory/retention `python3`
jobs are not Spark apps.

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

Trino registration (Phase 6 slice 3): `make query-register-silver-normalized-events`
then `make query-silver-normalized-events INGEST_DATE=…` ([query.md](query.md)).

## Processing checkpoint (slice 4)

After Silver is finalized, the job writes
`<prefix>/metadata/checkpoints/spark-etl/<job_id>.checkpoint.json` (ADR 0015).
A retry of the same Bronze `batch_ids` prints `idempotent_skip=true` and does not
rewrite committed Parquet.

```bash
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-a
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-b
```

## OSM silver→gold (slice 5)

First query-oriented Gold dataset: `event_counts` (entity_type × operation per ingest_date).
Schema: [osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md).

```bash
make spark-osm-silver-to-gold INGEST_DATE=2026-12-12 RUN_ID=dev-gold-1
make spark-osm-gold-query INGEST_DATE=2026-12-12
make spark-osm-silver-to-gold PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-gold-1
make spark-osm-gold-query PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12
```

Job: `processing/spark/osm/silver_to_gold.py`.  
Sample SQL: `processing/spark/osm/queries/event_counts.sql`.  
Query glob: `/hdfs/<prefix>/gold/osm/event_counts/ingest_date=*/part-*.parquet`.

## Data-quality report (slice 6)

Each Spark ETL run writes a DQ/metrics report next to the run manifest:

`<prefix>/metadata/manifests/spark-etl/<job_id>/<run_id>.dq.json`

Contract: `src/contracts/spark-etl-dq-report/v1`. It records Spark throughput (records/sec),
duplicate and quarantine rates, output bytes, and named checks (`count_reconcile`,
`output_present`). These are **Spark job** metrics, not Kafka ingestion rates.

Trino ops tables over manifests/checkpoints (Phase 6 slice 5): [query-freshness-lineage.md](query-freshness-lineage.md).

## Compaction / small files (slice 7)

Spark compaction is opt-in and bounded (ADR 0016). Phase 4 ships an **inventory
stub** only — it does not rewrite committed Silver/Gold.

```bash
make spark-osm-compact-inventory
make spark-osm-compact-inventory PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Phase 4 inventory is still the default (`--apply` on the inventory script exits 2).
Phase 5 bounded rewrite: `make spark-osm-compact-apply` / `make cadence-compact APPLY=true`.
Original `part-NNNN.parquet` stays until `make spark-osm-retain APPLY=true` (or
`make cadence-retention APPLY=true`). Bronze NDJSON is never compacted or deleted.

Phase 4 sign-off: [phase-4-exit-criteria.md](phase-4-exit-criteria.md).
Delivery: [phase-4-plan.md](phase-4-plan.md).

## Cadence start (Phase 5 slice 5)

Cadence submits the same `spark-submit` jobs; it does not replace Spark.

```bash
make cadence-spark PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
```

See [cadence.md](cadence.md) and [ADR 0020](../architecture/adr/0020-cadence-spark-etl-workflow.md).

Cadence can also **reconcile** those artifacts (DQ + sink/ETL manifests) without
re-running Spark:

```bash
make cadence-reconcile PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=cadence-spark-a
```

See [ADR 0021](../architecture/adr/0021-cadence-reconcile-workflow.md).

Compaction inventory and optional one-partition rewrite:

```bash
make cadence-compact PATH_PREFIX=pravaha/replay/run_id=scenario-baseline RUN_ID=cadence-compact-a
```

See [ADR 0022](../architecture/adr/0022-cadence-compact-retention.md).