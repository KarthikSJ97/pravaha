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

Delivery: [phase-4-plan.md](phase-4-plan.md).