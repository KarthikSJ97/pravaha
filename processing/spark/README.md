# Spark processing (Phase 4+)

Distributed ETL jobs: **Bronze → Silver → Gold** per [ADR 0014](../../docs/architecture/adr/0014-bronze-silver-gold-layout.md).

| Path | Purpose |
|------|---------|
| `osm/` | OSM Bronze→Silver→Gold jobs (slice 2+) |
| `common/` | Shared readers, manifest helpers, quarantine writers |

**Inputs:** committed Bronze batches from `osm-hdfs-sink` (NDJSON + sink manifest).  
**Outputs:** Silver/Gold under `pravaha/silver/…` and `pravaha/gold/…` with Spark ETL run manifests (`src/contracts/spark-etl-run/v1`).

**Slice 2:** `compose.spark.yaml` profile `spark`, `bronze_read_dry_run.py`, `make spark-bronze-dry-run`.

**Slice 3:** `bronze_to_silver.py`, shared helpers in `common/`, `make spark-osm-bronze-to-silver`.

See [phase-4-plan.md](../../docs/operations/phase-4-plan.md) and [spark-etl.md](../../docs/operations/spark-etl.md).