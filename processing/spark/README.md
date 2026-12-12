# Spark processing (Phase 4+)

Distributed ETL jobs: **Bronze → Silver → Gold** per [ADR 0014](../../docs/architecture/adr/0014-bronze-silver-gold-layout.md).

| Path | Purpose |
|------|---------|
| `osm/` | OSM Bronze→Silver→Gold jobs (slice 2+) |
| `common/` | Shared readers, manifest helpers, quarantine writers |

**Inputs:** committed Bronze batches from `osm-hdfs-sink` (NDJSON + sink manifest).  
**Outputs:** Silver/Gold under `pravaha/silver/…` and `pravaha/gold/…` with Spark ETL run manifests (`src/contracts/spark-etl-run/v1`).

Local dev Spark (Compose profile) lands in Phase 4 slice 2. See [phase-4-plan.md](../../docs/operations/phase-4-plan.md).