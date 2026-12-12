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

**Slice 4:** processing checkpoint (`common/checkpoint.py`, ADR 0015); re-run skips committed Silver.

**Slice 5:** `silver_to_gold.py` Gold `event_counts`; `make spark-osm-silver-to-gold` and `make spark-osm-gold-query`.

**Phase 5 slice 5:** Compose submit gateway `common/submit_server.py` on `spark-dev:18089` for Cadence `SparkETLWorkflow` (ADR 0020). Spark History Server: http://localhost:18090.

**Slice 6:** DQ/metrics report `*.dq.json` next to each `spark-etl-run` manifest (`common/dq_report.py`).

**Slice 7:** small-file inventory stub (`compact_inventory.py`, ADR 0016).

**Phase 5 slice 7:** bounded compact apply (`compact_apply.py`) and retention
(`retain_delete.py`); Cadence `CompactWorkflow` / `RetentionWorkflow` (ADR 0022).

See [phase-4-plan.md](../../docs/operations/phase-4-plan.md), [phase-4-exit-criteria.md](../../docs/operations/phase-4-exit-criteria.md), and [spark-etl.md](../../docs/operations/spark-etl.md).