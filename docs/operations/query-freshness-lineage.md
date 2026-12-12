# Query freshness and lineage (Phase 6 slice 5)

Curated **Silver/Gold** Parquet is committed by Spark jobs that always write:

| Artifact | Path (under lake `<prefix>`) | Contract |
|----------|------------------------------|----------|
| Run manifest | `metadata/manifests/spark-etl/<job_id>/<run_id>.manifest.json` | `src/contracts/spark-etl-run/v1` |
| DQ report | `metadata/manifests/spark-etl/<job_id>/<run_id>.dq.json` | `src/contracts/spark-etl-dq-report/v1` |
| Processing checkpoint | `metadata/checkpoints/spark-etl/<job_id>.checkpoint.json` | `src/contracts/spark-etl-checkpoint/v1` (ADR 0015) |

**Freshness** (when was data last updated for an `ingest_date`):

- **Manifest `finished_at`** — wall-clock end of each bounded run (`hive.ops.spark_etl_runs`).
- **Checkpoint `committed_at`** — per output part after promote (`hive.ops.spark_etl_checkpoint_outputs`); preferred for “what is committed on disk”.

**Lineage** (bronze→silver→gold):

1. `osm-bronze-to-silver` manifest `output.data_path` → Silver `normalized_events` Parquet.
2. `osm-silver-to-gold` manifest `input.batch_ids` / Silver path → Gold `event_counts` Parquet.
3. Checkpoint rows link `run_id`, `data_path`, and `committed_at` across incremental parts.

Cadence `ReconcileWorkflow` reads the same manifest/DQ paths in-process; the ops tables
are a **SQL-facing snapshot** for Trino only.

## Register SQL tables

Materializes CSV under `_query_roots/<prefix-link>/ops/` (no `=` in URIs) from JSON
on `hdfs-data`, then registers Hive external tables:

```bash
make dev-up-query
# spark-dev image used once to run materialize-etl-lineage.py (query profile need not include spark running)
make query-register-etl-lineage \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Tables:

- `hive.ops.spark_etl_runs`
- `hive.ops.spark_etl_checkpoint_outputs`

Re-run after new ETL or when `PATH_PREFIX` changes.

## Example SQL

```bash
make query-etl-freshness INGEST_DATE=2026-12-12
make query-sql-file.sh trino/05_etl_freshness_by_dataset.sql   # via INGEST_DATE env in query-sql-file
INGEST_DATE=2026-12-12 bash deployments/docker/scripts/query-sql-file.sh trino/06_etl_checkpoint_committed_at.sql
```

Join manifests to curated tables by matching `output_data_path` / `ingest_date` to
`hive.silver.osm_normalized_events` / `hive.gold.osm_event_counts` partitions
(see [query-examples.md](query-examples.md)).

Sink batch manifests (`metadata/manifests/normalized/osm/`) cover **ingestion**
commits; they are documented in [spark-etl.md](spark-etl.md) but not imported into
`hive.ops` in slice 5 (Spark ETL scope only).