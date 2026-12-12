# Trino query examples (Phase 6 slice 4)

SQL over registered **Gold** and **Silver** only. These do not use
region/tag/snapshot Gold (not in Phase 6 scope).

Prerequisites:

```bash
make dev-up-query
make query-register-gold-event-counts \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-register-silver-normalized-events \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-register-etl-lineage \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Replace `__INGEST_DATE__` / `INGEST_DATE` (default `2026-12-12`) with a
partition you have on disk.

## SQL files

Under `deployments/docker/queries/trino/`:

| File | Answers |
|------|---------|
| `01_gold_counts_by_type.sql` | Gold `event_count` by `entity_type` / `operation` (sums parts). |
| `02_silver_counts_by_type.sql` | Silver envelope row counts for the same grain. |
| `03_silver_vs_gold_totals.sql` | One-row compare: Silver `COUNT(*)` vs Gold `SUM(event_count)`. |
| `04_silver_amenity_tag.sql` | Silver rows with `payload.tags.amenity` (fixture-dependent). |
| `05_etl_freshness_by_dataset.sql` | Latest manifest `finished_at` per output dataset (needs `query-register-etl-lineage`). |
| `06_etl_checkpoint_committed_at.sql` | Latest checkpoint `committed_at` per job/dataset. |

Spark has a similar Gold sample under
`processing/spark/osm/queries/event_counts.sql` (temp view name differs).

## Run

```bash
make query-examples INGEST_DATE=2026-12-12
make query-explain-examples INGEST_DATE=2026-12-12
```

Single file:

```bash
INGEST_DATE=2026-12-12 \
  bash deployments/docker/scripts/query-sql-file.sh trino/01_gold_counts_by_type.sql
INGEST_DATE=2026-12-12 \
  bash deployments/docker/scripts/query-sql-file.sh trino/01_gold_counts_by_type.sql --explain
```

## What to expect in `EXPLAIN`

After registration, plans for `WHERE ingest_date = '…'` queries should show:

- **Partition pruning** on `ingest_date` (Hive layout under `_query_roots/`).
- **Scan** of Parquet from `file://` paths (local Hadoop FS on `/storage/datalake`).
- **Aggregate** (`Aggregate` / partial aggregation) on grouped Gold/Silver queries.

Example (abbreviated) for `01_gold_counts_by_type.sql`:

```text
Fragment 0 [SINGLE]
    Output[...]
    └── Aggregate(...)
        └── ScanFilter[table = hive.gold.osm_event_counts, ...]
```

`03_silver_vs_gold_totals.sql` uses scalar subqueries; expect two scans (Silver + Gold)
and no join. Silver row count and Gold `event_count` sum may differ when multiple
Gold parts exist — see [osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md).

Region / replay-tag / snapshot-version analytics are **out of scope** until matching
Gold datasets exist.