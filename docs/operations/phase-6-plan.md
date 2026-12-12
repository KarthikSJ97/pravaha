# Phase 6 delivery plan

Goal: make curated lake data queryable with SQL (`PROJECT_CONTEXT.md` Phase 6).
The query engine reads **Gold/Silver**; it is **not** on the ingestion path.
Spark still owns ETL. Cadence still owns lifecycle jobs.

Presto-compatible engine: **Trino** (documented in [ADR 0024](../architecture/adr/0024-trino-hive-metastore.md)). Do not use the names interchangeably.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0024, optional Compose profile `query` (Postgres + Hive Metastore + Trino) | Trino UI up; `SHOW CATALOGS` includes `hive` |
| **2** | Gold `osm_event_counts` external Hive table over existing Parquet | `SELECT` on replay (or live) Gold returns rows |
| **3** | Silver `osm_normalized_events` table + partition discovery | Query one `ingest_date` partition |
| **4** | Query examples + `EXPLAIN` for queries the current Gold/Silver can answer | SQL files + documented plans |
| **5** | Freshness / lineage from Spark ETL manifests and checkpoints | Documented (and a SQL-visible hook if cheap) |
| **6** | Phase 6 exit, README **Complete** | [PROJECT_CONTEXT.md](../../PROJECT_CONTEXT.md) Phase 6 checklist |

## Scope notes

- **Kafka** remains the event path. **Spark** still writes Silver/Gold.
- Dev lake is the `hdfs-data` volume (`file` / Trino `local://`), not the optional Hadoop namenode profile (that profile still does **not** share `hdfs-data`).
- First Gold dataset is `event_counts` ([osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md)). Tag/region/snapshot-version Gold is **not** required for Phase 6 exit.
- HiveServer2 is out of scope; Trino talks Thrift to the metastore.
- Profile is **opt-in** (`make dev-up-query`), same as Spark/Cadence.

## Slice 1 verification

```bash
make sync-env
make dev-up-query
curl -skI https://localhost:18091/ui/ | head -n 1
make query-show-catalogs
```

Expect HTTP 200 from Trino UI and catalogs including `hive`.
See [ADR 0024](../architecture/adr/0024-trino-hive-metastore.md) and [query.md](query.md).

## Slice 2 verification

After Gold Parquet exists (e.g. replay baseline):

```bash
make dev-up-query
make query-register-gold-event-counts \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-gold-event-counts INGEST_DATE=2026-12-12
```

Expect grouped `entity_type` / `operation` rows with non-zero `event_count`.

## Slice 3 verification

After Silver Parquet exists for an `ingest_date`:

```bash
make dev-up-query
make query-register-silver-normalized-events \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-silver-partitions
make query-silver-normalized-events INGEST_DATE=2026-12-12
```

Expect `query-silver-partitions` to list `2026-12-12` and the sample `SELECT`
to return envelope rows for that partition only.

## Slice 4 verification

With Gold and Silver registered (slices 2–3):

```bash
make query-examples INGEST_DATE=2026-12-12
make query-explain-examples INGEST_DATE=2026-12-12
```

All SQL files under `deployments/docker/queries/trino/` should complete (Gold/Silver
examples plus ops freshness queries when lineage is registered);
`EXPLAIN` output should show partitioned Parquet scans. See [query-examples.md](query-examples.md).

## Slice 5 verification

```bash
make dev-up-query
make query-register-etl-lineage \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-etl-freshness INGEST_DATE=2026-12-12
INGEST_DATE=2026-12-12 \
  bash deployments/docker/scripts/query-sql-file.sh trino/06_etl_checkpoint_committed_at.sql
```

Expect rows for `normalized_events` and `event_counts` freshness plus checkpoint
`committed_at` for `osm-bronze-to-silver` / `osm-silver-to-gold`.
See [query-freshness-lineage.md](query-freshness-lineage.md).

## Slice 6 verification

Phase 6 exit: [phase-6-exit-criteria.md](phase-6-exit-criteria.md). Run the **Sign-off command** there, then set README Phase 6 **Complete**.
