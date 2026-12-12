# Phase 6 exit criteria

Maps `PROJECT_CONTEXT.md` Phase 6 deliverables to this repository. Sign off when each
row is satisfied in **dev Compose** with the optional `query` profile
(`make dev-up-query`). Trino is **not** on the ingestion path.

| Criterion | Evidence in Pravaha |
|-----------|---------------------|
| Hive Metastore integration | Postgres + Hive Metastore 4.0.1 + Thrift; [ADR 0024](../architecture/adr/0024-trino-hive-metastore.md); `compose.query.yaml` |
| Presto-compatible query engine | **Trino** 484 (`trinodb/trino:484`); catalog `hive`; documented in ADR 0024 and [query.md](query.md) |
| Table definitions for OSM datasets | `hive.gold.osm_event_counts`, `hive.silver.osm_normalized_events`; schemas [osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md), [osm-silver-normalized-events.md](../architecture/schemas/osm-silver-normalized-events.md); `make query-register-*` |
| Query examples and explain plans | `deployments/docker/queries/trino/*.sql`; [query-examples.md](query-examples.md); `make query-examples`, `make query-explain-examples` |
| Freshness / lineage metadata | Spark ETL manifests + ADR 0015 checkpoints → `hive.ops.*`; [query-freshness-lineage.md](query-freshness-lineage.md) |

## Exit criteria (`PROJECT_CONTEXT.md`)

| Requirement | How Pravaha meets it (dev) |
|-------------|----------------------------|
| Queries return results from HDFS-backed curated tables | Parquet on `hdfs-data`; Trino reads via registered Hive external tables (`PATH_PREFIX` replay or live) |
| Table schema and partition definitions are reproducible | `make query-register-gold-event-counts`, `query-register-silver-normalized-events`, `query-register-etl-lineage`; `_query_roots/` layout in ADR 0024 |
| Query performance and freshness are documented | Partition pruning in `EXPLAIN` ([query-examples.md](query-examples.md)); manifest/checkpoint freshness ([query-freshness-lineage.md](query-freshness-lineage.md)) — local single-node coordinator, not production SLAs |

## Example queries (`PROJECT_CONTEXT.md`) — scope

| Example (spec) | Phase 6 dev |
|----------------|-------------|
| Count mapped objects by type and region | **Partial:** Gold/Silver counts by `entity_type` / `operation` (`01`/`02` SQL); region dimension not in current Gold |
| Count features by OSM tags/categories | **Partial:** `04_silver_amenity_tag.sql` when payload carries tags |
| Recently modified objects in retained window | Silver `ingested_at` / `event_time` columns; no dedicated “retention window” Gold |
| Compare counts across snapshot versions | **Deferred:** no snapshot-version Gold dataset |
| Event ingestion rates by source and time | **Deferred for SQL:** Kafka/Prometheus ingest rates; Spark `*.dq.json` is job throughput, surfaced via ops tables indirectly |

Tag/region/snapshot-version Gold and GitHub datasets are explicitly **out of Phase 6 exit**
([phase-6-plan.md](phase-6-plan.md) scope notes).

## Documented later (not Phase 6 exit)

| Item | Owner / phase |
|------|----------------|
| Trino worker pool / HA | Production hardening |
| Iceberg / real HDFS `hdfs://` catalog locations | ADR 0024 revisit |
| HiveServer2 | Out of scope (Thrift metastore + Trino only) |
| Text-to-SQL / AI query (Phase 8) | Optional future |
| Example queries needing unreleased Gold dimensions | Later Spark Gold jobs |

## Sign-off command

Query profile up; replay baseline Silver/Gold on `hdfs-data` (or run Spark ETL first).

```bash
make dev-up-query
PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-show-catalogs
make query-register-gold-event-counts PATH_PREFIX=$PATH_PREFIX
make query-register-silver-normalized-events PATH_PREFIX=$PATH_PREFIX
make query-register-etl-lineage PATH_PREFIX=$PATH_PREFIX
make query-gold-event-counts INGEST_DATE=2026-12-12
make query-silver-partitions
make query-silver-normalized-events INGEST_DATE=2026-12-12
make query-examples INGEST_DATE=2026-12-12
make query-explain-examples INGEST_DATE=2026-12-12
make query-etl-freshness INGEST_DATE=2026-12-12
```

Expect: catalog `hive`; non-empty Gold/Silver samples; six example SQL files succeed;
`EXPLAIN` shows `ingest_date` partition keys; ops freshness rows for Silver and Gold.
Trino UI: https://localhost:18091/ui/ ([query.md](query.md)).

When that holds, mark Phase 6 **Complete** in [README.md](../../README.md).