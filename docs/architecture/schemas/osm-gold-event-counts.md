# OSM Gold: `event_counts`

First query-oriented Gold dataset (Phase 4 slice 5). Aggregates committed Silver
`normalized_events` by OSM primitive type and operation.

## Path

```text
<prefix>/gold/osm/event_counts/ingest_date=YYYY-MM-DD/part-<part_id>.parquet
```

Live example: `pravaha/gold/osm/event_counts/ingest_date=2026-12-12/part-0001.parquet`  
Replay nests under the same prefix (ADR 0013).

Job: `processing/spark/osm/silver_to_gold.py` (`make spark-osm-silver-to-gold`).

## Grain

One row per `(ingest_date, source, entity_type, operation)` **within one Gold part**.
A Gold part covers the Silver `part-*.parquet` files listed in that run's processing
checkpoint. If Silver later grows, a new Gold part is appended; **sum `event_count`
across parts** for the partition total.

`distinct_entity_count` is distinct **within that Gold part only** — do not sum it
across parts.

## Columns

| Column | Type | Description |
|--------|------|-------------|
| `ingest_date` | string | Hive partition `YYYY-MM-DD` (Silver ingest date). |
| `source` | string | Logical source (`osm`). |
| `entity_type` | string | OSM primitive: `node`, `way`, `relation`, or `_unknown`. |
| `operation` | string | `create`, `modify`, `delete`, or `_unknown`. |
| `event_count` | long | Envelope rows in this group. Additive across Gold parts. |
| `distinct_entity_count` | long | Distinct `entity_id` in this group **in this part**. |
| `min_event_time` | string | Min source `event_time` in the group; null if Silver omitted the column. |
| `max_event_time` | string | Max source `event_time` in the group; null if Silver omitted the column. |
| `min_ingested_at` | string | Min platform `ingested_at`. |
| `max_ingested_at` | string | Max platform `ingested_at`. |

Null `entity_type` / `operation` on Silver are coalesced to `_unknown`.

## Sample query

File: [`processing/spark/osm/queries/event_counts.sql`](../../../processing/spark/osm/queries/event_counts.sql)
(Trino: `deployments/docker/queries/trino/01_gold_counts_by_type.sql`, [query-examples.md](../../operations/query-examples.md))

```sql
SELECT ingest_date, entity_type, operation, SUM(event_count) AS event_count
FROM osm_event_counts
GROUP BY ingest_date, entity_type, operation
ORDER BY ingest_date, event_count DESC;
```

```bash
make spark-osm-gold-query
make spark-osm-gold-query PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12
```

Trino (Phase 6 slice 2): register then query via Hive Metastore:

```bash
make query-register-gold-event-counts \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-gold-event-counts INGEST_DATE=2026-12-12
```

Table `hive.gold.osm_event_counts`; registered via
`make query-register-gold-event-counts` (symlink under `_query_roots/` on the
query profile mount).

Query glob: `/hdfs/<prefix>/gold/osm/event_counts/ingest_date=*/part-*.parquet`.
