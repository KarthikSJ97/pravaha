# OSM Silver: `normalized_events`

Spark-validated envelope Parquet (Phase 4 slice 3). Hive table name
**`osm_normalized_events`** (`hive.silver.osm_normalized_events` in Compose).

## Path

```text
<prefix>/silver/osm/normalized_events/ingest_date=YYYY-MM-DD/part-<part_id>.parquet
```

Live example: `pravaha/silver/osm/normalized_events/ingest_date=2026-12-12/part-0001.parquet`  
Replay nests under the same prefix (ADR 0013).

Job: `processing/spark/osm/bronze_to_silver.py` (`make spark-osm-bronze-to-silver`).

## Grain

One row per accepted envelope after validation and within-batch dedup by
`(source, source_event_id)`. Partitioned by **`ingest_date`** (Hive directory
layout; not always a data column in Parquet).

Multiple `part-*.parquet` files may exist per `ingest_date` after incremental runs.

## Columns

Envelope v1 fields written by Spark ([event-envelope v1](../../../src/contracts/event-envelope/v1/envelope.schema.json)).
Optional source fields may be absent when null in a given file.

| Column | Type (Silver Parquet) | Description |
|--------|----------------------|-------------|
| `schema_version` | long | Envelope version (`1`). |
| `source` | string | Logical source (`osm`). |
| `source_event_id` | string | Dedup identity. |
| `source_cursor` | string | e.g. replication sequence. |
| `event_time` | string | Optional; may be missing in Parquet if unused. |
| `ingested_at` | string | Platform ingest time. |
| `entity_type` | string | OSM primitive. |
| `entity_id` | string | OSM object id. |
| `operation` | string | `create` / `modify` / `delete`. |
| `payload_format` | string | e.g. `osm-replication-xml`. |
| `payload` | struct | OSM-specific payload (shape per normalizer). |
| `replay_run_id` | string | Set for replay namespace runs. |
| `ingest_date` | string | Hive partition key (`YYYY-MM-DD`). |

Invalid bronze rows go to `quarantine/silver/osm/…`, not this dataset.

## Trino (Phase 6 slice 3)

```bash
make query-register-silver-normalized-events \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-silver-partitions
make query-silver-normalized-events INGEST_DATE=2026-12-12
```

Registration uses the same `_query_roots/` hard-link pattern as Gold ([query.md](../../operations/query.md)).