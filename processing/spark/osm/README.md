# OSM Spark jobs

Planned jobs (Phase 4):

1. **bronze-to-silver** — `bronze_to_silver.py`: validate envelope v1; dedupe by `(source, source_event_id)`; quarantine invalid rows; write Parquet Silver + `spark-etl-run` manifest; processing checkpoint so retries do not overwrite committed Silver (`make spark-osm-bronze-to-silver`).
2. **silver-to-gold** — aggregations and query-oriented datasets (later slices).

Job run metadata: `src/contracts/spark-etl-run/v1`.

**Slice 2 dry-run:** `bronze_read_dry_run.py` — `make spark-bronze-dry-run`.