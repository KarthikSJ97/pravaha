# OSM Spark jobs

Planned jobs (Phase 4):

1. **bronze-to-silver** — `bronze_to_silver.py`: validate envelope v1; dedupe by `(source, source_event_id)`; quarantine invalid rows; write Parquet Silver + `spark-etl-run` manifest; processing checkpoint so retries do not overwrite committed Silver (`make spark-osm-bronze-to-silver`).
2. **silver-to-gold** — `silver_to_gold.py`: Gold `event_counts` by `(entity_type, operation)` (`make spark-osm-silver-to-gold`). Sample query: `make spark-osm-gold-query`. Schema: [osm-gold-event-counts.md](../../../docs/architecture/schemas/osm-gold-event-counts.md).
3. **compact-inventory** — `compact_inventory.py`: file-count / small-file inventory for Silver and Gold (`make spark-osm-compact-inventory`). No rewrite (ADR 0016).

Job run metadata: `src/contracts/spark-etl-run/v1`. Data-quality report (same `run_id`): `src/contracts/spark-etl-dq-report/v1`.

**Slice 2 dry-run:** `bronze_read_dry_run.py` — `make spark-bronze-dry-run`.