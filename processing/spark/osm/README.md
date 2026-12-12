# OSM Spark jobs

Planned jobs (Phase 4):

1. **bronze-to-silver** — `bronze_to_silver.py`: validate envelope v1; dedupe by `(source, source_event_id)`; quarantine invalid rows; write Parquet Silver + `spark-etl-run` manifest; processing checkpoint so retries do not overwrite committed Silver (`make spark-osm-bronze-to-silver`).
2. **silver-to-gold** — `silver_to_gold.py`: Gold `event_counts` by `(entity_type, operation)` (`make spark-osm-silver-to-gold`). Sample query: `make spark-osm-gold-query`. Schema: [osm-gold-event-counts.md](../../../docs/architecture/schemas/osm-gold-event-counts.md).
3. **compact-inventory** — `compact_inventory.py`: file-count / small-file inventory for Silver and Gold (`make spark-osm-compact-inventory`).
4. **compact-apply** — `compact_apply.py`: bounded rewrite of one Silver/Gold `ingest_date` to `part-compacted-0001.parquet` (`make spark-osm-compact-apply`). Originals stay (ADR 0016 / 0022).
5. **retain-delete** — `retain_delete.py`: dry-run (default) or bounded delete of original `part-NNNN` after compact (`make spark-osm-retain`).

Job run metadata: `src/contracts/spark-etl-run/v1`. Data-quality report (same `run_id`): `src/contracts/spark-etl-dq-report/v1`.

**Slice 2 dry-run:** `bronze_read_dry_run.py` — `make spark-bronze-dry-run`.