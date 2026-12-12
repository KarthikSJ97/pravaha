# OSM Spark jobs

Planned jobs (Phase 4):

1. **bronze-to-silver** — read committed envelope NDJSON batches; validate schema v1; dedupe by `source_event_id`; write Parquet Silver.
2. **silver-to-gold** — aggregations and query-oriented datasets (later slices).

Job run metadata: `src/contracts/spark-etl-run/v1`.

**Slice 2 dry-run:** `bronze_read_dry_run.py` — `make spark-bronze-dry-run`.