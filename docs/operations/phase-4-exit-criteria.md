# Phase 4 exit criteria

Maps `PROJECT_CONTEXT.md` Phase 4 deliverables to this repository. Sign off when each
row is satisfied in **dev Spark local mode** on genuine Bronze (live sink or replay
namespace). Hive/Presto table registration is Phase 6.

| Criterion | Evidence in Pravaha |
|-----------|---------------------|
| Bronze / Silver / Gold layout | [ADR 0014](../architecture/adr/0014-bronze-silver-gold-layout.md); `src/internal/lakepaths` |
| Spark reads committed Bronze, writes Silver/Gold | `make spark-osm-bronze-to-silver`, `make spark-osm-silver-to-gold` ([spark-etl.md](spark-etl.md)) |
| ETL contract (range, versions, paths, counts, status) | `src/contracts/spark-etl-run/v1`; run `*.manifest.json` |
| Schema validation, quarantine, dedup | Envelope v1 checks + `quarantine/silver/…`; duplicates in `counts.rejected` |
| Query-oriented Gold + schema | Gold `event_counts`; [osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md); `make spark-osm-gold-query` |
| Safe publish / retry without double-publish | [ADR 0015](../architecture/adr/0015-curated-processing-checkpoint.md); `idempotent_skip=true` |
| Incremental by committed input range | Checkpoint `batch_ids` per `ingest_date`; new batches → new `part-NNNN` |
| Spark metrics / DQ report (not Kafka rates) | `src/contracts/spark-etl-dq-report/v1`; `*.dq.json` (`spark_throughput_records_per_sec`, `duration_ms`) |
| Duplicate / malformed behavior visible | Quarantine files + DQ `duplicate_rate` / `quarantine_rate` / `count_reconcile` |
| File sizes / partitioning measured | `make spark-osm-compact-inventory`; [ADR 0016](../architecture/adr/0016-compaction-small-files.md) |
| Reproducible ETL on genuine data | Replay prefix `pravaha/replay/run_id=scenario-baseline` (or live `pravaha/`) |

## Extract / Transform / Load / Reconcile (dev)

On committed Bronze for one `ingest_date`:

1. **Extract:** Spark reads `normalized/osm/ingest_date=…/batch-*.ndjson`.
2. **Transform:** envelope v1 validate, quarantine invalid, dedupe `(source, source_event_id)`.
3. **Load:** Silver Parquet + Gold `event_counts`; staging then promote; no in-place overwrite.
4. **Reconcile:** `accepted + rejected + quarantined = input_records` (Silver); Gold `accepted = input` Silver rows; DQ `quality.passed`.

Spark `duration_ms` is **HDFS Bronze → curated** job time. Do not mix it with Kafka ingest
rates ([benchmarking.md](benchmarking.md)).

## Documented later (not Phase 4 exit)

| Item | Owner / phase |
|------|----------------|
| OSM XML node/way/relation parse and reference validation | Go `osm-normalizer` (Phase 2); not re-done in Spark |
| Regional / tag-level OSM feature Gold datasets | Later Spark jobs |
| Compact **rewrite** (`--apply`) | ADR 0016 stub only |
| Hive Metastore + Presto/Trino SQL | [phase-6-exit-criteria.md](phase-6-exit-criteria.md) |
| Cadence Spark job workflows | Phase 5 |
| Multi-executor distributed Spark profile | `compose.distributed` / later |

## Sign-off command

Bronze (replay or live) must already exist on `hdfs-data`.

```bash
go test -race -count=1 ./src/internal/lakepaths/... \
  ./src/contracts/spark-etl-run/v1/... \
  ./src/contracts/spark-etl-checkpoint/v1/... \
  ./src/contracts/spark-etl-dq-report/v1/...
PYTHONPATH=processing/spark python3 -m unittest common.test_checkpoint common.test_dq_report common.test_compact_inventory -v
make spark-etl-print-paths
make spark-bronze-dry-run PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=phase4-exit-a
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=phase4-exit-b
make spark-osm-silver-to-gold PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=phase4-exit-gold
make spark-osm-gold-query PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12
make spark-osm-compact-inventory PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Expect: dry-run `bronze_record_count` > 0; second bronze→silver `idempotent_skip=true`;
gold query `gold_query_rows` > 0; DQ `quality.passed`; inventory `file_count` > 0.

When that holds, mark Phase 4 **Complete** in [README.md](../../README.md).
