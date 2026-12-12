# Phase 4 delivery plan

Goal: distributed Spark ETL on **committed Bronze** inputs with Silver/Gold outputs,
manifests, and reconciliation (`PROJECT_CONTEXT.md` Phase 4).

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0014, lake path helpers, `spark-etl-run` manifest v1, `processing/spark/` skeleton | `go test ./src/internal/lakepaths/... ./src/contracts/spark-etl-run/v1/...` |
| **2** | Dev Spark runtime profile (Compose), read Bronze NDJSON locally | Documented job dry-run on dev volume |
| **3** | OSM bronze→silver job (schema validate, quarantine, deterministic paths) | Silver files + ETL manifest; counts reconcile |
| **4** | Curated processing checkpoint + idempotent retry | Re-run does not double-publish committed Silver |
| **5** | OSM silver→gold (first query-oriented dataset) | Gold schema doc + sample query path |
| **6** | Spark metrics / data-quality report hook | Report artifact alongside ETL manifest |
| **7** | Compaction / small-file notes + optional job stub | ADR or doc; not required for minimal exit |
| **8** | Phase 4 exit criteria + README **Complete** | [PROJECT_CONTEXT.md](../../PROJECT_CONTEXT.md) Phase 4 checklist |

## Scope notes

- **Bronze** aliases Phase 2 `pravaha/normalized/osm/…` landing (ingestion-owned).
- **Spark** does not replace Go normalizer or hdfs-sink in Phase 4.
- Ingestion replay namespaces (ADR 0013) may mirror Silver/Gold under the same prefix for benchmarks.

## Slice 1 verification

```bash
go test -race -count=1 ./src/internal/lakepaths/... ./src/contracts/spark-etl-run/v1/...
make spark-etl-print-paths
make spark-etl-print-paths PATH_PREFIX=pravaha/replay/run_id=dev-smoke-1
```

Read [ADR 0014](../architecture/adr/0014-bronze-silver-gold-layout.md).

## Slice 2 verification

Bronze data must exist on the `hdfs-data` volume (e.g. after `make replay-chain-smoke` or live sink).

```bash
make dev-up-spark
make spark-bronze-dry-run
make spark-bronze-dry-run PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Expect `bronze_record_count` greater than zero. See [spark-etl.md](spark-etl.md).

## Slice 3 verification

Pick an `ingest_date` that exists on the volume (from sink manifests or bronze paths).

```bash
make dev-up-spark
make spark-osm-bronze-to-silver INGEST_DATE=2026-12-12 RUN_ID=slice3-smoke-1
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-slice3-1
```

Expect `accepted` plus `rejected_duplicates` plus `quarantined` to equal `input_records`, Silver Parquet
under `silver/osm/normalized_events/`, and manifest under `metadata/manifests/spark-etl/osm-bronze-to-silver/`.

## Slice 4 verification

```bash
go test -race -count=1 ./src/internal/lakepaths/... ./src/contracts/spark-etl-checkpoint/v1/...
PYTHONPATH=processing/spark python3 -m unittest common.test_checkpoint -v
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-a
make spark-osm-bronze-to-silver PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=slice4-b
```

The second run must print `idempotent_skip=true` and `silver_write=skipped`. Silver
`part-*.parquet` mtime must not change. Checkpoint:
`<prefix>/metadata/checkpoints/spark-etl/osm-bronze-to-silver.checkpoint.json`.

## Slice 5 verification

Silver `normalized_events` must already exist for the ingest date (slice 3/4).

```bash
make spark-osm-silver-to-gold PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-gold-1
make spark-osm-silver-to-gold PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-gold-2
make spark-osm-gold-query PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12
```

Second job run prints `idempotent_skip=true`. Query prints `gold_query_rows` greater than zero.
Schema: [osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md).

## Slice 6 verification

```bash
go test -race -count=1 ./src/internal/lakepaths/... ./src/contracts/spark-etl-dq-report/v1/...
PYTHONPATH=processing/spark python3 -m unittest common.test_dq_report -v
make spark-osm-silver-to-gold PATH_PREFIX=pravaha/replay/run_id=scenario-baseline INGEST_DATE=2026-12-12 RUN_ID=replay-dq-1
```

Expect `spark_etl_dq_report=.../replay-dq-1.dq.json` and `quality.passed=true` in that file
(alongside the ETL manifest). A skip run still writes a report with `idempotent_skip=true`.

## Slice 7 verification

```bash
PYTHONPATH=processing/spark python3 -m unittest common.test_compact_inventory -v
make spark-osm-compact-inventory PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Expect `file_count` greater than zero for replay Silver/Gold. Read [ADR 0016](../architecture/adr/0016-compaction-small-files.md).
`make spark-osm-compact-inventory` with compact rewrite is **not** required for Phase 4 exit.

## Slice 8 verification

Exit checklist: [phase-4-exit-criteria.md](phase-4-exit-criteria.md). When signed off, set README
Phase 4 to **Complete**.

```bash
go test -race -count=1 ./src/internal/lakepaths/... \
  ./src/contracts/spark-etl-run/v1/... \
  ./src/contracts/spark-etl-checkpoint/v1/... \
  ./src/contracts/spark-etl-dq-report/v1/...
PYTHONPATH=processing/spark python3 -m unittest common.test_checkpoint common.test_dq_report common.test_compact_inventory -v
make spark-osm-compact-inventory PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
```

Confirm [README.md](../../README.md) Phase 4 is **Complete**.