# Benchmarking and replay (Phase 3)

Pravaha separates **live** source ingestion from **accelerated replay** used for
throughput benchmarks. Never report replay events/sec as the planet’s natural rate.

## Concepts

| Term | Meaning |
|------|---------|
| `replay_run_id` | Isolates Kafka topics, consumer groups, and HDFS paths (ADR 0013) |
| Benchmark manifest | `src/contracts/benchmark-run/v1` — documents a run’s topics and dataset ref |
| Live topics | `pravaha.osm.raw.replication`, `pravaha.osm.normalized.events`, … |

## Resolve names for a run

```bash
make replay-print-topics RUN_ID=dev-smoke-1
```

## Plans and ADRs

- [phase-3-plan.md](phase-3-plan.md) — delivery slices
- [ADR 0013](../architecture/adr/0013-replay-namespace-isolation.md) — naming rules

## Replay runner (slice 2)

`replay-runner` reads a [replay dataset manifest](../../src/contracts/replay-dataset/v1/manifest.go)
and publishes units to `pravaha.replay.<run_id>.osm.raw.replication` at
`PRAVAHA_REPLAY_MESSAGES_PER_SECOND` × `PRAVAHA_REPLAY_SPEED_MULTIPLIER`.

Default dev dataset: `benchmarks/datasets/osm/dev-smoke-1/`.

GitHub dev dataset (Phase 7): `benchmarks/datasets/github/dev-smoke-1/` (`source: github` in the manifest).

## Replay profile (slice 3)

| Env | Live (default) | Replay workers |
|-----|----------------|----------------|
| `PRAVAHA_INGESTION_MODE` | `live` | `replay` (compose profile `replay`) |
| `PRAVAHA_REPLAY_RUN_ID` | optional | required; matches dataset + runner |
| Kafka topics | `pravaha.osm.*` | `pravaha.replay.<run_id>.osm.*` |
| Consumer groups | `pravaha-osm-*` | `…-replay-<run_id>` |
| HDFS prefix | `pravaha/normalized/…` | `pravaha/replay/run_id=<run_id>/…` |

Start replay normalizer + HDFS sink alongside the dev stack:

```bash
make dev-up-replay
```

Hosts: OSM normalizer replay **18093**, OSM sink replay **18086**; GitHub normalizer replay **18097**,
GitHub sink replay **18098** (override via `.env`).

Normalized events include `replay_run_id` in the envelope when the normalizer runs in replay mode.

Compare OSM vs GitHub replay for the same `run_id`:

```bash
make benchmark-replay-compare RUN_ID=dev-smoke-1
```

## Metrics and Prometheus (slice 4)

Pipeline counters/gauges expose static labels:

- `source` — `osm` or `github` on ingest workers (Phase 7; see [observability-ingestion.md](observability-ingestion.md))
- `ingestion_mode` — `live` or `replay`
- `replay_run_id` — set for replay workers and `replay-runner` (omitted for live)

Example after `make replay-chain-smoke`:

```bash
curl -s http://localhost:18093/metrics | grep ingestion_mode
curl -s http://localhost:18083/metrics | grep ingestion_mode
```

PromQL (rate over replay only):

```promql
sum(rate(pravaha_osm_normalizer_events_published_total{ingestion_mode="replay"}[5m]))
```

Compare live vs replay throughput:

```promql
sum by (ingestion_mode) (rate(pravaha_osm_normalizer_events_published_total[5m]))
sum by (ingestion_mode) (rate(pravaha_osm_hdfs_sink_records_committed_total[5m]))
```

Replay runner publish rate (always `ingestion_mode="replay"`):

```promql
sum by (replay_run_id) (rate(pravaha_replay_runner_messages_published_total[5m]))
```

In Grafana (http://localhost:13000), use the same expressions on the Prometheus datasource.

## Benchmark reports (slice 5)

`make benchmark-replay-dry-run` runs the replay chain (unless `BENCHMARK_SKIP_RUN=true`), writes
`benchmarks/runs/<run_id>.manifest.json`, and collects replay-scoped metrics into
`benchmarks/reports/<run_id>-<timestamp>.json`.

Report-only:

```bash
make benchmark-replay-report RUN_ID=dev-smoke-1 REPORT_OUT=benchmarks/reports/dev-smoke-1.json
```

## Scenarios (slice 6)

| Scenario | Command | Isolated `run_id` |
|----------|---------|-------------------|
| Baseline | `make benchmark-scenario SCENARIO=baseline` | `scenario-baseline` |
| Burst | `make benchmark-scenario SCENARIO=burst` | `scenario-burst` |
| Recovery | `make benchmark-scenario SCENARIO=recovery` | `scenario-recovery` |

Definitions: `benchmarks/scenarios/`. All three: `make benchmark-scenarios`.

`osm-hdfs-sink-replay` uses `PRAVAHA_OSM_HDFS_SINK_REPLAY_BATCH_MAX_RECORDS=1` so single-unit
datasets commit without filling a 1000-record batch (live sink unchanged).

Exit checklist: [phase-3-exit-criteria.md](phase-3-exit-criteria.md).