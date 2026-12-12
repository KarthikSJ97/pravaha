# Phase 3 delivery plan

Goal: genuine-data **replay** and **throughput benchmarks** with isolation from live
ingestion (`PROJECT_CONTEXT.md` §Phase 3). Accelerated replay rates are reported
separately from live source rates.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0013, `replay_run_id` naming, topic/HDFS namespace helpers, benchmark-run manifest v1 | `go test ./src/internal/replay/...`; ADR accepted |
| **2** | `replay-runner` skeleton (read dataset → replay Kafka topic, rate / speed multiplier) | Runner metrics; messages on isolated topic in dev |
| **3** | Replay profile env / compose overrides (consumer groups, checkpoints, HDFS prefix) | Doc procedure; no collision with live `pravaha.osm.*` |
| **4** | Live vs replay metric labels / dashboards (ingestion mode dimension) | Prometheus queries distinguish modes |
| **5** | Repeatable benchmark scripts + report template under `benchmarks/` | One documented dry-run produces a report file |
| **6** | Baseline / burst / recovery scenarios + Phase 3 exit criteria | README Phase 3 **Complete** |

See [benchmarking.md](benchmarking.md) (overview).

## Scope notes

- **Isolation:** replay must not mutate live topics, checkpoints, or HDFS paths.
- **Genuine data:** primary benchmark uses real OSM payloads (recorded or live feed capture).
- **Envelope:** optional `replay_run_id` on normalized events (contract v1).

## Slice 1 verification

```bash
go test -race -count=1 ./src/internal/replay/... ./src/contracts/benchmark-run/v1/...
```

Confirm run ID validation and topic names:

```bash
make replay-print-topics RUN_ID=dev-smoke-1
```

See [ADR 0013](../architecture/adr/0013-replay-namespace-isolation.md).

## Slice 2 verification

```bash
make sync-env
make test
go test -race -count=1 ./src/replay-runner/... ./src/contracts/replay-dataset/v1/...
make build-replay-runner
```

Smoke publish to isolated topic (worker on briefly):

```bash
# in .env: PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=true, matching REPLAY_RUN_ID + dataset path
docker compose -f deployments/docker/compose.yaml up -d --build replay-runner
curl -s http://localhost:18085/metrics | grep pravaha_replay_runner_messages
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep pravaha.replay
```

Or `make replay-smoke` (sets worker enabled for the container recreate).

Dataset sample: `benchmarks/datasets/osm/dev-smoke-1/`.

## Slice 3 verification

```bash
make sync-env
go test -race -count=1 ./src/processors/osm-normalizer/internal/config/... \
  ./src/sinks/osm-hdfs/internal/config/... ./src/internal/replay/...
```

Replay workers use `PRAVAHA_INGESTION_MODE=replay` (compose profile `replay`, not on live services).
Set `PRAVAHA_REPLAY_RUN_ID=dev-smoke-1` and matching dataset path in `.env`.

```bash
make dev-up-replay
make replay-chain-smoke
```

Or step by step: `make replay-smoke` after `dev-up-replay` (do not paste markdown comment lines into zsh).

Confirm isolation:

```bash
make replay-print-topics RUN_ID=dev-smoke-1
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list | grep replay
curl -s http://localhost:18093/metrics | grep pravaha_osm_normalizer_events_published
curl -s http://localhost:18086/metrics | grep pravaha_osm_hdfs_sink_batches_committed
docker compose -f deployments/docker/compose.yaml exec osm-hdfs-sink-replay \
  ls -la /hdfs/pravaha/replay/run_id=dev-smoke-1/ 2>/dev/null || true
```

Live `osm-normalizer` / `osm-hdfs-sink` must keep consuming `pravaha.osm.*` with unchanged checkpoint paths under `/var/lib/pravaha` and `/hdfs/pravaha/` (no `replay/` segment).

## Slice 4 verification

```bash
go test -race -count=1 ./src/internal/metrics/...
make dev-up-replay
curl -s http://localhost:18083/metrics | grep -E 'ingestion_mode="live"'
curl -s http://localhost:18093/metrics | grep -E 'ingestion_mode="replay",replay_run_id='
curl -s http://localhost:18085/metrics | grep -E 'ingestion_mode="replay"'
```

In Prometheus (http://localhost:9090), confirm `pravaha_osm_normalizer_events_published_total`
has both `ingestion_mode="live"` and `ingestion_mode="replay"` series when live and replay
workers have processed data. See [benchmarking.md](benchmarking.md) for PromQL examples.

## Slice 5 verification

```bash
go test -race -count=1 ./src/contracts/benchmark-report/v1/... ./src/internal/promtext/...
BENCHMARK_SKIP_RUN=true make benchmark-replay-dry-run
```

With the dev stack and replay workers up (after a successful `make replay-chain-smoke`):

```bash
make benchmark-replay-dry-run RUN_ID=dev-smoke-1
ls -la benchmarks/runs/dev-smoke-1.manifest.json benchmarks/reports/
```

Expect `reconciliation.pipeline_complete: true` in the report when runner, normalizer-replay,
and hdfs-sink-replay have counters greater than zero. Template: `benchmarks/templates/replay-benchmark-report.v1.example.json`.

## Slice 6 verification

```bash
go test -race -count=1 ./src/contracts/benchmark-scenario/v1/...
make benchmark-scenario SCENARIO=baseline
```

Optional full profile sign-off:

```bash
make benchmark-scenarios
```

Check each report under `benchmarks/reports/scenario-*` for `scenario`, `replay_tuning`,
and `reconciliation.pipeline_complete`. Recovery reports should include `recovery.backlog_drained`.

Phase 3 exit checklist: [phase-3-exit-criteria.md](phase-3-exit-criteria.md). When signed off,
set README Phase 3 to **Complete**.