# Phase 7 delivery plan

Goal: onboard **GitHub public events** as a second source on the shared platform
(`PROJECT_CONTEXT.md` Phase 7). Prove the pipeline is not OSM-specific while
**OSM and GitHub run concurrently** with separate checkpoints and metrics.

**Chosen public feed (slice 1):** [GitHub Archive](https://www.gharchive.org/) hourly
JSON (`.json.gz`) — genuine, discrete events, stable `id` field. Terms and coverage
limits are documented in the slice 1 ADR; do not treat GH Archive as full GitHub activity.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0025 (GitHub Archive feed + topics); `pravaha.github.raw.*` / `pravaha.github.normalized.*` in `kafkatopics` + `init-topics.sh` | **Done** — topics after `make dev-up`; [ADR 0025](../architecture/adr/0025-github-archive-topics.md) |
| **2** | GitHub connector skeleton (`src/connectors/github`): config, health, metrics; worker off by default | **Done** — `make build-github`; http://localhost:18094/readyz |
| **3** | Hourly archive discovery + fetch + **source checkpoint** (time window / path; not OSM sequence) | **Done** — [ADR 0026](../architecture/adr/0026-github-source-checkpoint.md); `go test ./src/connectors/github/...` |
| **4** | Raw Kafka publish (opaque or NDJSON lines per design in ADR) | **Done** — [ADR 0027](../architecture/adr/0027-github-raw-kafka-publish.md); `pravaha.github.raw.events` |
| **5** | GitHub event schema contract + **github-normalizer** skeleton (consume raw, no parse) | **Done** — [ADR 0028](../architecture/adr/0028-github-normalized-topic.md); `make build-github-normalizer` |
| **6** | Parse GH Archive JSON → envelope v1 (`source=github`); **parser checkpoint**; dedup identity | **Done** — [ADR 0029](../architecture/adr/0029-github-parser-checkpoint.md); unit tests |
| **7** | **github-hdfs-sink**: raw + normalized lake paths under `pravaha/…/github/…`, manifests, sink checkpoint | **Done** — [ADR 0030](../architecture/adr/0030-github-hdfs-landing.md); `make build-github-hdfs-sink` |
| **8** | GitHub replay/benchmark (isolated namespace per ADR 0013); comparative report vs OSM | **Done** — [ADR 0031](../architecture/adr/0031-github-replay-benchmark.md); `make benchmark-github-replay-dry-run` |
| **9** | Grafana/dashboards: **source** label on ingest metrics; concurrent OSM+GitHub dev smoke | **Done** — [ADR 0032](../architecture/adr/0032-ingestion-source-metrics.md); `make dev-smoke-dual-source` |
| **10** | Phase 7 exit + README **Complete** | **Done** — [phase-7-exit-criteria.md](phase-7-exit-criteria.md) |

## Scope notes

- Reuse **envelope v1** (`src/contracts/event-envelope/v1`); GitHub-specific fields stay
  in `payload` / `extensions` — do not force OSM `entity_type` / `operation` semantics.
- **Do not** reuse OSM replication checkpoint files or Cadence workflows for GitHub cursors.
- Spark Silver/Gold for GitHub is **not** required for Phase 7 exit unless we add a thin
  contract path only; curated processing can follow in a later phase.
- GitHub replay uses `pravaha/replay/run_id=…` and/or `pravaha.replay.<run_id>.github.*`
  topics per [ADR 0013](../architecture/adr/0013-replay-namespace-isolation.md).
- Keep connector-specific logic in `src/connectors/github` and `src/processors/github-normalizer`;
  extend shared libs (`kafkatopics`, `lakepaths`, metrics patterns) without OSM conditionals in core.

## Slice 1 verification

```bash
make sync-env
make test
make dev-up
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep github
```

Expect `pravaha.github.raw.events` and `pravaha.github.normalized.events` (exact names per ADR 0025).

## Slice 2 verification

```bash
make sync-env
make build-github
go test ./src/connectors/github/...
make dev-up
curl -s http://localhost:18094/readyz
curl -s http://localhost:18094/metrics | grep pravaha_github_worker_enabled
```

With `PRAVAHA_GITHUB_WORKER_ENABLED=false` (default), `/readyz` passes when Kafka is reachable.
Enabling the worker without `PRAVAHA_GITHUB_CHECKPOINT_PATH` makes `/readyz` fail.

## Slice 3 verification

```bash
make sync-env
go test -race -count=1 ./src/connectors/github/...
```

With `PRAVAHA_GITHUB_WORKER_ENABLED=true` (and archive base URL), metrics increase:
`pravaha_github_archive_fetch_total`, `pravaha_github_archive_last_completed_unix`.
No Kafka produce until slice 4.

## Slice 4 verification

```bash
make sync-env
go test -count=1 ./src/connectors/github/...
# optional with dev Kafka (`make dev-up`):
PRAVAHA_KAFKA_BROKERS=localhost:9092 go test -tags=integration -count=1 ./src/connectors/github/internal/rawpublish/...
```

With worker enabled, `pravaha_github_kafka_events_published_total` increases; consume
`pravaha.github.raw.events` in Kafbat UI (`localhost:18081`).

## Slice 5 verification

```bash
make sync-env
make build-github-normalizer
go test ./src/processors/github-normalizer/... ./src/contracts/github-event/...
make dev-up
curl -s http://localhost:18095/readyz
curl -s http://localhost:18095/metrics | grep pravaha_github_normalizer
```

With `PRAVAHA_GITHUB_NORMALIZER_WORKER_ENABLED=true`, recreate `github-normalizer`;
`pravaha_github_normalizer_raw_messages_total` increases when the raw topic receives data.

## Slice 6 verification

```bash
make sync-env
go test -race -count=1 ./src/processors/github-normalizer/... ./src/contracts/github-event/...
```

With connector + normalizer workers enabled:

```bash
curl -s http://localhost:18095/metrics | grep pravaha_github_normalizer_events_published
# Kafbat: messages on pravaha.github.normalized.events
```

## Slice 7 verification

```bash
make sync-env
make build-github-hdfs-sink
go test ./src/sinks/github-hdfs/...
make dev-up
curl -s http://localhost:18096/readyz
```

With `PRAVAHA_GITHUB_HDFS_SINK_WORKER_ENABLED=true` and data on both GitHub topics, files appear under
`/hdfs/pravaha/normalized/github/` and `/hdfs/pravaha/raw/github/events/` (host: inspect `hdfs-data` volume).

## Slice 8 verification

```bash
go test -race -count=1 ./src/internal/replay/... ./src/processors/github-normalizer/internal/config/... ./src/sinks/github-hdfs/internal/config/...
make replay-print-topics RUN_ID=dev-smoke-1 SOURCE=github
make dev-up-replay
make replay-github-chain-smoke
BENCHMARK_SKIP_RUN=true make benchmark-github-replay-dry-run RUN_ID=dev-smoke-1
BENCHMARK_SKIP_RUN=true make benchmark-replay-dry-run RUN_ID=dev-smoke-1
make benchmark-replay-compare RUN_ID=dev-smoke-1
```

Expect `pravaha.replay.dev-smoke-1.github.*` topics, replay labels on GitHub worker metrics
(ports **18097** / **18098**), and `benchmarks/reports/compare-dev-smoke-1.json` with both sources.

## Slice 9 verification

```bash
make sync-env
go test ./src/internal/metrics/...
make dev-smoke-dual-source
```

Grafana: http://localhost:13000 → folder **Pravaha** → **Pravaha ingestion by source**.
See [observability-ingestion.md](observability-ingestion.md).

## Slice 10 verification

```bash
make test
make dev-smoke-dual-source
```

Confirm [phase-7-exit-criteria.md](phase-7-exit-criteria.md) sign-off; README Phase 7 row is **Complete**.

## Dependencies

- Phase 1–3 patterns: raw topic → normalizer → HDFS sink → replay isolation.
- Phase 6 query layer is optional for exit; no GitHub Trino tables in Phase 7 unless a slice is added later.

Phase 7 delivery complete. Optional: [PROJECT_CONTEXT.md](../../PROJECT_CONTEXT.md) Phase 8 (AI query interface).