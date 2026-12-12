# Phase 7 exit criteria

Maps `PROJECT_CONTEXT.md` Phase 7 deliverables to this repository. Sign off when each
row is satisfied in **dev Compose** (`make dev-up`). GitHub uses **GH Archive** hourly
JSON (ADR 0025); workers are off by default until enabled in `.env`.

| Criterion | Evidence in Pravaha |
|-----------|---------------------|
| GitHub public event connector | `src/connectors/github`; Compose `github-connector` :18094; [ADR 0026](../architecture/adr/0026-github-source-checkpoint.md), [0027](../architecture/adr/0027-github-raw-kafka-publish.md) |
| Source-specific checkpoint | Hourly archive cursor (not OSM sequence); `pravaha.github.raw.events` publish after checkpoint |
| GitHub event schema + normalization | `src/contracts/github-event/v1`; `github-normalizer` → envelope v1 `source=github`; [ADR 0028](../architecture/adr/0028-github-normalized-topic.md), [0029](../architecture/adr/0029-github-parser-checkpoint.md) |
| GitHub Kafka topics | `kafkatopics` + `init-topics.sh`; live + replay namespaces (ADRs 0025, 0013) |
| Raw + normalized HDFS datasets | `github-hdfs-sink`; `pravaha/raw/github/events/…`, `pravaha/normalized/github/…`; [ADR 0030](../architecture/adr/0030-github-hdfs-landing.md) |
| Source-specific replay benchmark | `benchmarks/datasets/github/`; `make replay-github-chain-smoke`, `benchmark-github-replay-dry-run`, `benchmark-replay-compare`; [ADR 0031](../architecture/adr/0031-github-replay-benchmark.md) |
| Shared dashboards with `source` labels | Prometheus `source=osm\|github`; Grafana **Pravaha ingestion by source**; [ADR 0032](../architecture/adr/0032-ingestion-source-metrics.md), [observability-ingestion.md](observability-ingestion.md) |

## Exit criteria (`PROJECT_CONTEXT.md`)

| Requirement | How Pravaha meets it (dev) |
|-------------|----------------------------|
| Reuses shared infrastructure without OSM-only coupling in core libs | Envelope v1, `kafkatopics`, `lakepaths`, `internal/replay`, `internal/hdfssink`; GitHub logic in `connectors/github`, `processors/github-normalizer`, `sinks/github-hdfs` |
| GitHub and OSM operate concurrently | Separate topics, checkpoints, consumer groups; `make dev-smoke-dual-source` |
| Independent checkpoints, retries, correctness per source | OSM vs GitHub checkpoint paths (connector, parser, HDFS sink); quarantine per source; benchmark reports per `source` |
| Comparative throughput reports per source/dataset | `benchmarks/reports/compare-<run_id>.json`; OSM `dev-smoke-1` vs GitHub `github-dev-smoke-1` datasets |

## Out of Phase 7 exit (documented)

| Item | Owner / phase |
|------|----------------|
| GitHub Spark Silver/Gold / Trino tables | Later curated phase |
| GitHub Cadence backfill workflow | OSM `ReplayWorkflow` only today; GitHub replay via `replay-runner` |
| Live GH Archive worker always on in dev | Operators enable `PRAVAHA_GITHUB_*_WORKER_ENABLED` when fetching archives |
| Full GitHub activity (non-archive feeds) | ADR 0025 revisit |

## Sign-off command

```bash
make sync-env
make test
make build-all
make dev-smoke-dual-source
make replay-print-topics RUN_ID=dev-smoke-1 SOURCE=osm
make replay-print-topics RUN_ID=dev-smoke-1 SOURCE=github
```

Optional full replay evidence (requires `make dev-up-replay` and datasets):

```bash
BENCHMARK_SKIP_RUN=true make benchmark-replay-dry-run RUN_ID=dev-smoke-1
BENCHMARK_SKIP_RUN=true make benchmark-github-replay-dry-run RUN_ID=dev-smoke-1
make benchmark-replay-compare RUN_ID=dev-smoke-1
```

Expect: unit tests pass; dual-source smoke OK; compare JSON shows `osm` and `github`
`pipeline_complete` when replay workers have processed data.

## Plan reference

Delivery slices: [phase-7-plan.md](phase-7-plan.md) (all slices **Done** after slice 10).