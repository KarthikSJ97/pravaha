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

Hosts: normalizer replay **18093**, sink replay **18086** (override via `.env`).

Normalized events include `replay_run_id` in the envelope when the normalizer runs in replay mode.

Slice 5+ adds benchmark report artifacts; slice 4 adds ingestion-mode metric labels.