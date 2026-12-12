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

Replay runner, scripts, and dashboards land in later Phase 3 slices.