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