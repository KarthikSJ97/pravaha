# Phase 3 exit criteria

Maps `PROJECT_CONTEXT.md` Phase 3 deliverables to this repository. Sign off when each
row is satisfied in dev (or documented for a named benchmark profile).

| Criterion | Evidence in Pravaha |
|-----------|---------------------|
| Live vs replay rates reported separately | `ingestion_mode` label on metrics ([slice 4](phase-3-plan.md)); PromQL in [benchmarking.md](benchmarking.md) |
| Isolated replay namespace | ADR 0013; `PRAVAHA_INGESTION_MODE=replay`; compose profile `replay` |
| Genuine-data replay runner | `replay-runner` + `benchmarks/datasets/` |
| Repeatable scripts + report | `make benchmark-replay-dry-run`, `benchmark-replay-report` |
| Baseline / burst / recovery scenarios | `benchmarks/scenarios/*.json`, `make benchmark-scenario` |
| Reconciliation for measured input | `benchmark-report` v1 `reconciliation.pipeline_complete` |
| No performance claim without a reproducible run | `benchmarks/reports/<run_id>-*.json` + `benchmarks/runs/*.manifest.json` |
| Backlog drains after burst / recovery | `recovery` scenario report `recovery.backlog_drained` + HDFS counters |

## Throughput and latency (dev scope)

Full hardware-tagged throughput studies are **profile-dependent**. For Phase 3 dev exit:

- Use PromQL `rate(...{ingestion_mode="replay"}[5m])` on normalizer and sink metrics.
- Record `environment.host` and replay tuning in each scenario report JSON.
- Do **not** equate replay `events/sec` with planet OSM live source rate ([benchmarking.md](benchmarking.md)).

## Sign-off command

```bash
go test ./src/...
make benchmark-scenario SCENARIO=baseline
make benchmark-scenario SCENARIO=burst
make benchmark-scenario SCENARIO=recovery
```

When all three reports show `reconciliation.pipeline_complete: true`, mark Phase 3 **Complete** in [README.md](../../README.md).