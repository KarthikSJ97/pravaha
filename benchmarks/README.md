# Benchmarks

Phase 3 stores dataset references, run manifests, and reports here.

| Path | Purpose |
|------|---------|
| `datasets/` | Pointers or small genuine samples (not committed large blobs unless documented) |
| `runs/` | Benchmark-run manifest JSON (`<run_id>.manifest.json`) |
| `reports/` | Generated benchmark reports (`<run_id>-<timestamp>.json`) |
| `templates/` | Example report shape (`replay-benchmark-report.v1.example.json`) |
| `scripts/` | `replay-dry-run.sh` — end-to-end dev dry-run |

## Dry-run (slice 5)

Full replay pipeline + report file:

```bash
make benchmark-replay-dry-run
```

Metrics-only (after `make replay-chain-smoke`):

```bash
BENCHMARK_SKIP_RUN=true make benchmark-replay-dry-run
```

Contract: `src/contracts/benchmark-report/v1`. Collector: `src/tools/benchmark-replay-report`.

Scenario profiles (slice 6): `scenarios/` — `make benchmark-scenario SCENARIO=baseline`.

See [docs/operations/benchmarking.md](../docs/operations/benchmarking.md) and
[phase-3-exit-criteria.md](../docs/operations/phase-3-exit-criteria.md).