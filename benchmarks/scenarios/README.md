# Benchmark scenarios (Phase 3 slice 6)

| File | Profile | Purpose |
|------|---------|---------|
| `baseline.json` | `baseline` | Default-paced replay into an isolated `run_id` |
| `burst.json` | `burst` | Higher `messages_per_second` × `speed_multiplier` |
| `recovery.json` | `recovery` | Backlog on raw topic, then normalizer catches up |

Run one scenario (requires dev stack):

```bash
make benchmark-scenario SCENARIO=baseline
```

Run all three (separate isolated namespaces):

```bash
make benchmark-scenarios
```

Reports land under `benchmarks/reports/<run_id>-<timestamp>.json` with a `scenario` field.

See [phase-3-exit-criteria.md](../../docs/operations/phase-3-exit-criteria.md).