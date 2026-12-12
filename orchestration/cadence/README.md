# Cadence orchestration (Phase 5+)

Durable lifecycle workflows. Cadence is **not** the per-event transport
([ADR 0017](../../docs/architecture/adr/0017-cadence-in-compose.md)).

| Path | Purpose |
|------|---------|
| `workflows/` | Workflow definitions (slice 3+) |
| `activities/` | Activities called by workflows (slice 3+) |

**Slice 1:** Compose profile `cadence` (`make dev-up-cadence`).

**Slice 2:** Go worker `src/cadence-worker` polls `pravaha-lifecycle` (ADR 0018)
with skeleton `PingWorkflow`.

**Slice 3 / 8:** `SnapshotWorkflow` in `src/cadence-worker/internal/snapshotwf` (ADR 0023);
`ResumeProbeWorkflow` + retry tests; [phase-5-exit-criteria.md](../../docs/operations/phase-5-exit-criteria.md).

**Slice 4:** `ReplayWorkflow` in `src/cadence-worker/internal/replaywf` (ADR 0019).

**Slice 5:** `SparkETLWorkflow` in `src/cadence-worker/internal/sparkwf` (ADR 0020).

**Slice 6:** `ReconcileWorkflow` in `src/cadence-worker/internal/reconcilwf` (ADR 0021).

**Slice 7:** `CompactWorkflow` + `RetentionWorkflow` in `src/cadence-worker/internal/lifecycwf` (ADR 0022).

See [phase-5-plan.md](../../docs/operations/phase-5-plan.md) and
[cadence.md](../../docs/operations/cadence.md).
