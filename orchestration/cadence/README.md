# Cadence orchestration (Phase 5+)

Durable lifecycle workflows. Cadence is **not** the per-event transport
([ADR 0017](../../docs/architecture/adr/0017-cadence-in-compose.md)).

| Path | Purpose |
|------|---------|
| `workflows/` | Workflow definitions (slice 3+) |
| `activities/` | Activities called by workflows (slice 3+) |

**Slice 1:** Compose profile `cadence` only (`make dev-up-cadence`). No workers yet.

See [phase-5-plan.md](../../docs/operations/phase-5-plan.md) and
[cadence.md](../../docs/operations/cadence.md).
