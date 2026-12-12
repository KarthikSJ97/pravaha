# ADR 0018: Cadence Go worker process

## Status

Accepted (Phase 5 — slice 2)

## Context

Slice 1 runs Cadence server in Compose (ADR 0017). Phase 5 workflows need a
worker that polls a task list. CosmosBDR embeds the worker in the API process
(`worker.NewV2` + TChannel to `cadence-frontend`). Pravaha services are already
split (connector, normalizer, sink, replay-runner) with HTTP health/metrics.

Cadence Go client still speaks **TChannel** on frontend port **7933**. Cadence
Web uses gRPC **7833**. Those are different sockets.

## Options

1. **Embed the worker in `platform`** — one process, mixed readiness.
2. **Dedicated `cadence-worker` service** on the `cadence` profile.
3. **gRPC client** — newer path; extra library churn for slice 2.

## Decision

- Binary: `src/cadence-worker` (HTTP `/healthz` `/readyz` `/metrics`).
- Shared client: `src/internal/cadence` — TChannel + YARPC to
  `cadence-frontend`, domain `pravaha`.
- Task list: **`pravaha-lifecycle`** (`PRAVAHA_CADENCE_TASK_LIST`). All Phase 5
  workflows/activities share this list unless a later slice splits queues.
- In-cluster: `cadence:7933`. Host: `localhost:17933`.
- Worker is **not** on default `make dev-up`; `make dev-up-cadence` starts it
  after domain register.
- Slice 2 registers **PingWorkflow** / **PingActivity** only so Cadence starts
  pollers (an empty worker does not poll). Real jobs start in slice 3.
- Cadence is not the per-event transport.

## Consequences

- Extra container on the cadence profile (~tens of MB Go + pollers).
- Restarting `cadence-worker` must leave Cadence server and domain intact.
- Workflow code lands in later slices and registers on the same task list.

## Revisit when

- gRPC frontend client is stable for `go.uber.org/cadence`.
- Separate task lists per job class (Spark vs snapshot) are needed.
