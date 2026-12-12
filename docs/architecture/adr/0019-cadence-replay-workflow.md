# ADR 0019: Cadence replay / backfill workflow

## Status

Accepted (Phase 5 — slice 4)

## Context

Phase 3 already isolates replay with `replay_run_id` (ADR 0013): dedicated Kafka
topics and HDFS prefix. Operators start replay by enabling `replay-runner`.
Phase 5 needs a **durable** start that is visible in Cadence Web, keyed by that
same run id, and is not a per-event workflow (`PROJECT_CONTEXT.md` §12).

Slice 3 (snapshot workflow) is independent; replay can land first.

## Options

1. **Keep CLI/`make replay-smoke` only** — no worker restart resume.
2. **Cadence workflow per replay run** — one workflow, many Kafka messages.
3. **Cadence workflow per dataset unit** — per-event anti-pattern.

## Decision

- Workflow type **`ReplayWorkflow`** on task list `pravaha-lifecycle`.
- Workflow id **`pravaha/replay/<run_id>`**. Reuse policy
  **AllowDuplicateFailedOnly** so a completed run_id does not publish twice;
  a failed run may retry.
- Input: `run_id`, dataset manifest path, optional pacing.
- Activities: **ReplayPlan** (validate id, resolve ADR 0013 names, load
  dataset) then **ReplayPublish** (ensure isolated topics, publish units to
  the raw replay topic). Kafka remains the event transport.
- `cadence-worker` mounts `benchmarks/datasets` and uses in-cluster Kafka
  brokers. Replay normalizer/sink (`make dev-up-replay`) are optional
  consumers of those topics, not started by the workflow.

## Consequences

- A second start with the same `run_id` after success is rejected (use a new
  id for another replay).
- Republish on activity retry can duplicate Kafka records; treat as
  at-least-once (existing platform assumption).
- Snapshot bootstrap stays a later workflow (slice 3).

## Revisit when

- Backfill from a live source range (not a static dataset).
- Workflow should also start/stop replay compose consumers.
