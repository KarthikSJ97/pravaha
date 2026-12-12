# ADR 0013: Replay namespace isolation (Phase 3)

## Status

Accepted (Phase 3 — slice 1)

## Context

Phase 3 replays genuine source payloads at configurable rates for benchmarks.
Live ingestion uses `pravaha.osm.*` topics and production checkpoint/HDFS paths
(ADRs 0004, 0010, 0011). Replay must not corrupt live cursors or committed output
(`PROJECT_CONTEXT.md` §benchmark modes, `data-flow.md`).

## Decision

- **`replay_run_id`:** lowercase `[a-z0-9-]`, 3–64 chars, validated by
  `src/internal/replay` before use in names.
- **Kafka topics (per run):**
  - Raw replay: `pravaha.replay.<run_id>.osm.raw.replication`
  - Normalized replay (slice 3+ wiring): `pravaha.replay.<run_id>.osm.normalized.events`
- **Live topics unchanged:** `pravaha.osm.raw.replication`, `pravaha.osm.normalized.events`, etc.
- **Consumer groups:** suffix `-replay-<run_id>` on normalizer/sink groups when operating in replay mode.
- **HDFS layout:** under `PRAVAHA_HDFS_DEV_ROOT`, prefix
  `pravaha/replay/run_id=<run_id>/` for normalized landings and manifests (slice 3+).
- **Benchmark manifest:** `src/contracts/benchmark-run/v1` JSON describes run metadata,
  dataset reference, and resolved topic names (stored under `benchmarks/runs/` in slice 5+).
- **Topic creation:** replay topics are created by the replay runner or benchmark script,
  not by default `kafka-init` (avoids unbounded topic sprawl in dev).

## Consequences

- Operators choose an explicit `run_id` per benchmark; collisions overwrite only that
  namespace.
- **Slice 3:** `PRAVAHA_INGESTION_MODE` + `PRAVAHA_REPLAY_RUN_ID` via `src/internal/replay/profile.go`;
  normalizer and HDFS sink override topics, groups, checkpoints, quarantine paths, and HDFS prefix.
  Dev replay workers: compose profile `replay` in `deployments/docker/compose.yaml` (`make dev-up-replay`).

## Revisit when

- Multi-run retention, or Cadence starting replay compose consumers (ADR 0019
  orchestrates publish onto these namespaces).