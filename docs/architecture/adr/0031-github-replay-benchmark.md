# ADR 0031: GitHub replay and benchmark isolation (Phase 7 slice 8)

## Status

Accepted (Phase 7 — slice 8)

## Context

Phase 3 established replay namespaces for OSM (ADR 0013). Phase 7 adds GitHub Archive
ingestion with live topics `pravaha.github.*` (ADR 0025). Benchmarks must replay genuine
GH Archive JSON without touching live GitHub checkpoints or lake paths, and reports must
be comparable to OSM replay runs under the same `replay_run_id` prefix.

## Decision

- **Replay topics (per run):**
  - `pravaha.replay.<run_id>.github.raw.events`
  - `pravaha.replay.<run_id>.github.normalized.events`
- **Replay profile:** `github-normalizer-replay` and `github-hdfs-sink-replay` (Compose
  profile `replay`) use `PRAVAHA_INGESTION_MODE=replay` + `PRAVAHA_REPLAY_RUN_ID`, same as
  OSM replay workers. Path overrides live in `src/internal/replay/profile.go`.
- **HDFS:** land under `pravaha/replay/run_id=<run_id>/…` with GitHub path segments
  (`normalized/github/…`, `raw/github/events/…`).
- **Replay runner:** `replay-dataset` manifest optional `source: github`; runner publishes
  to the GitHub raw replay topic with the same Kafka headers as the live connector.
- **Benchmark:** `benchmark-replay-report -source github` scrapes GitHub replay worker
  metrics; `benchmarks/scripts/compare-replay-sources.sh` pairs OSM and GitHub reports for
  one `run_id`.
- **Dataset:** `benchmarks/datasets/github/dev-smoke-1/` — one genuine-style GH Archive event JSON.

## Consequences

- Same `replay_run_id` can host OSM and GitHub namespaces concurrently (distinct topic names).
- OSM Cadence replay workflow remains OSM-only; GitHub replay is dev-runner driven in slice 8.

## Revisit when

- Unified multi-source replay runner manifests or Cadence orchestration for GitHub.