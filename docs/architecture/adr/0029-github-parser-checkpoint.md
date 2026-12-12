# ADR 0029: GitHub normalizer parser checkpoint and envelope v1 (Phase 7)

## Status

Accepted (Phase 7 — slice 6)

## Context

Slice 5 consumes `pravaha.github.raw.events` without parsing. Slice 6 publishes envelope v1
JSON to `pravaha.github.normalized.events` with deterministic `source_event_id` from the
GH Archive `id` field (`PROJECT_CONTEXT.md` §8.2). Parser checkpoints are separate from the
connector source checkpoint (ADR 0026) and OSM parser checkpoint (ADR 0009).

## Decision

- **Mapping:** `src/processors/github-normalizer/internal/gharchive` builds envelope v1
  (`source=github`, `payload_format=github.archive.v1`, full raw JSON in `payload`).
- **Identity:** `source_event_id` = `github:<id>` (stable across replays of the same event).
- **Source cursor:** `pravaha-github-archive-hour` Kafka header when present; else empty.
- **Parser checkpoint:** JSON file `PRAVAHA_GITHUB_NORMALIZER_CHECKPOINT_PATH`, per
  topic:partition offset (schema matches OSM parser checkpoint pattern; stores
  `source_event_id` for the last committed offset).
- **Quarantine:** malformed raw JSON → `PRAVAHA_GITHUB_NORMALIZER_QUARANTINE_PATH`; advance
  parser checkpoint after quarantine write (same as OSM Phase 2).
- **Ordering:** validate checkpoint → parse → publish normalized → save checkpoint;
  Kafka consumer commits offset after successful `Process`.

## Consequences

- Duplicate raw delivery may be skipped via checkpoint or re-published if offset advanced;
  downstream dedup uses `source_event_id`.
- Replay namespaces (slice 8) need separate parser checkpoint paths.

## Revisit when

- Replay profile wiring and `replay_run_id` on envelopes.