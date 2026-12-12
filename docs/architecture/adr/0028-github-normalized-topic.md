# ADR 0028: GitHub normalized topic and normalizer skeleton (Phase 7)

## Status

Accepted (Phase 7 — slice 5)

## Context

Raw GitHub events land on `pravaha.github.raw.events` as GH Archive JSON lines (ADR 0025/0027).
Phase 7 slice 6 maps them to envelope v1 on `pravaha.github.normalized.events`. OSM uses
a dedicated normalizer service with its own consumer group (ADR 0008).

## Decision

- **Normalized topic:** `pravaha.github.normalized.events` (provisioned in slice 1).
- **Processor:** `src/processors/github-normalizer` HTTP service + optional Kafka consumer.
- **Consumer group:** `pravaha-github-normalizer` (env `PRAVAHA_GITHUB_NORMALIZER_CONSUMER_GROUP`).
- **Input topic:** `PRAVAHA_GITHUB_NORMALIZER_RAW_TOPIC` → `pravaha.github.raw.events`.
- **Slice 5 behavior:** consume raw messages, increment `pravaha_github_normalizer_raw_messages_total`,
  commit offsets; **no** envelope parse or normalized publish (slice 6).
- **Raw event contract:** `src/contracts/github-event/v1` documents required GH Archive fields
  for parsing; see `docs/architecture/schemas/github-archive-events.md`.
- **Dev Compose:** `github-normalizer` on host port `18095`; worker off by default.

## Consequences

- Parser checkpoint, quarantine, and normalized publisher wire in slice 6+.
- GitHub normalizer does not share OSM consumer groups or checkpoint files.

## Revisit when

- Slice 6 envelope mapping and parser checkpoint (ADR TBD).
- Replay consumer profile (Phase 7 slice 8 / ADR 0013).