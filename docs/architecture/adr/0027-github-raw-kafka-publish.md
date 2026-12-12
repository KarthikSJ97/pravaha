# ADR 0027: GitHub raw Kafka publish (Phase 7)

## Status

Accepted (Phase 7 — slice 4)

## Context

Slice 3 fetches hourly GH Archive files, validates gzip NDJSON, and advanced the source
checkpoint via `ingest.CheckpointOnly`. ADR 0025 places **one JSON event per message** on
`pravaha.github.raw.events`. OSM uses produce-then-checkpoint ordering (ADR 0007).

## Decision

- **Topic:** `pravaha.github.raw.events` (env `PRAVAHA_GITHUB_RAW_EVENTS_TOPIC`).
- **Value:** UTF-8 bytes of a single GH Archive event object (one NDJSON line).
- **Key:** GitHub event `id` string when present (hash partitioner).
- **Headers:**
  - `pravaha-source-unit-id` — `github:event:<id>`
  - `pravaha-github-archive-hour` — `YYYY-MM-DD-H`
  - `pravaha-payload-format` — `github.archive.event+json`
- **Ordering per archive hour:** publish every event line in the hour, then persist
  `last_completed_hour` (ADR 0026). Failure before checkpoint completes retries the hour
  (duplicate events possible downstream).
- **Producer:** `segmentio/kafka-go` writer with `RequiredAcks` from
  `PRAVAHA_GITHUB_KAFKA_REQUIRED_ACKS` (default dev `1`).
- **Metrics:** `pravaha_github_kafka_events_published_total`,
  `pravaha_github_kafka_publish_errors_total`; archive fetch metrics unchanged.

## Consequences

- `ingest.CheckpointOnly` remains for tests; production runner uses `rawpublish.Publisher`.
- Normalizer (slice 5+) consumes opaque JSON bytes from the raw topic.

## Revisit when

- Batch/transactional publish for very large archive hours.
- Replay topics and producer routing (slice 8).