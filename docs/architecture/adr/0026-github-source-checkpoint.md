# ADR 0026: GitHub Archive source checkpoint (Phase 7)

## Status

Accepted (Phase 7 — slice 3)

## Context

GitHub Archive ingestion advances by **UTC hour** (`YYYY-MM-DD-H.json.gz`), not OSM
replication sequence (ADR 0007). Slice 3 fetches and validates archives without Kafka
produce; slice 4 moves checkpoint advancement to after raw Kafka acceptance.

## Decision

- **Checkpoint value:** `last_completed_hour` string `YYYY-MM-DD-H` (UTC), the newest
  archive hour fully fetched and validated through the ingestion handler.
- **Persistence:** JSON file at `PRAVAHA_GITHUB_CHECKPOINT_PATH`, atomic replace (write
  temp → rename), same pattern as OSM file checkpoint.
- **Slice 3 handler:** `ingest.CheckpointOnly` (tests only) advanced checkpoint after
  fetch + NDJSON validation.
- **Slice 4+ handler:** [ADR 0027](0027-github-raw-kafka-publish.md) publishes all event
  lines for the hour to Kafka, then persists checkpoint.
- **Bootstrap without checkpoint:**
  - `PRAVAHA_GITHUB_ARCHIVE_TAIL_ON_START=true` (default): `last_completed` is the
    previous UTC hour; the worker first attempts the current UTC hour (may 404 until
    GH Archive publishes it).
  - `TAIL_ON_START=false`: requires `PRAVAHA_GITHUB_ARCHIVE_START_HOUR` (`YYYY-MM-DD-H`).
- **Not ready:** HTTP 404 on archive object → stop batch (no error); retry on later polls.
- **Metrics:** fetch total/errors; gauge `pravaha_github_archive_last_completed_unix`
  (UTC start of `last_completed_hour` as Unix seconds).

## Consequences

- Restart resumes from the hour after `last_completed_hour` without skipping completed
  hours (tests in `archive` worker package).
- Cursor semantics stay separate from Kafka offsets and from OSM replication checkpoints.

## Revisit when

- Slice 4 ties checkpoint to Kafka publish acks.
- Replay namespaces need isolated checkpoint paths (ADR 0013).