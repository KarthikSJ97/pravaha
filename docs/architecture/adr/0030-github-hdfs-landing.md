# ADR 0030: GitHub HDFS dev landing (Phase 7)

## Status

Accepted (Phase 7 — slice 7)

## Context

GitHub events flow through raw and normalized Kafka topics (ADRs 0025–0029). OSM lands
normalized envelopes on the dev `hdfs-data` volume via `osm-hdfs-sink` (ADR 0010/0011).
Phase 7 requires **GitHub-specific** lake paths without OSM coupling.

## Decision

- **Service:** `src/sinks/github-hdfs` (`github-hdfs-sink` in Compose), worker off by default.
- **Dev root:** `PRAVAHA_HDFS_DEV_ROOT` (`/hdfs` in Compose), same volume as OSM sink.
- **Dual consumers** when worker enabled:
  - **Normalized:** `pravaha.github.normalized.events` →
    `pravaha/normalized/github/ingest_date=YYYY-MM-DD/batch-<id>.ndjson`
  - **Raw:** `pravaha.github.raw.events` →
    `pravaha/raw/github/events/ingest_date=YYYY-MM-DD/batch-<id>.ndjson`
    (one NDJSON line per Kafka message).
- **Manifests:** `pravaha/metadata/manifests/{normalized,raw}/github/<batch_id>.manifest.json`
  with Kafka offset ranges and payload SHA-256 (same contract shape as OSM sink manifests).
- **Checkpoints:** separate files for raw vs normalized consumer groups under
  `pravaha/metadata/checkpoints/github-hdfs-sink-{normalized,raw}.checkpoint.json`.
- **Quarantine:** `pravaha/quarantine/github/{normalized,raw}` on the dev volume.
- Reuse shared `src/internal/hdfssink/{batch,land,offsets,sinkcheckpoint}` (extracted from OSM sink).

## Consequences

- Slice 8 replay uses isolated `HDFSPathPrefix` (not implemented in slice 7).
- Curated Silver/Gold for GitHub remains out of scope until a later phase.

## Revisit when

- Replay profile for `github-hdfs-sink-replay`.
- Aligning `event_date` vs `ingest_date` partition naming with query workloads.