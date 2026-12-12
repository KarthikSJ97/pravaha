# ADR 0012: OSM quarantine (Phase 2 slice 6)

## Status

Accepted (Phase 2 — slice 6)

## Context

Phase 2 exit criteria require malformed input to be visible and accounted for, not
silently dropped or stuck uncommitted (`PROJECT_CONTEXT.md` §14). Parsers and the HDFS
sink must advance checkpoints only after durable handling.

## Decision

- **Filesystem quarantine records** (JSON schema v1) under configurable roots:
  - Normalizer: `PRAVAHA_OSM_NORMALIZER_QUARANTINE_PATH` (default
    `/var/lib/pravaha/quarantine/osm/raw` on the shared checkpoint volume).
  - HDFS sink: `PRAVAHA_OSM_HDFS_SINK_QUARANTINE_PATH` (default
    `/hdfs/pravaha/quarantine/osm/normalized` on `hdfs-data`).
- **Record fields:** `schema_version`, `stage`, `reason`, `error`, Kafka coordinates,
  optional `replication_sequence`, `recorded_at`, `payload_base64` (truncation noted when
  over `PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES`).
- **Normalizer:** decompress/parse/envelope-build failures → quarantine → parser
  checkpoint → Kafka commit. Transient publish failures are **not** quarantined.
- **HDFS sink:** invalid normalized envelope wire → quarantine → sink checkpoint
  (single-offset range) → Kafka commit. Valid records stay in the batch path (ADR 0011).
- **Metrics:** `pravaha_osm_normalizer_quarantine_total`,
  `pravaha_osm_hdfs_sink_quarantine_total`.
- **Crash/replay:** automated tests cover manifest/idempotent finalize paths; manual
  Compose procedures live in `docs/operations/phase-2-crash-replay.md`.

## Consequences

- Malformed units no longer block consumer partitions indefinitely.
- Quarantine is not a Kafka DLQ topic in slice 6; operators inspect files on volume.

## Revisit when

- Phase 3 replay namespaces or centralized quarantine indexing.