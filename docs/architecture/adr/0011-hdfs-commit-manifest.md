# ADR 0011: HDFS batch commit manifest (Phase 2 slice 5)

## Status

Accepted (Phase 2 — slice 5)

## Context

Slice 4 lands normalized NDJSON on the dev volume before committing Kafka offsets.
`PROJECT_CONTEXT.md` §8.4 requires a commit manifest linking source topic, partition,
offset range, record count, schema version, and checksum; offsets commit only after
HDFS finalize. Deterministic batch identity must make post-finalize crashes retry-safe.

## Decision

- **Batch boundaries:** one Kafka partition per batch (flush when the partition changes
  or count/bytes limits hit).
- **Deterministic `batch_id`:** SHA-256 prefix over canonical `topic|partition:first-last`.
- **Paths** (under `PRAVAHA_HDFS_DEV_ROOT`):
  - Data: `pravaha/normalized/osm/ingest_date=YYYY-MM-DD/batch-<batch_id>.ndjson`
  - Manifest: `pravaha/metadata/manifests/normalized/osm/<batch_id>.manifest.json`
- **Manifest schema v1:** `source_topic`, `offset_ranges[]`, `record_count`,
  `envelope_schema_version`, `data_path`, `data_bytes`, `data_sha256_hex`,
  `committed_at`.
- **Order:** write NDJSON (tmp→rename) → write manifest (tmp→rename) → update sink
  checkpoint file → commit Kafka offsets.
- **Idempotency:** if manifest exists with matching `batch_id` and checksum, skip
  rewrite and proceed to checkpoint/Kafka commit.
- **Sink checkpoint:** JSON file at `PRAVAHA_OSM_HDFS_SINK_CHECKPOINT_PATH` (per-partition
  last landed offset); gap and already-processed semantics align with ADR 0009.

## Consequences

- Existing timestamp-named slice 4 files remain on disk; new batches use `batch_id` paths.
- WebHDFS writer mode still deferred; manifests use the same filesystem lander as data.

## Revisit when

- Slice 6 DLQ/crash tests, shared checkpoint framework, or multi-file batch manifests.