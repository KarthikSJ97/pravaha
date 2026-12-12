# ADR 0010: HDFS dev landing (Phase 2 slice 4)

## Status

Accepted (Phase 2 — slice 4)

## Context

Phase 2 must land normalized envelopes durably before linking Kafka offsets to
HDFS manifests (slice 5). A full multi-DataNode cluster is heavy on laptops;
`PROJECT_CONTEXT.md` allows phased Compose profiles (ADR 0002).

## Decision

- **Dev namespace:** path layout under `PRAVAHA_HDFS_DEV_ROOT` (default `/hdfs`) on
  a named volume `hdfs-data`, mirroring lake paths:
  `pravaha/normalized/osm/<batch_id>.ndjson` (NDJSON, one envelope per line).
- **Writer (slice 4):** `filesystem` backend — write `*.ndjson.tmp` then atomic
  rename to `*.ndjson` (local semantics on the volume). No Kafka offset manifest
  yet.
- **Service:** `osm-hdfs-sink` consumes `pravaha.osm.normalized.events`, batches by
  count/bytes, lands batches, then commits consumer offsets.
- **Optional profile:** `compose.hdfs.yaml` adds a single-node Apache Hadoop 3
  namenode + datanode for manual `hdfs dfs` inspection of the same volume mount
  (not required for sink operation in filesystem mode).
- **Slice 5:** commit manifests and offset↔range linkage ([ADR 0011](0011-hdfs-commit-manifest.md)).
- **Later:** WebHDFS client mode.

## Consequences

- CI and default `make dev-up` can run the sink without Hadoop Java services.
- Production-like HDFS protocol testing uses `make dev-up-hdfs`.

## Revisit when

- Slice 5 manifest protocol and sink checkpoint boundaries.