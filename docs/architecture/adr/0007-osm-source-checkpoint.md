# ADR 0007: OSM source checkpoint and raw Kafka publish (Phase 1)

## Status

Accepted (Phase 1 — slice 4)

## Context

`PROJECT_CONTEXT.md` §6.2 and §8.3 require advancing the **source checkpoint** only
after Kafka has durably accepted a replication diff (source unit). Slice 3 fetched
diffs in memory only. Phase 1 raw topic wire format is opaque diff bytes (ADR 0004).

## Options

1. **Kafka offset as source checkpoint** — tie cursor to producer delivery log.
2. **Local durable file** — record last accepted replication sequence on disk.
3. **External store (etcd/DB)** — heavier than needed for slice 4.

## Decision

- **Checkpoint value:** last replication `sequenceNumber` durably accepted on
  `pravaha.osm.raw.replication` (one Kafka record per sequence).
- **Persistence (Phase 1):** JSON file at `PRAVAHA_OSM_CHECKPOINT_PATH`, atomically
  replaced (write temp → rename). Dev Compose mounts a named volume on the OSM connector.
- **Ordering per diff:** produce to Kafka with configured `RequiredAcks`, then persist
  checkpoint. On failure before ack, cursor does not advance (retry same sequence).
- **Restart:** if a checkpoint file exists, resume from `last+1` regardless of
  `TAIL_ON_START` (tail applies only when no checkpoint is present).
- **Duplicates:** crash after Kafka ack but before checkpoint write may re-produce the
  same sequence; message key `osm:replication:<seq>` and header
  `pravaha-source-unit-id` make duplicates detectable downstream.
- **Metrics:** publish totals/errors and checkpoint gauge (names from env).

## Consequences

- Parser phase consumes opaque bytes; envelope normalization remains Phase 2.
- Connector container needs writable checkpoint path when worker is enabled.
- Future slices may add alternative `Store` implementations without changing worker order.

## Revisit when

- Distributed profile needs RF>1 and `acks=all` with `min.insync.replicas`.
- Snapshot bootstrap alignment (ADR 0006) writes an initial checkpoint.
- Checkpoint backend moves to shared storage for multi-replica connectors.