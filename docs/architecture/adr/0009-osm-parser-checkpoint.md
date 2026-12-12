# ADR 0009: OSM parser checkpoint (Phase 2)

## Status

Accepted (Phase 2 — slice 3)

## Context

ADR 0007 defines the **source checkpoint** (replication sequence after raw Kafka
produce). The normalizer maintains a separate **parser checkpoint** over the raw
topic offset range (`PROJECT_CONTEXT.md` §8.3). Consumer group commits alone do not
document parser boundaries or survive “publish succeeded, commit lagged” replay without
a local idempotency guard.

## Decision

- **Checkpoint value:** last raw message `(topic, partition, offset)` fully parsed
  and normalized publishes completed, plus optional `replication_sequence` metadata.
- **Persistence:** JSON file at `PRAVAHA_OSM_NORMALIZER_CHECKPOINT_PATH`, atomic
  replace (same pattern as ADR 0007).
- **Per partition:** offsets are strictly monotonic; `offset > last+1` is an error
  (no silent skip). `offset <= last` is treated as already processed (skip republish).
- **Order per message:** parse → publish all envelopes → persist parser checkpoint →
  Kafka consumer commit (in runner).
- **Duplicates:** crash before checkpoint may republish normalized events; stable
  `source_event_id` remains the dedup key downstream.

## Consequences

- Normalizer container needs the shared `osm-checkpoint` volume (or equivalent path).
- Distinct file from `PRAVAHA_OSM_CHECKPOINT_PATH` on the connector.

## Revisit when

- HDFS sink checkpoint (Phase 2 slice 5+) or shared checkpoint framework.