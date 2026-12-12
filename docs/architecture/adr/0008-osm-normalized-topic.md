# ADR 0008: OSM normalized Kafka topic (Phase 2)

## Status

Accepted (Phase 2 — slice 1)

## Context

Phase 1 lands opaque replication diffs on `pravaha.osm.raw.replication`. Phase 2
publishes versioned [envelope v1](../../../src/contracts/event-envelope/v1/) JSON events
to a **normalized** topic before HDFS landing (ADR 0004 deferred normalized naming).

## Decision

- **Topic:** `pravaha.osm.normalized.events`
- **Layer:** `normalized` in the `pravaha.<source>.<layer>.<stream>` pattern.
- **Wire format:** JSON `Envelope` (`schema_version=1`), UTF-8 bytes in Kafka value.
- **Key:** deterministic logical identity / `source_event_id` (slice 2 defines OSM
  derivation); use hash partitioner for per-object ordering where applicable.
- **Dev defaults:** 6 partitions, RF 1 (same as raw topics); created in `kafka-init`.
- **Consumer:** dedicated `osm-normalizer` service with its own consumer group and
  parser checkpoint (slice 3+), distinct from the connector source checkpoint.

## Consequences

- Raw topic remains opaque; normalizer is the only writer to the normalized topic in
  the OSM pipeline.
- Parser may emit multiple envelopes per raw diff (one per primitive change).

## Revisit when

- GitHub normalized topics (`pravaha.github.normalized.*`) in Phase 7.
- Schema registry / Avro choice (ADR 0003 revisit).