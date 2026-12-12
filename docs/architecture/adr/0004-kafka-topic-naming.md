# ADR 0004: Kafka topic naming and partitioning (Phase 1)

## Status

Accepted (Phase 1 — slice 1)

## Context

Phase 1 publishes genuine OSM source units to a **raw** Kafka topic. Topics must be
named consistently across dev, tests, and future replay namespaces. Partition
keys affect per-object ordering (`PROJECT_CONTEXT.md` §8.5).

## Options

1. **Source-prefixed flat names** — e.g. `osm.raw.replication`.
2. **Platform-prefixed names** — e.g. `pravaha.osm.raw.replication`.
3. **Per-environment topic names in code** — same string, different clusters
   (dev vs benchmark) via broker connection, not topic renames.

## Decision

- **Pattern:** `pravaha.<source>.<layer>.<stream>` (lowercase, dot-separated).
- **Phase 1 raw topics (OSM):**
  - `pravaha.osm.raw.replication` — replication diff / change files (primary incremental stream).
  - `pravaha.osm.raw.snapshot` — reserved for snapshot chunk units (slice 2+); created in dev for contract stability.
- **Benchmark / replay isolation (Phase 3+):** separate cluster namespace or topic prefix
  `pravaha.benchmark.<run-id>...`; do not reuse live topic names for accelerated replay.
- **Dev topology defaults** (single broker in `compose.yaml`):
  - Partitions: **6** for both OSM raw topics (parallelism without tiny partition skew on laptop).
  - Replication factor: **1** (dev only; distributed profile ADR revisits RF).
- **Partition key (producer — connector slices):** `osm:<type>:<id>` string derived from
  primitive identity so changes to the same object land in one partition. Global
  replication sequence ordering is **not** implied across partitions; retain sequence
  in payload and metadata for reconciliation.
- **Wire format (Phase 1 raw topic):** opaque bytes (e.g. replication XML/file body);
  normalized envelope is Phase 2+.

Canonical topic strings live in `src/internal/kafkatopics` and must match
`deployments/docker/config/kafka/init-topics.sh`.

## Consequences

- Topic creation is idempotent in dev via `kafka-init` Compose job.
- Adding GitHub in Phase 7 follows the same pattern (`pravaha.github.raw.*`).
- Changing a topic name after data exists requires migration — treat as breaking.

## Revisit when

- Distributed-test profile needs RF=3 topics.
- Replay namespace design lands (Phase 3).
- Normalized topics are introduced (Phase 2).