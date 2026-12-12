# Architecture overview

Pravaha ingests genuine events from external sources, buffers them in Kafka,
lands durable raw and normalized data on HDFS, transforms data with Spark where
batch scale warrants it, and exposes curated datasets for SQL analytics.
Cadence orchestrates long-running lifecycle work; Prometheus/Grafana observe the
pipeline.

This document is a concise map. The canonical specification is
`PROJECT_CONTEXT.md`.

## Logical flow

```text
Sources (OSM, GitHub, …)
  → Go connectors (fetch, batch, produce)
  → Kafka (durable buffer, partitioned parallelism)
  → Parsers / normalizers (source-specific + shared envelope)
  → Kafka normalized topics
  → HDFS sinks (raw + normalized, commit manifests, safe offset commits)
  → Spark (Bronze → Silver → Gold)
  → Hive Metastore + Presto-compatible SQL
```

## Responsibility boundaries

| Component | Owns | Must not own |
|-----------|------|----------------|
| Connectors | Source cursors, fetch retries, raw produce | Analytical transforms |
| Kafka | Durability within retention, per-partition order | Source checkpoints |
| HDFS sinks | Batch commit protocol, offset commit after durable landing | Per-event OLTP updates |
| Spark | Bounded batch ETL, dedup within batch rules | Per-event workflow |
| Cadence | Multi-step jobs (snapshot, backfill, compaction) | High-volume event transport |
| Trino + Hive Metastore | SQL over curated Gold/Silver | Ingestion or Spark ETL |

## Checkpoints (distinct)

1. **Source checkpoint** — last source unit durably accepted by Kafka.
2. **Parser checkpoint** — last raw Kafka range transformed to normalized topic.
3. **HDFS sink checkpoint** — last normalized range committed to HDFS.
4. **Curated processing checkpoint** — last input range committed to curated output.

Do not collapse these into a single global cursor.

## Delivery semantics

Assume **at-least-once** across service boundaries unless a boundary proves a
stronger guarantee. Design every stage to be **idempotent** using stable
`source_event_id` and deterministic sink paths/manifests.

## Phase 0 footprint

Phase 0 establishes repository conventions, containerized local development, a
Go **platform skeleton** (`src/main.go`) with health/metrics/logging, the v1
event envelope **proposal**, and CI. Kafka is included in the development
Compose profile as infrastructure preparation; connectors land in Phase 1.

See also:

- [Data flow](data-flow.md)
- [Correctness](correctness.md)
- [Local development](../operations/local-development.md)