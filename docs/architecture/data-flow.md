# Data flow

High-level flows from `PROJECT_CONTEXT.md` §6, abbreviated for navigation.

## Snapshot / bootstrap (OSM)

1. Download regional extract (documented scope and provenance).
2. Record snapshot metadata and replication alignment strategy (ADR 0012 when written).
3. Optionally publish snapshot units to Kafka raw topics.
4. Establish source checkpoint only after durable acceptance at each boundary.

## Incremental replication (OSM)

1. Poll replication feed using stored source cursor.
2. Validate diff integrity (sequence continuity rules tested in Phase 1).
3. Produce raw units to Kafka; advance source checkpoint only after broker ack policy is satisfied.

## Normalization → HDFS (Phase 2+)

1. Consume bounded batches from raw/normalized topics.
2. Emit versioned envelope events with stable `source_event_id`.
3. HDFS sink: temp write → validate → atomic promote → manifest → **then** commit Kafka offsets.

## Replay / benchmark (Phase 3+)

Replay uses isolated topics, checkpoints, and HDFS namespaces via `replay_run_id`.
Accelerated replay throughput is reported separately from live source rates.