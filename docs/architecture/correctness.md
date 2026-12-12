# Correctness summary

Full rules live in `PROJECT_CONTEXT.md` §8. Implementation checkpoints:

- **Idempotency:** deterministic `source_event_id` per source rules; dedup scoped per source and per replay run.
- **Ordering:** Kafka order is per-partition only; retain `source_cursor` for reconciliation.
- **Offset safety:** HDFS (and downstream) commits finalize before consumer offset commits.
- **Source checkpoint safety:** advance only after the next boundary has durably accepted the unit.
- **Malformed data:** quarantine with metrics; never silent drop.

Phase 0 does not implement pipeline checkpoints; the platform skeleton exposes health
and metrics only. Contract tests guard the envelope shape for future producers.