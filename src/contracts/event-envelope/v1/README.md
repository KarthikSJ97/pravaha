# Event envelope (v1) — proposal

This directory holds the **initial** Pravaha logical event contract. It is a
proposal for Phase 0; wire serialization for Kafka (JSON, Avro, or Protobuf) is
decided in [ADR 0003](../../../docs/architecture/adr/0003-event-serialization.md).

## Design goals

- Version the envelope (`schema_version`) before evolving fields.
- Preserve **source-specific** identity (`source_event_id`) and progress
  (`source_cursor`). These are not Kafka offsets.
- Distinguish **source event time** from **platform ingestion time**.
- Keep source payloads opaque at the envelope layer (`payload` +
  `payload_format`).
- Support isolated replay via optional `replay_run_id` (null for live ingestion).

## JSON Schema

See `envelope.schema.json`. CI validates the schema file and example documents
using the Go contract tests in `envelope_test.go`.

## Compatibility

- Additive changes: bump `schema_version` only when semantics change; prefer new
  optional fields within a version when possible.
- Breaking changes: new major `schema_version` with a documented migration.

## Checkpoint note

Advancing any checkpoint remains the responsibility of the producing service.
The envelope does not imply delivery guarantees by itself; consumers must stay
idempotent under at-least-once delivery (see `PROJECT_CONTEXT.md` §8).