# ADR 0003: Event serialization and schema compatibility (initial)

## Status

Accepted (Phase 0)

## Context

Normalized events need a versioned contract across Kafka, HDFS, and Spark.
`PROJECT_CONTEXT.md` §7 describes a logical JSON envelope; the wire format must
support evolution and CI validation.

## Options

1. **JSON** on Kafka (human-friendly, larger on wire).
2. **Avro** + Schema Registry (evolution tooling; extra infrastructure).
3. **Protobuf** (compact, strong codegen; registry optional).

## Decision (Phase 0)

- Publish a **JSON Schema** and Go struct for **envelope v1** under
  `src/contracts/event-envelope/v1/`.
- Defer Kafka wire encoding to Phase 1/2 implementation; candidates are JSON
  for earliest pipelines or Protobuf/Avro once topic throughput and compatibility
  requirements are measured.
- **Compatibility rule:** additive optional fields within a `schema_version`;
  breaking changes require a new `schema_version` and migration notes.
- CI runs Go contract tests today; add schema-registry or buf breaking checks
  when a binary format is chosen.

## Metrics note (Phase 0)

The platform skeleton exposes Prometheus **text exposition** for HTTP counters
without importing `client_golang` yet. Switching to the official client library
is a non-breaking operational improvement when module resolution is pinned in CI.

## Consequences

- Producers/consumers in early phases can share the Go types and JSON examples.
- Payload bodies remain source-encoded (`payload_format`); envelope parsing stays
  source-agnostic.

## Revisit when

- First Kafka topic is created (record topic naming + wire format ADR), or
- Envelope churn requires automated compatibility gates beyond unit tests.