# ADR 0005: Development Kafka UI (Kafbat)

## Status

Accepted (Phase 1 — slice 1)

## Context

Phase 1 requires inspecting raw OSM units, topic metadata, and (soon) consumer lag.
Prometheus/Grafana cover service metrics, not message-level debugging.

## Options

1. **CLI only** — `kafka-topics.sh` / `kafka-console-consumer.sh` in the broker container.
2. **AKHQ** — lightweight UI.
3. **Kafbat Kafka UI** — full-featured UI for topics, messages, consumer groups.

## Decision

Add **Kafbat Kafka UI** (`ghcr.io/kafbat/kafka-ui`, pinned tag) to the **development**
Compose profile only.

- Bootstrap: `kafka:9092` on the `pravaha-dev` network.
- Host port: `KAFKA_UI_HOST_PORT` (default **18081**).
- No auth in local dev (not exposed beyond localhost).
- Not deployed to distributed-test profile until multi-broker bootstrap is scripted for UI.

## Consequences

- Extra container resource use (~256–512 MB JVM).
- UI must not become an ingestion dependency — connector health does not require UI.

## Revisit when

- Auth/TLS is required for shared dev clusters.
- Distributed profile needs multi-bootstrap UI config.