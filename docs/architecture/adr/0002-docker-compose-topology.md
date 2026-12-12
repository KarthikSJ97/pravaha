# ADR 0002: Docker Compose dev and distributed-test profiles

## Status

Accepted (Phase 0)

## Context

The platform requires reproducible containerized dev and optional multi-node
testing. Compose is the local integration standard; Kubernetes is not required
initially.

## Options

1. Single `compose.yaml` only.
2. **Dev compose + separate distributed compose file** (or profiles).
3. Dev containers without infra until Phase 1.

## Decision

- **`deployments/docker/compose.yaml`**: development profile — platform skeleton,
  single-node Kafka (KRaft), Prometheus, Grafana. Named network `pravaha-dev`,
  persistent volumes for Kafka and Prometheus.
- **`deployments/docker/compose.distributed.yaml`**: distributed-test profile —
  **three** Kafka brokers for partition/replication and broker-loss scenarios.
  Documented limitations in `docs/operations/deployment.md`.
- Infrastructure images are **pinned** by tag in compose files; bumping requires a
  deliberate change and release note.

Services are added incrementally per phase (HDFS, Spark, Cadence, etc.).

## Consequences

- Developers can start Kafka and observe health before connectors exist.
- Laptop resource usage stays bounded in the dev profile; distributed profile is
  opt-in and heavier.
- Not a production HA claim — replication factors are for **testing** behavior.

## Revisit when

- Phase 2+ requires HDFS/Spark in compose, or CI needs a trimmed infra subset.