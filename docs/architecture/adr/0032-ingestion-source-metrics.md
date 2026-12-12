# ADR 0032: Ingestion `source` Prometheus label (Phase 7 slice 9)

## Status

Accepted (Phase 7 — slice 9)

## Context

Phase 3 added `ingestion_mode` and `replay_run_id` on pipeline metrics (ADR 0013).
Phase 7 runs **OSM and GitHub** concurrently; dashboards and PromQL must separate
throughput by feed without relying on metric name prefixes alone.

## Decision

- Add bounded label **`source`**: `osm` or `github` on connector, normalizer, and HDFS
  sink registries via `metrics.NewWithPipeline`.
- **`replay-runner`** and **`platform`** keep `New` / `NewWithIngestion` without `source`
  (no feed dimension).
- Provision Grafana: Prometheus datasource + dashboard **Pravaha ingestion by source**
  under `deployments/docker/config/grafana/`.
- Document PromQL in `docs/operations/observability-ingestion.md`.
- Dev check: `make dev-smoke-dual-source` curls `/readyz` and `source=` on both connectors.

## Consequences

- Cardinality stays low (two source values × existing service / mode labels).
- Existing dashboards that ignore `source` continue to aggregate correctly when using
  `sum without (source)` or metric-specific names.

## Revisit when

- Third public feed onboarded — extend constants and dashboard template only.