# ADR 0023: Cadence snapshot / bootstrap workflow

## Status

Accepted (Phase 5 — slice 3, landed with slice 8)

## Context

Phase 1 already downloads a regional OSM extract and records alignment
(`make osm-snapshot-download`, `make osm-bootstrap-align`, ADR 0006). Phase 5
needs a **durable, visible** start for that bootstrap without making Cadence
the downloader or a per-event workflow. Slice 3 was independent of replay
(slice 4) and is recorded here so Phase 5 exit can point at one workflow id.

## Options

1. **Keep CLI-only bootstrap** — no Cadence Web visibility.
2. **Cadence workflow that shells into osm-connector to download** — couples
   worker to connector volumes and long HTTP.
3. **Cadence workflow keyed by region** — plan expected paths/topics; download
   stays the Phase 1 job.

## Decision

- Workflow type **`SnapshotWorkflow`** on `pravaha-lifecycle`.
- Workflow id **`pravaha/snapshot/<region>`** (default `karnataka`). Reuse
  **AllowDuplicateFailedOnly**.
- Activities: **SnapshotPlan** (validate region, resolve snapshot topic and
  expected manifest/alignment paths) then **SnapshotCheck** (optional local
  manifest read; `present=false` if the operator has not downloaded yet).
- Cadence does **not** fetch the PBF. Operators still run
  `make osm-snapshot-download` / `osm-bootstrap-align`.

## Consequences

- Idempotent start is visible in Cadence Web without a multi-GB download.
- A later slice may add an activity that invokes the connector job when the
  snapshot volume is mounted on the worker.

## Revisit when

- Cadence should start/stop the connector download job in-cluster.
