# ADR 0001: Repository layout and module boundaries

## Status

Accepted (Phase 0)

## Context

Pravaha spans Go ingestion services, Java Hadoop clients, Spark jobs, Cadence
workflows, and deployment assets. We need a layout that supports independent
testing and incremental delivery without premature empty packages.

## Options

1. **Single monorepo** with language-specific top-level trees (`src/` for Go, `deployments/`, `docs/`, …).
2. **Multi-repo** (connectors, processing, infra separated).
3. **Monorepo with one Go module per service** (nested `go.mod` files).

## Decision

Use a **single Git monorepo** with one root Go module (`github.com/KarthikSJ97/pravaha`).
Introduce directories from `PROJECT_CONTEXT.md` §14 only when the phase needs
them. Go code lives under `src/` (`main.go`, `internal/`, `contracts/`) until
additional services add their own trees (e.g. `src/connectors/osm` in Phase 1).
Shared libraries stay under `src/internal/` until a deliberate public API is
required.

Java/Spark/Cadence trees are added in their phases under `services/`, `processing/`,
and `orchestration/` without creating unused stubs in Phase 0.

## Consequences

- One CI pipeline can gate contracts, Go services, and docs together.
- Clone and local dev stay simple.
- Large-repo tooling may be needed later; acceptable for current size.

## Revisit when

- Independent release cadences are required per component, or
- Go modules need separate versioning for external consumers.