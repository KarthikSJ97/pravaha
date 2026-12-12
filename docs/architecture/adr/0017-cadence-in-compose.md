# ADR 0017: Cadence in development Compose

## Status

Accepted (Phase 5 — slice 1)

## Context

`PROJECT_CONTEXT.md` Phase 5 requires durable orchestration of long-running
lifecycle jobs (snapshot, backfill/replay, Spark ETL, validation, compaction,
retention). Cadence must **not** become the per-event transport — Kafka still
carries high-volume events.

CosmosBDR already runs a local Cadence stack: Postgres, `ubercadence/server`
auto-setup, Cadence Web, and a one-shot domain register. Pravaha needs the same
shape, but ADR 0002 requires **pinned** images and optional Compose profiles so
default `make dev-up` stays laptop-sized (same pattern as HDFS and Spark).

## Options

1. **Cadence in default `compose.yaml`** — always-on JVM + Postgres cost.
2. **Optional profile `cadence`** in `compose.cadence.yaml` — opt-in, shares
   `pravaha-dev` network and named volumes.
3. **Host-installed Cadence** — unreproducible across machines.

## Decision

Add Compose profile **`cadence`** (`deployments/docker/compose.cadence.yaml`):

| Service | Role |
|---------|------|
| `cadence-postgres` | Dedicated Postgres 15 for Cadence only (not an application DB) |
| `cadence` | Frontend + matching + history + worker (auto-setup image) |
| `cadence-web` | UI over frontend **gRPC** (`cadence:7833`) |
| `cadence-register-domain` | One-shot CLI: register domain **`pravaha`**, retention 30 days |

Pinned images (bump deliberately):

- `postgres:15.10-alpine`
- `ubercadence/server:v1.4.5-auto-setup`
- `ubercadence/web:v4.0.18`
- `ubercadence/cli:v1.4.2` (latest versioned CLI; server is 1.4.5)

Host port offsets (avoid colliding with a local CosmosBDR / stock Cadence):

| Port | Host default | Container |
|------|-------------:|-----------|
| Frontend TChannel | `17933` | `7933` |
| Frontend gRPC | `17833` | `7833` |
| Cadence Web | `18088` | `8088` |
| Postgres | `15432` | `5432` |

Slice 1 does **not** add workers, workflows, or Cadence Prometheus scrape.
Later Go workers talk to `cadence:7933` in-cluster (TChannel) unless a gRPC
client is chosen.

## Consequences

- `make dev-up` does not start Cadence; `make dev-up-cadence` does.
- Extra RAM (~1–2 GB) and volume `cadence-postgres-data`.
- CosmosBDR’s unpinned `master-auto-setup` / `web:latest` / `cli:master` are
  **not** copied; Web `platform: linux/arm64` is omitted (v4.0.18 is multi-arch).
- Domain `samples-domain` is not used.

## Revisit when

- Worker client library (TChannel vs gRPC).
- Shared application Postgres vs dedicated Cadence DB.
- Production Cadence (Cassandra, Elasticsearch visibility, auth on Web).
