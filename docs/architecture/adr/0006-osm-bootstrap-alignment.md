# ADR 0006: OSM snapshot and replication alignment (initial)

## Status

Accepted (Phase 1 — slice 1 strategy; slice 5 downloader + alignment jobs)

## Context

`PROJECT_CONTEXT.md` §3.1 requires a regional bootstrap (initial scope: **Karnataka**)
and forward replication without silent sequence gaps. Snapshot extract metadata and
replication sequence must align before claiming gap-free continuity.

## Options

1. **Planet replication only** — download full planet snapshot (too heavy for initial dev).
2. **Regional extract + independent replication** — risk of misaligned sequence.
3. **Regional extract + documented replication join procedure** — validate sequence/state before live incremental.

## Decision (initial)

- **Snapshot:** Use a documented **Geofabrik** (or equivalent) regional PBF extract
  for bootstrap (initial program scope **Karnataka**; dev default **Southern Zone**
  when no standalone Karnataka extract is published — see
  [osm-karnataka-bootstrap.md](../../operations/osm-karnataka-bootstrap.md));
  record extract URL, download time, and file checksum in connector metadata.
- **Replication:** Consume **OpenStreetMap planet replication** (`minute`/`hour` diffs per
  chosen feed) as the canonical incremental source for Phase 1 connector development.
- **Alignment:** Before advancing the source checkpoint into live replication, the connector
  must record a **verified starting sequence** consistent with the snapshot timestamp /
  documented procedure. If the regional extract cannot expose sufficient replication
  metadata, run an explicit **reconciliation/bootstrap** step and document limitations
  (no claim of gap-free continuity until verified).
- **Correctness scope:** Phase 1 slice 1 does **not** implement downloader/checkpoint logic;
  this ADR locks the strategy for upcoming slices.

## Consequences

- Early benchmarks may use replication parsing without full regional filtering correctness
  (`PROJECT_CONTEXT.md` geographic correctness rule applies to curated regional datasets later).
- Sequence gaps must surface as metrics/errors, never silent skip.

## Revisit when

- A Karnataka-only extract mirror is chosen (update `PRAVAHA_OSM_SNAPSHOT_SOURCE_URL`).
- Regional replication feeds or third-party mirrors are evaluated.