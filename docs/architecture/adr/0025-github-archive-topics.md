# ADR 0025: GitHub Archive feed and Kafka topics (Phase 7)

## Status

Accepted (Phase 7 — slice 1)

## Context

Phase 7 adds a second **genuine** public source to prove the platform is not OSM-specific
(`PROJECT_CONTEXT.md` §3.2, §6.3). OSM uses opaque replication bytes on
`pravaha.osm.raw.*` and envelope v1 on `pravaha.osm.normalized.events` (ADRs 0004, 0008).

GitHub public activity is available as [GitHub Archive](https://www.gharchive.org/) hourly
files: `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`. Each file is gzip-compressed
**newline-delimited JSON**; each line is one GitHub event with a string `id` and
`created_at` timestamp.

**Coverage limits:** GH Archive reflects the public Events API stream historically
available to archive projects; it is not all GitHub activity and may omit or delay
events. Document source terms and retention at connector operations time; do not
benchmark it as “all of GitHub.”

## Options

1. **Whole-archive raw topic** — one Kafka message per `.json.gz` file (opaque bytes).
2. **Per-event raw topic** — one message per decompressed JSON line (GitHub event object).
3. **Dual raw topics** — archive files plus parsed events.

## Decision

- **Source feed:** GitHub Archive hourly NDJSON (option 2 for raw Kafka).
- **Topics (live dev defaults):**
  - `pravaha.github.raw.events` — UTF-8 bytes of a **single** GH Archive JSON event
    (one NDJSON line, not the whole file).
  - `pravaha.github.normalized.events` — envelope v1 JSON (`source=github`), Phase 7
    slice 6+; created now for contract stability (same pattern as ADR 0008).
- **Pattern:** `pravaha.<source>.<layer>.<stream>` (ADR 0004).
- **Dev defaults:** 6 partitions each, RF 1; provisioned in `kafka-init` via
  `init-topics.sh`.
- **Producer partition key:** GitHub event `id` when present; stable string for ordering
  per event id. Global hour ordering is **not** implied across partitions; retain
  archive hour / path in connector metadata and checkpoint (slice 3+).
- **Source checkpoint (connector — slice 3+):** progress by **archive hour**
  (`YYYY-MM-DD-H`), independent of OSM replication sequence (ADR 0007 does not apply).
- **Normalizer checkpoint (slice 6+):** Kafka offsets on `pravaha.github.raw.events`,
  separate consumer group from the connector.
- **Replay isolation (Phase 7 slice 8+):** per [ADR 0013](0013-replay-namespace-isolation.md),
  replay topics are **not** created by default `kafka-init`:
  - `pravaha.replay.<run_id>.github.raw.events`
  - `pravaha.replay.<run_id>.github.normalized.events`
- **HDFS layout (slice 7+):** under dev lake root, `.../raw/github/archive/` and
  `.../normalized/github/event_date=YYYY-MM-DD/` per `PROJECT_CONTEXT.md` §9.

Canonical topic strings live in `src/internal/kafkatopics` and must match
`deployments/docker/config/kafka/init-topics.sh` and `.env.example`.

## Consequences

- Connector decompresses hourly archives and publishes one record per event to raw Kafka.
- Normalizer is the only writer to `pravaha.github.normalized.events` in the GitHub path.
- OSM and GitHub can run concurrently with unrelated checkpoints and topics.

## Revisit when

- Alternative live feed (e.g. polling public API) — new stream name under `raw.*`.
- Schema registry / binary wire format (ADR 0003).
- Replay runner creates GitHub replay topics (slice 8).