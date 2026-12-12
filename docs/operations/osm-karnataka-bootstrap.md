# OSM Karnataka bootstrap procedure

Initial geographic scope per `PROJECT_CONTEXT.md` §3.1 and [ADR 0006](../architecture/adr/0006-osm-bootstrap-alignment.md).
Phase 1 stores the regional **PBF on disk** and publishes a **manifest** to
`pravaha.osm.raw.snapshot`; full PBF parsing and HDFS landings are Phase 2+.

## Snapshot source (documented default)

| Field | Value |
|-------|--------|
| Provider | Geofabrik |
| Extract | Karnataka |
| URL | `https://download.geofabrik.de/asia/india/karnataka-latest.osm.pbf` |
| Scope label | `Karnataka, IN` |

Geofabrik rebuilds extracts on a schedule. Record the page “last modified” time
when you download; it is an **hint only** — not replication sequence metadata.

## Paths (development Compose)

| Purpose | Env variable | Default in container |
|---------|--------------|----------------------|
| PBF file | `PRAVAHA_OSM_SNAPSHOT_DATA_PATH` | `/var/lib/pravaha/snapshots/karnataka-latest.osm.pbf` |
| Provenance | `PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH` | `/var/lib/pravaha/snapshots/karnataka.manifest.json` |
| Alignment record | `PRAVAHA_OSM_BOOTSTRAP_ALIGNMENT_PATH` | `/var/lib/pravaha/snapshots/karnataka.alignment.json` |
| Replication checkpoint | `PRAVAHA_OSM_CHECKPOINT_PATH` | `/var/lib/pravaha/osm-replication.checkpoint.json` |

Data lives on the `osm-checkpoint` volume (`deployments/docker/compose.yaml`).

## Step 1 — Download snapshot

1. Set in `deployments/docker/.env` (see `.env.example`):
   - `PRAVAHA_OSM_SNAPSHOT_SOURCE_URL` (Geofabrik URL above)
   - `PRAVAHA_OSM_SNAPSHOT_DATA_PATH`, `PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH`
   - `PRAVAHA_OSM_SNAPSHOT_GEOGRAPHIC_SCOPE=Karnataka, IN`
   - `PRAVAHA_KAFKA_BROKERS` for manifest publish (host: `localhost:9092` after `make dev-up`)

2. On the **host** (not in Docker), point paths at a writable directory, e.g.
   `PRAVAHA_OSM_SNAPSHOT_DATA_PATH=./data/snapshots/karnataka-latest.osm.pbf` and
   matching manifest/alignment paths under `./data/snapshots/`.

3. Run the one-shot job (from repo root):

```bash
make osm-snapshot-download
```

Or align-only later:

```bash
make osm-bootstrap-align
```

Inside the connector container, use the `/var/lib/pravaha/snapshots/…` paths from
`.env.example` (volume `osm-checkpoint`).

Jobs load `deployments/docker/.env`, map connector service env, and set
`PRAVAHA_OSM_SNAPSHOT_JOB_MODE`.

## Step 2 — Choose replication start sequence

Regional PBF does **not** embed planet replication sequence. Before claiming
gap-free continuity:

1. Note snapshot download time (manifest `downloaded_at`).
2. Open the planet replication feed you will use (e.g. minute):
   `https://planet.openstreetmap.org/replication/minute/state.txt`
3. Inspect neighbouring `sequenceNumber` / `timestamp` pairs in the replication
   directory or via published state history until you pick a **starting sequence**
   `S` that is **at or after** the extract’s effective OSM state for your
   procedure.
4. Record the matching `state.txt` timestamp in
   `PRAVAHA_OSM_BOOTSTRAP_REPLICATION_STATE_TIMESTAMP`.

Until you complete this verification, keep `PRAVAHA_OSM_BOOTSTRAP_VERIFIED=false`
(continuity claim `not_verified` in the alignment file).

## Step 3 — Apply alignment (checkpoint seed)

Set:

```bash
PRAVAHA_OSM_BOOTSTRAP_REPLICATION_SEQUENCE=<S>
PRAVAHA_OSM_BOOTSTRAP_REPLICATION_STATE_TIMESTAMP=<state.txt timestamp>
PRAVAHA_OSM_BOOTSTRAP_VERIFIED=true   # only after you accept the procedure
```

Run:

```bash
make osm-bootstrap-align
```

This writes `karnataka.alignment.json` and seeds the source checkpoint to
`S-1` (last accepted sequence). It **refuses** to move an existing checkpoint
backwards.

Alternatively set `PRAVAHA_OSM_BOOTSTRAP_APPLY_ON_DOWNLOAD=true` to align
immediately after download (same validation rules).

## Step 4 — Incremental replication

1. Set `PRAVAHA_OSM_REPLICATION_BASE_URL` to the planet feed URL.
2. Set `PRAVAHA_OSM_WORKER_ENABLED=true`.
3. Prefer `PRAVAHA_OSM_REPLICATION_TAIL_ON_START=false` when a checkpoint exists
   (checkpoint wins on restart per ADR 0007).
4. `make dev-up` — verify metrics and `pravaha.osm.raw.replication` in Kafbat UI.

## Limitations (explicit)

- This bootstrap does **not** prove spatial completeness of Karnataka; geographic
  correctness rules in `PROJECT_CONTEXT.md` apply to curated regional datasets in
  later phases.
- Duplicate Kafka messages remain possible across crash windows; detect via
  `pravaha-source-unit-id` headers (ADR 0007).