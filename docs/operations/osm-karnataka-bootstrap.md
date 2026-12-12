# OSM Karnataka bootstrap procedure

Initial geographic scope per `PROJECT_CONTEXT.md` §3.1 and [ADR 0006](../architecture/adr/0006-osm-bootstrap-alignment.md).
Phase 1 stores the regional **PBF on disk** and publishes a **manifest** to
`pravaha.osm.raw.snapshot`; full PBF parsing and HDFS landings are Phase 2+.

## Snapshot source (documented default)

**Program scope** is Karnataka (`PROJECT_CONTEXT.md` §3.1). **Geofabrik** (2025+)
no longer lists a standalone `karnataka-latest.osm.pbf`; the documented dev
bootstrap uses India **Southern Zone** (superset including Karnataka).

| Field | Value |
|-------|--------|
| Provider | Geofabrik |
| Extract | Southern Zone (India) |
| URL | `https://download.geofabrik.de/asia/india/southern-zone/southern-zone-latest.osm.pbf` |
| Scope label (`PRAVAHA_OSM_SNAPSHOT_GEOGRAPHIC_SCOPE`) | `"Southern Zone, IN"` |

On-disk artifact names (`karnataka-latest.osm.pbf`, `karnataka.manifest.json`) stay
for Cadence `REGION=karnataka` and existing volume paths — they are **bootstrap
ids**, not a claim that the PBF is Karnataka-only.

Geofabrik rebuilds extracts on a schedule. Record the page “last modified” time
when you download; it is an **hint only** — not replication sequence metadata.
Verify the URL on [Geofabrik India](https://download.geofabrik.de/asia/india.html)
before production use.

## Paths (development Compose)

| Purpose | Env variable | Default in container |
|---------|--------------|----------------------|
| PBF file | `PRAVAHA_OSM_SNAPSHOT_DATA_PATH` | `/var/lib/pravaha/snapshots/karnataka-latest.osm.pbf` |
| Provenance | `PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH` | `/var/lib/pravaha/snapshots/karnataka.manifest.json` |
| Alignment record | `PRAVAHA_OSM_BOOTSTRAP_ALIGNMENT_PATH` | `/var/lib/pravaha/snapshots/karnataka.alignment.json` |
| Replication checkpoint | `PRAVAHA_OSM_CHECKPOINT_PATH` | `/var/lib/pravaha/osm-replication.checkpoint.json` |

Dev Compose **bind-mounts** repo `data/` as `/var/lib/pravaha` (see `PRAVAHA_LOCAL_DATA_DIR`
in `.env.example`) so host `make osm-snapshot-download` / `make osm-bootstrap-align` and the
`osm-connector` container share the same files without `docker compose cp`.

## Step 1 — Download snapshot

1. Set in `deployments/docker/.env` (see `.env.example`):
   - `PRAVAHA_OSM_SNAPSHOT_SOURCE_URL` (Geofabrik URL above)
   - `PRAVAHA_OSM_SNAPSHOT_DATA_PATH`, `PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH`
   - `PRAVAHA_OSM_SNAPSHOT_GEOGRAPHIC_SCOPE="Southern Zone, IN"` (quotes required if the value contains commas)
   - `PRAVAHA_KAFKA_BROKERS` — Compose uses `kafka:9092`; host `make osm-snapshot-download`
     remaps that to `localhost:9092` when snapshot paths use the host remap (requires `make dev-up`)

2. On the **host**, `make osm-snapshot-download` runs `go run` locally. If `.env`
   uses container paths (`/var/lib/pravaha/…`), `osm-snapshot-job.sh` maps them to the
   same **`data/`** tree the containers mount.

3. Run the one-shot job (from repo root):

```bash
make osm-snapshot-download
```

Or align-only later:

```bash
make osm-bootstrap-align
```

Container paths stay `/var/lib/pravaha/snapshots/…` in `.env`; on disk they are
`data/snapshots/…` at the repo root.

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

- The default PBF is **Southern Zone**, not a Karnataka clip; spatial filtering for
  Karnataka is a **later curated-phase** concern (Spark/Gold), not Phase 1 ingest.
- This bootstrap does **not** prove spatial completeness of any sub-region; geographic
  correctness rules in `PROJECT_CONTEXT.md` apply to curated regional datasets in
  later phases.
- Duplicate Kafka messages remain possible across crash windows; detect via
  `pravaha-source-unit-id` headers (ADR 0007).