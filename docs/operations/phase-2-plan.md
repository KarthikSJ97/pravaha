# Phase 2 delivery plan

Goal: convert OSM raw units into normalized logical events and land them durably
(`PROJECT_CONTEXT.md` §14). **Regional Karnataka filtering is not a Phase 2 connector
concern** — parser consumes planet raw replication; curated regional scope is later.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADR 0008, normalized Kafka topic, OSM normalizer skeleton (consume raw, no parse) | Topic after `make dev-up`; normalizer metrics when worker on |
| **2** | OSM `.osc.gz` / OSC XML parser → envelope v1 | Unit tests on fixture diffs; publish to normalized topic |
| **3** | Parser checkpoint (separate from source checkpoint) | Restart without skip/duplicate at parser boundary (tests) |
| **4** | HDFS dev profile + batch sink (write, no offset link yet) | Committed files under dev volume; metrics |
| **5** | HDFS commit manifest + offset commit after finalize | Offset range maps to HDFS range (tests) |
| **6** | DLQ/quarantine + crash/replay tests | Phase 2 exit criteria in `PROJECT_CONTEXT.md` §14 |

Update [`README.md`](../../README.md) when Phase **2 exit criteria** are met.

## Scope notes

- **Input:** `pravaha.osm.raw.replication` (opaque diff bytes from Phase 1).
- **Output (Kafka):** `pravaha.osm.normalized.events` (envelope v1 JSON, slice 2+).
- **HDFS:** introduced slice 4+ per [ADR 0002](../architecture/adr/0002-docker-compose-topology.md).

## Slice 1 verification

```bash
make sync-env
make test
make dev-up
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep normalized
curl -s http://localhost:18083/readyz
curl -s http://localhost:18083/metrics | grep pravaha_osm_normalizer
```

With `PRAVAHA_OSM_NORMALIZER_WORKER_ENABLED=true` in `.env`, recreate
`osm-normalizer`; `pravaha_osm_normalizer_raw_messages_total` increases when the raw
topic receives data.

## Slice 2 verification

```bash
go test -race -count=1 ./src/processors/osm-normalizer/internal/osc/... ./src/processors/osm-normalizer/internal/consumer/...
```

With connector + normalizer workers enabled and replication flowing:

```bash
curl -s http://localhost:18083/metrics | grep events_published
# Kafbat → pravaha.osm.normalized.events (JSON envelope per primitive change)
```

Identity format: `osm:<replication_sequence>:<type>:<id>:v<version>:<action>`.

## Slice 3 verification

```bash
go test -race -count=1 ./src/processors/osm-normalizer/internal/parsercheckpoint/...
```

With worker enabled, parser state is persisted separately from the connector source
checkpoint:

```bash
docker compose -f deployments/docker/compose.yaml exec osm-normalizer \
  cat /var/lib/pravaha/osm-parser.checkpoint.json
```

After restarting `osm-normalizer`, offsets already in the checkpoint file should not
republish (`pravaha_osm_normalizer_checkpoint_skip_total` may increase). Offset gaps
surface as checkpoint errors, not silent skips.

## Slice 4 verification

```bash
go test -race -count=1 ./src/sinks/osm-hdfs/...
make sync-env
make dev-up
curl -s http://localhost:18084/readyz
curl -s http://localhost:18084/metrics | grep pravaha_osm_hdfs_sink
```

With `PRAVAHA_OSM_HDFS_SINK_WORKER_ENABLED=true` (and normalizer publishing to
`pravaha.osm.normalized.events`), recreate `osm-hdfs-sink` and confirm NDJSON
batches land on the dev volume:

```bash
docker compose -f deployments/docker/compose.yaml exec osm-hdfs-sink \
  find /hdfs/pravaha/normalized/osm -name '*.ndjson' | head
```

Optional Hadoop inspection profile (not required for the sink):

```bash
make dev-up-hdfs   # adds hdfs-namenode + hdfs-datanode profile
```

See [ADR 0010](../architecture/adr/0010-hdfs-dev-landing.md).

## Slice 5 verification

```bash
go test -race -count=1 ./src/sinks/osm-hdfs/internal/manifest/... \
  ./src/sinks/osm-hdfs/internal/commit/... \
  ./src/sinks/osm-hdfs/internal/sinkcheckpoint/...
make sync-env
```

With the hdfs sink worker enabled, each new batch should have a manifest and
`batch-<batch_id>.ndjson` path (slice 4 timestamp names may still exist from
earlier runs):

```bash
docker compose -f deployments/docker/compose.yaml exec osm-hdfs-sink \
  ls /hdfs/pravaha/metadata/manifests/normalized/osm | head
docker compose -f deployments/docker/compose.yaml exec osm-hdfs-sink \
  cat /hdfs/pravaha/metadata/checkpoints/osm-hdfs-sink.checkpoint.json
```

Pick a manifest and confirm `offset_ranges` match the linked `data_path`:

```bash
curl -s http://localhost:18084/metrics | grep -E 'manifests_committed|checkpoint_skip'
```

See [ADR 0011](../architecture/adr/0011-hdfs-commit-manifest.md).

## Slice 6 verification

```bash
go test -race -count=1 ./src/internal/quarantine/... \
  ./src/sinks/osm-hdfs/internal/commit/... \
  ./src/processors/osm-normalizer/internal/consumer/...
make sync-env
make test
```

Quarantine + crash/replay procedures: [phase-2-crash-replay.md](phase-2-crash-replay.md).

```bash
curl -s http://localhost:18083/metrics | grep pravaha_osm_normalizer_quarantine
curl -s http://localhost:18084/metrics | grep pravaha_osm_hdfs_sink_quarantine
```

Quarantine counters are registered at **0** when the worker is enabled (after rebuild).
They increase only when a record is quarantined. Run `make` targets one per line — do not
put shell `# comments` on the same line as `make` (Make treats `#` as a target).

When slice 6 passes, Phase **2** meets `PROJECT_CONTEXT.md` §14 exit criteria — update
[`README.md`](../../README.md) phase table to **Complete**.