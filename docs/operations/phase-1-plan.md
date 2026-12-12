# Phase 1 delivery plan

**Status: complete** (see [Phase 2 plan](phase-2-plan.md)).

Goal: fetch genuine OSM data and deliver it reliably to Kafka (`PROJECT_CONTEXT.md` §13).

## Exit criteria (met)

| Criterion | How we satisfy it |
|-----------|-------------------|
| Bootstrap from documented snapshot + verified incremental start | [osm-karnataka-bootstrap.md](osm-karnataka-bootstrap.md), align job |
| Replication without silent sequence skip | Cursor + tests (slices 3–4) |
| Restart without unaccounted gap | File checkpoint after Kafka ack (ADR 0007) |
| Duplicate publication detectable | Kafka keys / `pravaha-source-unit-id` headers |
| Live rate measured | Prometheus metrics on connector |

**Not in scope for Phase 1:** Karnataka-filtered events, parsing, or HDFS — planet raw bytes only.

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADRs 0004–0006, raw topic provisioning, Kafbat UI, `kafkatopics` constants | Topics exist after `make dev-up`; UI lists `pravaha.osm.raw.*` |
| **2** | OSM connector skeleton + config/metrics/health | `make build-osm`; `/readyz` OK without publishing |
| **3** | Replication reader + sequence validation + retries | Fetches diffs without silent skip (tests); **no Kafka produce** |
| **4** | Checkpoint store + Kafka producer + integration tests | Restart/idempotency rules tested; messages on `pravaha.osm.raw.replication` |
| **5** | Snapshot downloader + bootstrap alignment procedure | Documented Karnataka bootstrap path; `make osm-snapshot-download` |

Phase 1 README status is **Complete**. Phase 2 updates use [phase-2-plan.md](phase-2-plan.md).

## Slice 1 verification

```bash
make test
make dev-up
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
# expect pravaha.osm.raw.replication and pravaha.osm.raw.snapshot
```

Open http://localhost:18081 (Kafbat UI) → cluster `pravaha-dev` → Topics.

## Slice 2 verification

```bash
make build-osm
go test ./src/connectors/osm/...
curl -s http://localhost:18082/readyz   # after make dev-up
curl -s http://localhost:18082/metrics | grep pravaha_osm_worker_enabled
```

Readiness does not require Kafka produce. With `PRAVAHA_OSM_WORKER_ENABLED=false`
(default), `/readyz` passes when Kafka is reachable. Enabling the worker without
`PRAVAHA_OSM_REPLICATION_BASE_URL` makes `/readyz` fail (misconfiguration guard).

## Slice 3 verification

```bash
go test -race -count=1 ./src/connectors/osm/internal/replication/...
```

With worker enabled locally (mock or planet URL in `.env`), logs show `replication
cursor initialized` and `pravaha_osm_replication_fetch_total` increases. Cursor is
persists to `PRAVAHA_OSM_CHECKPOINT_PATH` after each successful Kafka ack (ADR 0007).

## Slice 4 verification

```bash
make sync-env
go test -race -count=1 ./src/connectors/osm/...
# optional with dev Kafka running (`make dev-up`; broker advertises localhost for host clients):
PRAVAHA_KAFKA_BROKERS=localhost:9092 go test -tags=integration -count=1 ./src/connectors/osm/internal/rawpublish/...
```

Set brokers **after** `osmconfig.SetTestEnv` in tests — the shared test helper clears them.

With worker enabled and planet URL:

```bash
make dev-up
curl -s http://localhost:18082/metrics | grep -E 'kafka_publish|checkpoint_sequence'
# Kafbat UI → pravaha.osm.raw.replication → growing message count
docker compose -f deployments/docker/compose.yaml exec osm-connector \
  cat /var/lib/pravaha/osm-replication.checkpoint.json
```

Restart connector (`docker compose ... up -d --force-recreate osm-connector`); sequence
should resume from checkpoint without skipping.

## Slice 5 verification

```bash
go test -race -count=1 ./src/connectors/osm/internal/snapshot/... ./src/connectors/osm/internal/bootstrap/... ./src/connectors/osm/internal/job/...
```

Documented procedure: [osm-karnataka-bootstrap.md](osm-karnataka-bootstrap.md).

With `make dev-up` and `.env` snapshot URLs set, a download job on the host needs
`PRAVAHA_KAFKA_BROKERS=localhost:9092` in `.env`. Run:

```bash
make sync-env
make osm-snapshot-download
```

Expect local manifest JSON and (if Kafka reachable) one record on
`pravaha.osm.raw.snapshot`. After setting bootstrap sequence, `make osm-bootstrap-align`
seeds the replication checkpoint.