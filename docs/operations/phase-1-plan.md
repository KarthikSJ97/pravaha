# Phase 1 delivery plan

Goal: fetch genuine OSM data and deliver it reliably to Kafka (`PROJECT_CONTEXT.md` §13).

## Slices

| Slice | Scope | Done when |
|-------|--------|-----------|
| **1** | ADRs 0004–0006, raw topic provisioning, Kafbat UI, `kafkatopics` constants | Topics exist after `make dev-up`; UI lists `pravaha.osm.raw.*` |
| **2** | OSM connector skeleton + config/metrics/health | Binary builds; readiness independent of publish |
| **3** | Replication reader + sequence validation + retries | Fetches diffs without silent skip (tests) |
| **4** | Checkpoint store + Kafka producer + integration tests | Restart/idempotency rules tested |
| **5** | Snapshot downloader + bootstrap alignment procedure | Documented Karnataka bootstrap path |

Update [`README.md`](../../README.md) status table only when Phase **1 exit criteria** are met.

## Slice 1 verification

```bash
make test
make dev-up
docker compose -f deployments/docker/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
# expect pravaha.osm.raw.replication and pravaha.osm.raw.snapshot
```

Open http://localhost:18081 (Kafbat UI) → cluster `pravaha-dev` → Topics.