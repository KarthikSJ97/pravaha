# Local development

## Prerequisites

- Go 1.23+ (see `go.mod`)
- Docker Engine and Compose v2
- Optional: `golangci-lint` for `make lint`
- `make`

Minimum resources for the **development** Compose profile: ~4 GB RAM free for
Kafka + observability stack.

## Configuration conventions

- **Required:** `deployments/docker/.env` must exist. First time: `cp .env.example .env`
  then `make sync-env`. After example changes: `make sync-env` again (keeps your
  Grafana password and other secrets).
- Full reference: [configuration.md](configuration.md).
- Never commit `.env`, credentials, or machine-specific paths.

## Run the platform service on the host

```bash
go run ./src
```

Defaults: listen `:8080`, JSON logs, `/healthz`, `/readyz`, `/metrics`.

Optional Kafka readiness checks:

```bash
export PRAVAHA_KAFKA_BROKERS=localhost:9092
export PRAVAHA_REQUIRE_KAFKA=true
go run ./src
```

## Run the development Compose profile

From the repository root:

```bash
make dev-up         # kafka, topics, kafbat-ui, platform, osm/github services, osm-normalizer, osm-hdfs-sink, prometheus, grafana
make dev-up-hdfs    # optional Hadoop 3 namenode/datanode profile (ADR 0010)
make dev-up-spark   # optional Spark local-mode profile (ADR 0014)
make dev-up-cadence # optional Cadence + Postgres + Web + worker (ADR 0017/0018)
make dev-up-query   # optional Hive Metastore + Trino (ADR 0024)
make dev-status
make dev-down
```

Endpoints (host):

| Service    | URL |
|------------|-----|
| Platform   | http://localhost:18080/healthz (override with `PRAVAHA_PLATFORM_HOST_PORT`) |
| Prometheus | http://localhost:9090 |
| Grafana    | http://localhost:13000 (admin / see `.env`) |
| Kafka      | `localhost:9092` |
| Kafbat UI  | http://localhost:18081 (override with `KAFKA_UI_HOST_PORT`) |
| OSM connector | http://localhost:18082/readyz (`PRAVAHA_OSM_CONNECTOR_HOST_PORT`) |
| GitHub connector | http://localhost:18094/readyz (`PRAVAHA_GITHUB_CONNECTOR_HOST_PORT`) |
| GitHub normalizer | http://localhost:18095/readyz (`PRAVAHA_GITHUB_NORMALIZER_HOST_PORT`) |
| GitHub HDFS sink | http://localhost:18096/readyz (`PRAVAHA_GITHUB_HDFS_SINK_HOST_PORT`) |
| OSM normalizer | http://localhost:18083/readyz (`PRAVAHA_OSM_NORMALIZER_HOST_PORT`) |
| OSM HDFS sink | http://localhost:18084/readyz (`PRAVAHA_OSM_HDFS_SINK_HOST_PORT`) |
| Cadence Web | http://localhost:18088 (`CADENCE_WEB_HOST_PORT`; `make dev-up-cadence`) |
| Cadence worker | http://localhost:18087/readyz (`PRAVAHA_CADENCE_WORKER_HOST_PORT`) |
| Spark submit gateway | http://localhost:18089/healthz (`SPARK_SUBMIT_HOST_PORT`; `make dev-up-spark`) |
| Spark History Server | http://localhost:18090 (`SPARK_HISTORY_HOST_PORT`; completed `spark-submit` jobs) |
| Trino UI | https://localhost:18091/ui/ (`TRINO_HOST_PORT`; `make dev-up-query`; user `TRINO_USER` / `TRINO_PASSWORD`; self-signed — use https://, not http://) |
| Grafana | http://localhost:13000 (`GRAFANA_HOST_PORT`; admin + `GRAFANA_ADMIN_PASSWORD`; dashboard **Pravaha ingestion by source**) |
| Dual-source smoke | `make dev-smoke-dual-source` (OSM + GitHub `/readyz` and `source=` metrics) |

### Persistent data

Kafka, HDFS dev landing files, Prometheus,
and (when the Cadence profile is used) Cadence Postgres
use named volumes (`kafka-data`, `hdfs-data`, `prometheus-data`,
`grafana-data`, `cadence-postgres-data`, `spark-events`, `hive-postgres-data`,
`hive-warehouse`). OSM/GitHub connector and normalizer **checkpoints, snapshots, and
quarantine** live under repo **`data/`**, bind-mounted as `/var/lib/pravaha`
(`PRAVAHA_LOCAL_DATA_DIR` in `.env.example`). Connector and normalizer entrypoints
prepare `/var/lib/pravaha` for UID **65532** before dropping privileges; the HDFS sink entrypoint `chown`s
`PRAVAHA_HDFS_DEV_ROOT` (default `/hdfs`). If you see `permission denied` on
`*.checkpoint.json.tmp`, rebuild both images and recreate services, or run once as root:
`docker compose exec -u root osm-normalizer chown -R 65532:65532 /var/lib/pravaha`.

Restarting containers with
`make dev-down` / `make dev-up` **without** `dev-reset-volumes` keeps broker log
segments, replication checkpoint files, and metrics TSDB data.

Destructive reset (deletes volumes):

```bash
make dev-reset-volumes   # sets PRAVAHA_CONFIRM_DESTROY=yes internally
```

## Build and test

```bash
make build
make test
make vet
make lint    # requires golangci-lint
```

## Phase map

- **Phase 0** — platform skeleton, observability, CI (complete).
- **Phase 1 slice 1** — raw OSM Kafka topics + Kafbat UI (see [phase-1-plan.md](phase-1-plan.md)).
- **Phase 1 slice 2** — OSM connector skeleton (`src/connectors/osm`); worker off by default.
- **Phase 1 slices 3–4** — replication fetch, checkpoints, Kafka produce.
- **Phase 1** — complete (see [phase-1-plan.md](phase-1-plan.md)).
- **Phase 2 slice 1** — normalized topic + `osm-normalizer` consumer skeleton ([phase-2-plan.md](phase-2-plan.md)).
- **Phase 5 slice 1** — Cadence Compose profile ([phase-5-plan.md](phase-5-plan.md), [cadence.md](cadence.md)).
- **Phase 5 slice 2** — Go worker on task list `pravaha-lifecycle` ([ADR 0018](../architecture/adr/0018-cadence-go-worker.md)).
- **Phase 5 slice 4** — `ReplayWorkflow` ([ADR 0019](../architecture/adr/0019-cadence-replay-workflow.md)).
- **Phase 5 slice 5** — `SparkETLWorkflow` ([ADR 0020](../architecture/adr/0020-cadence-spark-etl-workflow.md)).
- **Phase 5 slice 6** — `ReconcileWorkflow` ([ADR 0021](../architecture/adr/0021-cadence-reconcile-workflow.md)).
- **Phase 5 slice 7** — `CompactWorkflow` + `RetentionWorkflow` ([ADR 0022](../architecture/adr/0022-cadence-compact-retention.md)).
- **Phase 5 slice 3 / 8** — `SnapshotWorkflow` + resume/retry tests ([ADR 0023](../architecture/adr/0023-cadence-snapshot-workflow.md), [phase-5-exit-criteria.md](phase-5-exit-criteria.md)). Phase 5 **Complete**.
- **Phase 6** — Hive Metastore + Trino (`make dev-up-query`, [query.md](query.md)); table
  registration, examples, ops lineage ([phase-6-plan.md](phase-6-plan.md),
  [phase-6-exit-criteria.md](phase-6-exit-criteria.md)). Phase 6 **Complete**.
- **Phase 7** — GitHub public events ([phase-7-plan.md](phase-7-plan.md)); slice 1 = ADR + Kafka topics.

See [deployment.md](deployment.md) for the distributed-test profile,
[phase-0-pr-plan.md](phase-0-pr-plan.md), [phase-1-plan.md](phase-1-plan.md), and
[phase-2-plan.md](phase-2-plan.md).