# Configuration

Runtime settings use environment variables with the prefix **`PRAVAHA_`**.
For Docker Compose dev, keep **`deployments/docker/.env`** in sync with
[`.env.example`](../../deployments/docker/.env.example) (never commit `.env`).

```bash
make sync-env   # merge new keys from .env.example; keeps your local secrets
```

**Maintainers / agents:** whenever `.env.example` gains or changes keys, run
`make sync-env` and commit **only** `.env.example`. Tell the developer if any
**secret** still needs a local value (see `PRESERVE_SECRETS` in
`scripts/sync-env.sh`: `GRAFANA_ADMIN_PASSWORD`, `TRINO_PASSWORD`).

Compose passes `.env` to Pravaha services via `env_file` and maps per-service
`PRAVAHA_SERVICE_NAME` / `PRAVAHA_HTTP_ADDR` from service-specific keys in that file.

## Required variables (Go services)

| Variable | Used by | Description |
|----------|---------|-------------|
| `PRAVAHA_SERVICE_NAME` | platform, osm, normalizer, hdfs sink, cadence-worker | Set by Compose from `PRAVAHA_PLATFORM_SERVICE_NAME`, `PRAVAHA_OSM_CONNECTOR_SERVICE_NAME`, `PRAVAHA_OSM_NORMALIZER_SERVICE_NAME`, `PRAVAHA_OSM_HDFS_SINK_SERVICE_NAME`, or `PRAVAHA_CADENCE_WORKER_SERVICE_NAME` |
| `PRAVAHA_HTTP_ADDR` | platform, osm, normalizer, hdfs sink | Listen address; mapped from `PRAVAHA_*_HTTP_ADDR` in `.env` |
| `PRAVAHA_SHUTDOWN_TIMEOUT` | all | Graceful shutdown window (e.g. `15s`) |
| `PRAVAHA_LOG_LEVEL` | all | `debug`, `info`, `warn`, `error` |
| `PRAVAHA_LOG_FORMAT` | all | `json` or `text` |
| `PRAVAHA_REQUIRE_KAFKA` | all | If `true`, `/readyz` checks Kafka brokers |
| `PRAVAHA_KAFKA_BROKERS` | all | Comma-separated list; required when `REQUIRE_KAFKA=true` |

### OSM connector only

| Variable | Description |
|----------|-------------|
| `PRAVAHA_OSM_RAW_TOPIC` | Kafka raw replication topic |
| `PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC` | Raw snapshot topic (topic init + future snapshot path) |
| `PRAVAHA_OSM_POLL_INTERVAL` | Worker poll interval (e.g. `60s`) |
| `PRAVAHA_OSM_WORKER_ENABLED` | `true` / `false` |
| `PRAVAHA_OSM_REPLICATION_BASE_URL` | Planet replication base URL; required if worker enabled |
| `PRAVAHA_OSM_HTTP_TIMEOUT` | HTTP client timeout per request |
| `PRAVAHA_OSM_FETCH_MAX_ATTEMPTS` | Retries for 5xx / network errors |
| `PRAVAHA_OSM_FETCH_RETRY_BASE_DELAY` | Linear backoff base (× attempt) |
| `PRAVAHA_OSM_REPLICATION_MAX_BATCH` | Max diffs fetched per poll tick |
| `PRAVAHA_OSM_REPLICATION_TAIL_ON_START` | `true` = start at current head (no backlog) |
| `PRAVAHA_OSM_REPLICATION_START_SEQUENCE` | Required when tail_on_start=false |
| `PRAVAHA_METRIC_OSM_WORKER_ENABLED` | Gauge: worker enabled |
| `PRAVAHA_METRIC_OSM_REPLICATION_*` | Gauges/counters for sequence, fetch, errors, gaps |
| `PRAVAHA_OSM_CHECKPOINT_PATH` | File path for last accepted replication sequence; required if worker enabled |
| `PRAVAHA_OSM_KAFKA_CLIENT_ID` | Kafka producer client id |
| `PRAVAHA_OSM_KAFKA_REQUIRED_ACKS` | `all`, `1`, or `0` |
| `PRAVAHA_METRIC_OSM_KAFKA_PUBLISH_*` | Publish success/error counters |
| `PRAVAHA_METRIC_OSM_CHECKPOINT_SEQUENCE` | Gauge: last checkpointed sequence |
| `PRAVAHA_OSM_RAW_SNAPSHOT_TOPIC` | Kafka topic for snapshot manifest units |
| `PRAVAHA_OSM_SNAPSHOT_*` | Snapshot download paths, Geofabrik URL, job mode (`download` / `align`) |
| `PRAVAHA_OSM_BOOTSTRAP_*` | Replication join sequence, alignment file, verified flag |

See [osm-karnataka-bootstrap.md](osm-karnataka-bootstrap.md).

### OSM normalizer only (Phase 2)

| Variable | Description |
|----------|-------------|
| `PRAVAHA_OSM_NORMALIZED_TOPIC` | Normalized envelope topic (ADR 0008) |
| `PRAVAHA_OSM_NORMALIZER_RAW_TOPIC` | Consume from raw replication topic |
| `PRAVAHA_OSM_NORMALIZER_CONSUMER_GROUP` | Kafka consumer group id |
| `PRAVAHA_OSM_NORMALIZER_WORKER_ENABLED` | `true` / `false` — raw consume loop (parse in slice 2+) |
| `PRAVAHA_METRIC_OSM_NORMALIZER_*` | Worker gauge, raw/processed counters, parse/publish errors |
| `PRAVAHA_OSM_NORMALIZER_KAFKA_*` | Producer client id and required acks for normalized topic |
| `PRAVAHA_OSM_NORMALIZER_CHECKPOINT_PATH` | Parser checkpoint file; required if normalizer worker enabled |
| `PRAVAHA_OSM_NORMALIZER_QUARANTINE_PATH` | Raw parse quarantine directory; required if worker enabled |
| `PRAVAHA_QUARANTINE_MAX_PAYLOAD_BYTES` | Max raw bytes embedded in quarantine JSON (shared) |
| `PRAVAHA_METRIC_OSM_NORMALIZER_QUARANTINE_TOTAL` | Counter for quarantined raw units |

### OSM HDFS sink only (Phase 2 slice 4)

| Variable | Description |
|----------|-------------|
| `PRAVAHA_OSM_HDFS_SINK_NORMALIZED_TOPIC` | Consume from normalized envelope topic |
| `PRAVAHA_OSM_HDFS_SINK_CONSUMER_GROUP` | Kafka consumer group id |
| `PRAVAHA_OSM_HDFS_SINK_WORKER_ENABLED` | `true` / `false` — batch + land loop |
| `PRAVAHA_HDFS_DEV_ROOT` | Landing root on volume (default `/hdfs` in Compose) |
| `PRAVAHA_OSM_HDFS_SINK_BATCH_MAX_RECORDS` | Flush when record count reached |
| `PRAVAHA_OSM_HDFS_SINK_BATCH_MAX_BYTES` | Flush when batch bytes reached |
| `PRAVAHA_METRIC_OSM_HDFS_SINK_*` | Worker gauge, batches/manifests/records committed, land/consume errors |
| `PRAVAHA_OSM_HDFS_SINK_CHECKPOINT_PATH` | Sink checkpoint file; required if worker enabled (ADR 0011) |
| `PRAVAHA_OSM_HDFS_SINK_QUARANTINE_PATH` | Invalid envelope quarantine on hdfs volume |
| `PRAVAHA_METRIC_OSM_HDFS_SINK_QUARANTINE_TOTAL` | Counter for quarantined normalized records |

## Compose / infrastructure (.env)

| Variable | Description |
|----------|-------------|
| `KAFKA_BOOTSTRAP` | Broker address for init script and Kafbat UI |
| `PRAVAHA_OSM_RAW_PARTITIONS` | Partition count for OSM raw topics |
| `PRAVAHA_OSM_NORMALIZED_PARTITIONS` | Partition count for normalized topic |
| `PRAVAHA_OSM_NORMALIZED_TOPIC` | Created by `kafka-init` |
| `PRAVAHA_KAFKA_REPLICATION_FACTOR` | Topic RF in dev (1 for single broker) |
| `KAFKA_UI_CLUSTER_NAME` | Label in Kafbat UI |
| `GRAFANA_ADMIN_PASSWORD` | Grafana admin password |
| `*_HOST_PORT` | Host port mappings (see `.env.example`) |
| `CADENCE_DOMAIN` | Cadence domain registered by the `cadence` profile (default `pravaha`) |
| `CADENCE_POSTGRES_USER` / `CADENCE_POSTGRES_PASSWORD` | Dedicated Cadence Postgres (local-dev only) |
| `CADENCE_FRONTEND_HOST_PORT` | Host map for frontend TChannel (`7933` in-cluster) |
| `CADENCE_GRPC_HOST_PORT` | Host map for frontend gRPC (`7833`; Cadence Web) |
| `CADENCE_WEB_HOST_PORT` | Cadence Web UI (default `18088`) |
| `PRAVAHA_CADENCE_HOST` / `PRAVAHA_CADENCE_PORT` | Cadence frontend TChannel (host `localhost:17933`; Compose worker uses `cadence:7933`) |
| `PRAVAHA_CADENCE_DOMAIN` | Domain (`pravaha`) |
| `PRAVAHA_CADENCE_TASK_LIST` | Worker task list (`pravaha-lifecycle`) |
| `PRAVAHA_CADENCE_WORKER_ENABLED` | `true` / `false` — poll the task list |
| `PRAVAHA_CADENCE_CLIENT_NAME` | TChannel client identity |
| `PRAVAHA_CADENCE_MAX_CONCURRENT_ACTIVITIES` | Worker activity concurrency cap |
| `PRAVAHA_METRIC_CADENCE_WORKER_ENABLED` | Gauge name for worker enabled |
| `PRAVAHA_SPARK_SUBMIT_URL` | Spark submit gateway (host `http://localhost:18089`; Compose worker uses `http://spark-dev:18089`) |
| `SPARK_SUBMIT_HOST_PORT` | Host map for the spark-dev submit gateway (`18089` in-cluster) |
| `SPARK_HISTORY_HOST_PORT` | Spark History Server UI (default `18090`) |
| `TRINO_HOST_PORT` | Trino HTTPS / UI (default `18091` → container `8443`) |
| `HIVE_METASTORE_HOST_PORT` | Hive Metastore Thrift (default `18092`) |
| `HIVE_POSTGRES_HOST_PORT` | Dedicated Hive Metastore Postgres (default `15433`) |
| `HIVE_METASTORE_POSTGRES_USER` / `HIVE_METASTORE_POSTGRES_PASSWORD` / `HIVE_METASTORE_POSTGRES_DB` | Hive Metastore database (local-dev only; not Cadence Postgres) |
| `TRINO_USER` / `TRINO_PASSWORD` | Trino UI and CLI login (file auth + self-signed HTTPS in Compose) |

## Metrics

- **`service` label** on HTTP metrics comes from `PRAVAHA_SERVICE_NAME` (not hard-coded).
- **Gauge names** for connector state come from `PRAVAHA_METRIC_OSM_WORKER_ENABLED`.
- **HTTP metric names** (`pravaha_http_requests_total`) are stable instrumentation identifiers (not deployment config).

## Local `go run` without Compose

Export variables from `.env` or use:

```bash
set -a && source deployments/docker/.env && set +a
export PRAVAHA_SERVICE_NAME=platform PRAVAHA_HTTP_ADDR=:8080
go run ./src
```

For the OSM connector, set `PRAVAHA_SERVICE_NAME` from `PRAVAHA_OSM_CONNECTOR_SERVICE_NAME` and all OSM variables from `.env`.

For the OSM normalizer, map `PRAVAHA_OSM_NORMALIZER_SERVICE_NAME` → `PRAVAHA_SERVICE_NAME` and normalizer variables from `.env`.

For the OSM HDFS sink, map `PRAVAHA_OSM_HDFS_SINK_SERVICE_NAME` → `PRAVAHA_SERVICE_NAME` and sink variables from `.env`.

## Tests

Unit tests call `config.SetTestEnv` / `osmconfig.SetTestEnv`; they do not rely on `.env` on disk.