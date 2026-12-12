# Deployment profiles

Container assets live under `deployments/docker/`. Image versions are pinned in
Compose files; update deliberately with ADR/release notes when bumping.

## Development profile (`compose.yaml`)

**Purpose:** single-machine feature development and integration tests for the
active phase.

**Includes (Phase 0):**

- `platform` — Go skeleton with health, readiness, Prometheus metrics
- `kafka` — single KRaft broker with persistent volume
- `prometheus`, `grafana` — scrape metrics; Grafana loads Prometheus + **Pravaha ingestion by source** from `config/grafana/`

**Health:** Kafka and platform expose Compose health checks. Platform readiness
optionally verifies TCP connectivity to configured brokers.

**Includes (Phase 2 slice 4):**

- `osm-hdfs-sink` — consumes normalized events, lands NDJSON batches on volume
  `hdfs-data` at `PRAVAHA_HDFS_DEV_ROOT` (filesystem backend; see ADR 0010)
- Optional `compose.hdfs.yaml` + `make dev-up-hdfs` — Hadoop namenode/datanode profile

**Includes (Phase 4):**

- Optional `compose.spark.yaml` + `make dev-up-spark` — Spark local-mode on `hdfs-data`
  (Phase 5 slice 5: `spark-dev` also serves the Compose-only submit gateway on
  `18089` for `SparkETLWorkflow`; `make spark-osm-*` still uses `compose run`).
  Spark History Server is http://localhost:18090 (`spark-history`).

**Includes (Phase 5 slice 1):**

- Optional `compose.cadence.yaml` + `make dev-up-cadence` — Postgres, Cadence server,
  Cadence Web, domain `pravaha` (ADR 0017), and `cadence-worker` (ADR 0018).
  Not on the default `dev-up` path. Slice 6 mounts `hdfs-data` read-only on the
  worker for `ReconcileWorkflow` (ADR 0021).

**Includes (Phase 6 slice 1):**

- Optional `compose.query.yaml` + `make dev-up-query` — Hive Metastore (Postgres)
  and Trino (`hive` catalog, ADR 0024). Not on default `dev-up`. Trino UI
  https://localhost:18091/ui/ (`TRINO_USER` / `TRINO_PASSWORD`; self-signed). Tables are slice 2+.

**Not included yet:** WebHDFS sink mode (later). Snapshot Cadence workflow is
ADR 0023 (`make cadence-snapshot`); it does not download the PBF.

## Distributed-test profile (`compose.distributed.yaml`)

**Purpose:** exercise multi-broker Kafka behavior on one machine. This is a
**test** topology, not a production cluster.

**Includes (Phase 0):**

- Three KRaft Kafka brokers (`kafka-1` … `kafka-3`) with replication-related
  defaults (`default.replication.factor=3`, `min.insync.replicas=2`).

**Scenarios this profile is intended to support (manual or future automated):**

| Scenario | What to observe |
|----------|-----------------|
| Broker loss | Stop one broker (`docker stop pravaha-distributed-kafka-2-1`); producers/consumers should retry; under RF=3 topics, produce/consume continues while min ISR is met |
| Recovery | Restart stopped broker; replicas catch up; no assumption of exactly-once |
| Replication | Create a topic with RF=3; describe under-replicated partitions before/after broker loss |

**Out of scope for Phase 0:** automated failure-injection CI, HDFS multi-DataNode
loss, Spark executor loss, or Cadence worker failover (documented for future phases).

**Start:**

```bash
cd deployments/docker
docker compose -f compose.distributed.yaml up -d
```

Host bootstrap addresses: `localhost:9092`, `localhost:9093`, `localhost:9094`
(EXTERNAL listeners on each broker).

**Stop:**

```bash
docker compose -f compose.distributed.yaml down
```

Add `-v` only when you intend to wipe broker data (destructive).