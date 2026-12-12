# Query layer (Phase 6)

Trino is the Presto-compatible SQL engine. Hive Metastore is the catalog.
Neither is on the ingestion path ([ADR 0024](../architecture/adr/0024-trino-hive-metastore.md)).
Phase 6 exit: [phase-6-exit-criteria.md](phase-6-exit-criteria.md).

## Dev profile (slice 1)

Optional Compose profile `query` (Postgres + Hive Metastore + Trino). Not started
by `make dev-up`.

```bash
make dev-up-query
make query-show-catalogs
```

| Service | Host |
|---------|------|
| Trino UI | https://localhost:18091/ui/ (`TRINO_HOST_PORT`; self-signed TLS) |
| Hive Metastore Thrift | `localhost:18092` (`HIVE_METASTORE_HOST_PORT`) |
| Hive Postgres | `localhost:15433` (`HIVE_POSTGRES_HOST_PORT`) |

Trino UI / CLI (local-dev file auth). Trino only enables the password field
on **https://**. Open `https://localhost:18091/ui/`, then accept the self-signed
warning (Chrome: Advanced → Continue to localhost). `http://localhost:18091`
shows “this page isn’t working” because that port speaks TLS, not HTTP.

| | |
|--|--|
| Username | `TRINO_USER` (default `trino`) |
| Password | `TRINO_PASSWORD` in `.env` (default `change-me`; preserved by `make sync-env`) |

`make dev-up-query` regenerates `config/trino/auth/password.db` (gitignored) from
those values.

In-cluster: Trino `trino:8080`, metastore `hive-metastore:9083`. Catalog name
**`hive`**. CLI: `trino --server https://127.0.0.1:8443 --insecure --user "$TRINO_USER" --password`.

Local-dev Hive Postgres credentials are in `.env`
(`HIVE_METASTORE_POSTGRES_USER` / `HIVE_METASTORE_POSTGRES_PASSWORD`); do not
reuse Cadence Postgres.

Persistence: `hive-postgres-data`, `hive-warehouse`. `make dev-down` stops the
profile; `make dev-reset-volumes` deletes the volumes.

## Gold `osm_event_counts` (slice 2)

Register an external Hive table over Spark-written Parquet (same `hdfs-data`
volume, mounted at `/storage/datalake` in the query profile). Re-run when
`PATH_PREFIX` changes (replay isolation). Registration hard-links Parquet into
a Hive table root under `_query_roots/` (Hadoop `file://` URIs cannot include
`=` from replay path segments).

```bash
make query-register-gold-event-counts \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-gold-event-counts INGEST_DATE=2026-12-12
```

Fully qualified name: `hive.gold.osm_event_counts`. Schema:
[osm-gold-event-counts.md](../architecture/schemas/osm-gold-event-counts.md).

## Silver `osm_normalized_events` (slice 3)

Register Spark Silver Parquet (`normalized_events` on disk) as
`hive.silver.osm_normalized_events`. Same `PATH_PREFIX` and `_query_roots/`
hard-link rules as Gold.

```bash
make query-register-silver-normalized-events \
  PATH_PREFIX=pravaha/replay/run_id=scenario-baseline
make query-silver-partitions
make query-silver-normalized-events INGEST_DATE=2026-12-12
```

Schema: [osm-silver-normalized-events.md](../architecture/schemas/osm-silver-normalized-events.md).

## Example SQL + `EXPLAIN` (slice 4)

`make query-examples` and `make query-explain-examples` run the files in
`deployments/docker/queries/trino/`. See [query-examples.md](query-examples.md).

## Freshness / lineage (slice 5)

`make query-register-etl-lineage` builds `hive.ops.spark_etl_runs` and
`hive.ops.spark_etl_checkpoint_outputs` from spark-etl manifests and processing
checkpoints. See [query-freshness-lineage.md](query-freshness-lineage.md).
