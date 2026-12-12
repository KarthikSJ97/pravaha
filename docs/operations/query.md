# Query layer (Phase 6)

Trino is the Presto-compatible SQL engine. Hive Metastore is the catalog.
Neither is on the ingestion path ([ADR 0024](../architecture/adr/0024-trino-hive-metastore.md)).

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

Gold/Silver tables are slice 2+.
