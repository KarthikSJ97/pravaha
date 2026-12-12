# ADR 0024: Trino and Hive Metastore in development Compose

## Status

Accepted (Phase 6 — slice 1)

## Context

`PROJECT_CONTEXT.md` Phase 6 requires Hive Metastore plus a Presto-compatible
query engine over curated datasets. Technology notes say **Trino is a reasonable
candidate** and the exact name must be documented. Spark already writes Gold
Parquet on the `hdfs-data` volume (ADR 0014). The optional Hadoop namenode
profile does not share that volume. Default `make dev-up` must stay laptop-sized
(ADR 0002). Cadence already uses a dedicated Postgres (ADR 0017); do not reuse it
as an application or metastore database.

## Options

1. **Spark SQL / Thrift server only** — not Presto-compatible; mixes ETL and
   interactive SQL in one JVM.
2. **HiveServer2 as the query API** — extra Hive execution path; spec asks for
   Presto-compatible SQL.
3. **Optional Compose profile `query`**: Postgres + Hive Metastore + Trino
   coordinator, reading the same `hdfs-data` mount Spark uses.

## Decision

- Query engine: **Trino** (`trinodb/trino:484`). Catalog `hive` uses the Hive
  connector. Local lake files via `fs.local.enabled` and `local.location=/hdfs`
  (Trino 484 property name; not `fs.native-local`). `local:///` URIs are
  rejected at startup unless they resolve to a real directory.
- Metastore: **Apache Hive 4.0.1** Thrift on `9083`, schema in dedicated
  **Postgres 15.10**. JDBC driver is baked in `Dockerfile.hive-metastore`.
  Trino and Hive Metastore mount the same `hdfs-data` volume at
  `/storage/datalake` (not `/hdfs`) so `local:///` table locations resolve
  consistently with Trino 484’s local filesystem support.
- Compose profile **`query`** (`compose.query.yaml`). Not on `make dev-up`.
- Host ports (18xxx / 15xxx offsets):

| Port | Host default | Container |
|------|-------------:|-----------|
| Trino HTTPS / UI | `18091` | `8443` |
| Hive Metastore Thrift | `18092` | `9083` |
| Hive Postgres | `15433` | `5432` |

- Slice 1 does **not** register tables or run SQL over Gold. HiveServer2 is not
  started. The query engine is not on the ingestion critical path.
- Trino UI/CLI use **file password auth** (`TRINO_USER` / `TRINO_PASSWORD`) over
  **self-signed HTTPS** (the UI disables the password field on HTTP). Host
  `18091` maps to container `8443`. Cert SAN includes `localhost`. Not a
  production CA.

## Consequences

- `make dev-up-query` starts Kafka (via `dev-up`) plus the query profile.
- Extra RAM (Trino heap + Hive JVM + Postgres) and volumes
  `hive-postgres-data`, `hive-warehouse`.
- External Gold tables use a `file://` root under `_query_roots/` with
  hard-linked Parquet per `ingest_date` (replay `run_id=` segments cannot appear
  in `file://` URIs). Spark still reads `/hdfs/<prefix>/…` on the same volume.
- Trino coordinator runs as **root** in Compose so it can read lake dirs owned by
  UID 65532 (`chmod 750` on `<prefix>/`) and write `/data/trino`. Revisit with
  aligned UIDs or ACLs outside local-dev.

## Revisit when

- Real HDFS (WebHDFS / `hdfs://`) replaces the filesystem lake.
- A Trino worker pool is needed beyond coordinator-included scheduling.
- Iceberg tables replace Hive-style external Parquet.
