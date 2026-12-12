# Architecture Decision Records (ADRs)

We record decisions that are expensive to reverse before implementing them.
Format: Context → Options → Decision → Consequences → Revisit triggers.

| ID | Title | Status |
|----|-------|--------|
| [0001](0001-repository-layout.md) | Monorepo layout and module boundaries | Accepted |
| [0002](0002-docker-compose-topology.md) | Docker Compose dev and distributed-test profiles | Accepted |
| [0003](0003-event-serialization.md) | Event serialization and schema compatibility (initial) | Accepted |
| [0004](0004-kafka-topic-naming.md) | Kafka topic naming and partitioning (OSM raw) | Accepted |
| [0005](0005-dev-kafka-ui.md) | Development Kafka UI (Kafbat) | Accepted |
| [0006](0006-osm-bootstrap-alignment.md) | OSM snapshot/replication alignment (initial) | Accepted |
| [0007](0007-osm-source-checkpoint.md) | OSM source checkpoint and raw Kafka publish | Accepted |
| [0008](0008-osm-normalized-topic.md) | OSM normalized Kafka topic | Accepted |
| [0009](0009-osm-parser-checkpoint.md) | OSM parser checkpoint (raw Kafka offsets) | Accepted |
| [0010](0010-hdfs-dev-landing.md) | HDFS dev landing (filesystem batch sink) | Accepted |
| [0011](0011-hdfs-commit-manifest.md) | HDFS batch commit manifest and sink checkpoint | Accepted |
| [0012](0012-osm-quarantine-phase2.md) | OSM quarantine (normalizer + HDFS sink) | Accepted |
| [0013](0013-replay-namespace-isolation.md) | Replay namespace isolation (Phase 3) | Accepted |
| [0014](0014-bronze-silver-gold-layout.md) | Bronze / Silver / Gold HDFS layout (Phase 4) | Accepted |
| [0015](0015-curated-processing-checkpoint.md) | Curated processing checkpoint (Spark ETL) | Accepted |
| [0016](0016-compaction-small-files.md) | Compaction and small-file controls | Accepted |
| [0017](0017-cadence-in-compose.md) | Cadence in development Compose | Accepted |
| [0018](0018-cadence-go-worker.md) | Cadence Go worker process | Accepted |
| [0019](0019-cadence-replay-workflow.md) | Cadence replay / backfill workflow | Accepted |
| [0020](0020-cadence-spark-etl-workflow.md) | Cadence Spark ETL workflow | Accepted |
| [0021](0021-cadence-reconcile-workflow.md) | Cadence validation / reconciliation workflow | Accepted |
| [0022](0022-cadence-compact-retention.md) | Cadence compaction and retention workflows | Accepted |
| [0023](0023-cadence-snapshot-workflow.md) | Cadence snapshot / bootstrap workflow | Accepted |
| [0024](0024-trino-hive-metastore.md) | Trino and Hive Metastore in development Compose | Accepted |
| [0025](0025-github-archive-topics.md) | GitHub Archive feed and Kafka topics | Accepted |
| [0026](0026-github-source-checkpoint.md) | GitHub Archive source checkpoint | Accepted |
| [0027](0027-github-raw-kafka-publish.md) | GitHub raw Kafka publish | Accepted |
| [0028](0028-github-normalized-topic.md) | GitHub normalized topic and normalizer skeleton | Accepted |
| [0029](0029-github-parser-checkpoint.md) | GitHub parser checkpoint and envelope v1 | Accepted |
| [0030](0030-github-hdfs-landing.md) | GitHub HDFS dev landing | Accepted |
| [0031](0031-github-replay-benchmark.md) | GitHub replay / benchmark isolation | Accepted |
| [0032](0032-ingestion-source-metrics.md) | Ingestion `source` Prometheus label | Accepted |

Additional ADRs from `PROJECT_CONTEXT.md` §17 (checkpoint persistence, HDFS commit
protocol, etc.) land in their implementing slices.