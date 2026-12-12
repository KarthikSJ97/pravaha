# Architecture Decision Records (ADRs)

We record decisions that are expensive to reverse before implementing them.
Format: Context → Options → Decision → Consequences → Revisit triggers.

| ID | Title | Status |
|----|-------|--------|
| [0001](0001-repository-layout.md) | Monorepo layout and module boundaries | Accepted |
| [0002](0002-docker-compose-topology.md) | Docker Compose dev and distributed-test profiles | Accepted |
| [0003](0003-event-serialization.md) | Event serialization and schema compatibility (initial) | Accepted |

Additional ADRs from `PROJECT_CONTEXT.md` §17 are added when their implementing
phase begins (Kafka topic layout, checkpoint stores, HDFS commit protocol, etc.).