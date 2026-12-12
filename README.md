# Pravaha

**Data in motion. Intelligence at scale.**

Distributed event ingestion and data processing platform. The canonical
specification is [`PROJECT_CONTEXT.md`](PROJECT_CONTEXT.md).

## Project status

Update this table when a phase meets its exit criteria in `PROJECT_CONTEXT.md`
(**README is the living progress indicator**).

| Phase | Focus | Status |
|------:|-------|--------|
| 0 | Repository and engineering foundation | **Complete** |
| 1 | OSM ingestion foundation | **Complete** |
| 2 | Normalization and durable HDFS landing | **Complete** |
| 3 | Genuine-data replay and throughput benchmarks | **Complete** |
| 4 | Distributed processing with Spark | **Complete** |
| 5 | Cadence orchestration | **Complete** |
| 6 | Query layer | **Complete** |
| 7 | GitHub source onboarding | Planned |
| 8 | Optional AI query interface | Out of scope (initial delivery) |

**Current work:** Phase 7 — GitHub source onboarding (`PROJECT_CONTEXT.md`).

## Repository layout

```text
pravaha/
  src/                    # Go application and shared Go contracts
    main.go               # platform skeleton entrypoint
    connectors/osm/       # OSM connector (Phase 1)
    processors/osm-normalizer/  # OSM raw → normalized (Phase 2)
    sinks/osm-hdfs/             # normalized → HDFS dev landing (Phase 2)
    replay-runner/              # genuine-data replay to isolated topics (Phase 3)
    cadence-worker/             # Cadence task-list worker (Phase 5)
    internal/             # service libraries (config, health, metrics, …)
    contracts/            # event envelope and future schemas
  processing/spark/             # Spark ETL jobs (Phase 4+)
  orchestration/cadence/        # Cadence workflows (Phase 5+)
  docs/
  deployments/docker/
  PROJECT_CONTEXT.md
```

## Quick start (Phase 0 stack)

```bash
make test
make dev-up
curl -s http://localhost:18080/readyz
curl -s http://localhost:18083/readyz   # osm-normalizer
curl -s http://localhost:18084/readyz   # osm-hdfs-sink
```

Run the platform service on the host without Docker:

```bash
go run ./src
```

Documentation:

- [Configuration](docs/operations/configuration.md)
- [Architecture overview](docs/architecture/overview.md)
- [Local development](docs/operations/local-development.md)
- [Phase 0 PR plan](docs/operations/phase-0-pr-plan.md)
- [Phase 1 plan](docs/operations/phase-1-plan.md)
- [Phase 2 plan](docs/operations/phase-2-plan.md)
- [Phase 3 plan](docs/operations/phase-3-plan.md)
- [Benchmarking](docs/operations/benchmarking.md)
- [Phase 3 exit criteria](docs/operations/phase-3-exit-criteria.md)
- [Phase 4 plan](docs/operations/phase-4-plan.md)
- [Phase 4 exit criteria](docs/operations/phase-4-exit-criteria.md)
- [Spark ETL](docs/operations/spark-etl.md)
- [Phase 5 plan](docs/operations/phase-5-plan.md)
- [Phase 5 exit criteria](docs/operations/phase-5-exit-criteria.md)
- [Cadence](docs/operations/cadence.md)
- [Phase 6 plan](docs/operations/phase-6-plan.md)
- [Phase 6 exit criteria](docs/operations/phase-6-exit-criteria.md)
- [Query layer](docs/operations/query.md)
- [Query examples](docs/operations/query-examples.md)
- [Phase 7 plan](docs/operations/phase-7-plan.md)
- [OSM Karnataka bootstrap](docs/operations/osm-karnataka-bootstrap.md)

## License

See [LICENSE](LICENSE).