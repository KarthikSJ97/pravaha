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
| 7 | GitHub source onboarding | **Complete** |
| 8 | Optional AI query interface | Out of scope (initial delivery) |

**Current work:** optional Phase 8 or production hardening — see `PROJECT_CONTEXT.md`.

## Repository layout

```text
pravaha/
  src/
    main.go                       # platform skeleton entrypoint
    connectors/osm/               # OSM connector (Phase 1)
    connectors/github/            # GitHub Archive connector (Phase 7)
    processors/osm-normalizer/    # OSM raw → normalized (Phase 2)
    processors/github-normalizer/ # GitHub raw → envelope v1 (Phase 7)
    sinks/osm-hdfs/                 # OSM normalized → HDFS (Phase 2)
    sinks/github-hdfs/              # GitHub raw + normalized → HDFS (Phase 7)
    replay-runner/                  # genuine-data replay (Phase 3 / GitHub Phase 7)
    cadence-worker/                 # Cadence worker (Phase 5)
    internal/                       # config, health, metrics, replay, hdfssink, …
    contracts/                      # envelopes, github-event, benchmark, …
  processing/spark/                 # Spark ETL (Phase 4+; OSM curated path)
  orchestration/cadence/            # Cadence workflows (Phase 5+)
  benchmarks/                       # replay datasets and reports
  docs/
  deployments/docker/
  PROJECT_CONTEXT.md
```

## Quick start (dev stack)

```bash
make sync-env
make test
make dev-up
curl -s http://localhost:18080/readyz    # platform
curl -s http://localhost:18082/readyz    # osm-connector
curl -s http://localhost:18094/readyz    # github-connector
curl -s http://localhost:18083/readyz    # osm-normalizer
curl -s http://localhost:18095/readyz    # github-normalizer
curl -s http://localhost:18084/readyz    # osm-hdfs-sink
curl -s http://localhost:18096/readyz    # github-hdfs-sink
make dev-smoke-dual-source               # Phase 7 concurrent OSM + GitHub smoke
```

Run the platform service on the host without Docker:

```bash
go run ./src
```

Build GitHub pipeline binaries:

```bash
make build-github build-github-normalizer build-github-hdfs-sink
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
- [Phase 7 exit criteria](docs/operations/phase-7-exit-criteria.md)
- [Ingestion observability](docs/operations/observability-ingestion.md)
- [OSM Karnataka bootstrap](docs/operations/osm-karnataka-bootstrap.md)

## License

See [LICENSE](LICENSE).