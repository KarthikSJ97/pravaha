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
| 1 | OSM ingestion foundation | **In progress** |
| 2 | Normalization and durable HDFS landing | Planned |
| 3 | Genuine-data replay and throughput benchmarks | Planned |
| 4 | Distributed processing with Spark | Planned |
| 5 | Cadence orchestration | Planned |
| 6 | Query layer | Planned |
| 7 | GitHub source onboarding | Planned |
| 8 | Optional AI query interface | Out of scope (initial delivery) |

**Current work:** Phase 1 — exit criteria review; snapshot bootstrap in `docs/operations/osm-karnataka-bootstrap.md` and `make osm-snapshot-download`.

## Repository layout

```text
pravaha/
  src/                    # Go application and shared Go contracts
    main.go               # platform skeleton entrypoint
    connectors/osm/       # OSM connector (Phase 1)
    internal/             # service libraries (config, health, metrics, …)
    contracts/            # event envelope and future schemas
  docs/
  deployments/docker/
  PROJECT_CONTEXT.md
```

## Quick start (Phase 0 stack)

```bash
make test
make dev-up
curl -s http://localhost:18080/readyz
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
- [OSM Karnataka bootstrap](docs/operations/osm-karnataka-bootstrap.md)

## License

See [LICENSE](LICENSE).