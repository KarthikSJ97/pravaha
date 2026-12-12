# Pravaha

**Data in motion. Intelligence at scale.**

Distributed event ingestion and data processing platform. The canonical
specification is [`PROJECT_CONTEXT.md`](PROJECT_CONTEXT.md).

## Repository layout (Phase 0)

```text
pravaha/
  src/                    # Go application and shared Go contracts
    main.go               # platform skeleton entrypoint
    internal/             # service libraries (config, health, metrics, …)
    contracts/            # event envelope and future schemas
  docs/
  deployments/docker/
  PROJECT_CONTEXT.md
```

## Phase 0 (current)

Engineering foundation: monorepo layout, ADRs, Go platform skeleton (health,
readiness, metrics, structured logging), event envelope v1 proposal, Docker
Compose dev + distributed-test Kafka profiles, and CI.

Quick start:

```bash
make test
make dev-up
curl -s http://localhost:18080/readyz
```

Run the service on the host without Docker:

```bash
go run ./src
```

Documentation:

- [Architecture overview](docs/architecture/overview.md)
- [Local development](docs/operations/local-development.md)
- [Phase 0 PR plan](docs/operations/phase-0-pr-plan.md)

## License

See [LICENSE](LICENSE).