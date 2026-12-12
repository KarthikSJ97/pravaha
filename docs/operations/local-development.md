# Local development

## Prerequisites

- Go 1.23+ (see `go.mod`)
- Docker Engine and Compose v2
- Optional: `golangci-lint` for `make lint`
- `make`

Minimum resources for the **development** Compose profile: ~4 GB RAM free for
Kafka + observability stack.

## Configuration conventions

- Environment variables use the prefix `PRAVAHA_` (see `src/internal/config`).
- Secrets stay out of git: copy `deployments/docker/.env.example` to
  `deployments/docker/.env` (gitignored) for local overrides such as Grafana
  password.
- Never commit `.env`, credentials, or machine-specific paths.

## Run the platform service on the host

```bash
go run ./src
```

Defaults: listen `:8080`, JSON logs, `/healthz`, `/readyz`, `/metrics`.

Optional Kafka readiness checks:

```bash
export PRAVAHA_KAFKA_BROKERS=localhost:9092
export PRAVAHA_REQUIRE_KAFKA=true
go run ./src
```

## Run the development Compose profile

From the repository root:

```bash
make dev-up      # kafka, topic init, kafbat-ui, platform, prometheus, grafana
make dev-status
make dev-down
```

Endpoints (host):

| Service    | URL |
|------------|-----|
| Platform   | http://localhost:18080/healthz (override with `PRAVAHA_PLATFORM_HOST_PORT`) |
| Prometheus | http://localhost:9090 |
| Grafana    | http://localhost:13000 (admin / see `.env`) |
| Kafka      | `localhost:9092` |
| Kafbat UI  | http://localhost:18081 (override with `KAFKA_UI_HOST_PORT`) |

### Persistent data

Kafka and Prometheus use named volumes (`kafka-data`, `prometheus-data`,
`grafana-data`). Restarting containers with `make dev-down` / `make dev-up`
**without** `dev-reset-volumes` keeps broker log segments and metrics TSDB data.

Destructive reset (deletes volumes):

```bash
make dev-reset-volumes   # sets PRAVAHA_CONFIRM_DESTROY=yes internally
```

## Build and test

```bash
make build
make test
make vet
make lint    # requires golangci-lint
```

## Phase map

- **Phase 0** — platform skeleton, observability, CI (complete).
- **Phase 1 slice 1** — raw OSM Kafka topics + Kafbat UI (see [phase-1-plan.md](phase-1-plan.md)).
- **Phase 1 slice 2+** — OSM connector, checkpoints, produce path (not started until slice 2).

See [deployment.md](deployment.md) for the distributed-test profile,
[phase-0-pr-plan.md](phase-0-pr-plan.md), and [phase-1-plan.md](phase-1-plan.md).