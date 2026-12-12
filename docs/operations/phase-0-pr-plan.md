# Phase 0 delivery plan (PR-oriented)

Phase 0 establishes engineering foundation per `PROJECT_CONTEXT.md` §13. The
work can land as one change set or as the following reviewable PRs.

| PR | Scope | Exit checks |
|----|-------|-------------|
| **PR-0.1** | ADRs 0001–0003, `docs/architecture/overview.md`, README pointers | Decisions recorded; no code behavior change |
| **PR-0.2** | Root Go module, `src/internal/{config,logging,health,metrics,httpserver}`, `src/main.go`, unit tests | `go test ./src/...` passes; `/healthz` + `/metrics` on host |
| **PR-0.3** | `src/contracts/event-envelope/v1` schema, example, Go `Validate()` tests | Contract tests pass; schema_version guarded |
| **PR-0.4** | `deployments/docker/compose.yaml`, Dockerfile, scripts, Makefile, `local-development.md` | `make dev-up`; health checks green; Kafka volume survives restart |
| **PR-0.5** | `compose.distributed.yaml`, `deployment.md` distributed section | 3 brokers start; scenarios documented |
| **PR-0.6** | `.github/workflows/ci.yml`, `.golangci.yml` | CI vet/test/lint on PR |

## Failure / retry behavior (Phase 0)

The platform skeleton is stateless. It does not advance ingestion checkpoints.

- **SIGTERM/SIGINT:** graceful HTTP shutdown within `PRAVAHA_SHUTDOWN_TIMEOUT`
  (default 15s); in-flight requests complete unless the timeout elapses.
- **Readiness:** fails when `PRAVAHA_REQUIRE_KAFKA=true` and brokers are
  unreachable; orchestrators should not route traffic until `/readyz` is OK.
  Liveness (`/healthz`) remains OK so crash loops can be diagnosed.
- **Compose dependencies:** platform waits for healthy Kafka before start in the
  dev profile; this does not guarantee broker availability for the process
  lifetime—only startup ordering.

No Kafka offsets or source cursors are written in Phase 0.

## After Phase 0

Mark Phase 0 **Complete** and set Phase 1 to **Next** in the project status table
at the repository [`README.md`](../../README.md) (update that table at the end of
every phase).