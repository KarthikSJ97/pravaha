#!/usr/bin/env bash
# Start PingWorkflow and wait for completion (slice 2 skeleton).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt PingWorkflow --et 30"
