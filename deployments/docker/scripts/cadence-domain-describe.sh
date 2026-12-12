#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} domain describe"
