#!/usr/bin/env bash
# Run OSM connector one-shot snapshot/bootstrap jobs using deployments/docker/.env.
set -euo pipefail

MODE="${1:?usage: osm-snapshot-job.sh download|align}"
case "$MODE" in
  download | align) ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
ENV_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/.env"
if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing $ENV_FILE — cp .env.example .env and run make sync-env" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

export PRAVAHA_SERVICE_NAME="${PRAVAHA_OSM_CONNECTOR_SERVICE_NAME}"
export PRAVAHA_HTTP_ADDR="${PRAVAHA_OSM_CONNECTOR_HTTP_ADDR}"
export PRAVAHA_OSM_SNAPSHOT_JOB_MODE="$MODE"

cd "$ROOT"
exec go run ./src/connectors/osm