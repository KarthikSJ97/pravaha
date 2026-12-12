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

host_data="${ROOT}/data"
use_host_data=false
if [[ ! -d /var/lib/pravaha ]] || [[ ! -w /var/lib/pravaha ]]; then
  use_host_data=true
fi

# Same layout as Compose bind mount: repo data/ → /var/lib/pravaha in containers.
remap_pravaha_path() {
  local key=$1
  local val="${!key:-}"
  if [[ "$val" == /var/lib/pravaha/* ]]; then
    local rel="${val#/var/lib/pravaha/}"
    local host_path="${host_data}/${rel}"
    mkdir -p "$(dirname "$host_path")"
    printf -v "$key" '%s' "$host_path"
    export "$key"
  fi
}

if [[ "$use_host_data" == true ]]; then
  # Legacy host align wrote checkpoints under data/checkpoints/.
  legacy_ckpt="${host_data}/checkpoints/osm-replication.checkpoint.json"
  canon_ckpt="${host_data}/osm-replication.checkpoint.json"
  if [[ -f "$legacy_ckpt" && ! -f "$canon_ckpt" ]]; then
    mv "$legacy_ckpt" "$canon_ckpt"
    rmdir "${host_data}/checkpoints" 2>/dev/null || true
    echo "snapshot job: moved checkpoint to ${canon_ckpt} (matches container mount layout)" >&2
  fi

  remap_pravaha_path PRAVAHA_OSM_SNAPSHOT_DATA_PATH
  remap_pravaha_path PRAVAHA_OSM_SNAPSHOT_MANIFEST_PATH
  remap_pravaha_path PRAVAHA_OSM_BOOTSTRAP_ALIGNMENT_PATH
  remap_pravaha_path PRAVAHA_OSM_CHECKPOINT_PATH
  mkdir -p "${host_data}/snapshots"
  echo "snapshot job: using host data/ as /var/lib/pravaha (${host_data})" >&2
  # Docker Compose advertises PLAINTEXT as kafka:9092; host go run must use EXTERNAL localhost:9092.
  if [[ "${PRAVAHA_KAFKA_BROKERS:-}" == *kafka:* ]]; then
    export PRAVAHA_KAFKA_BROKERS="localhost:9092"
    echo "snapshot job: PRAVAHA_KAFKA_BROKERS=localhost:9092 (host cannot resolve docker service kafka)" >&2
  fi
  if [[ "${KAFKA_BOOTSTRAP:-}" == kafka:* ]]; then
    export KAFKA_BOOTSTRAP="localhost:9092"
  fi
fi

export PRAVAHA_SERVICE_NAME="${PRAVAHA_OSM_CONNECTOR_SERVICE_NAME}"
export PRAVAHA_HTTP_ADDR="${PRAVAHA_OSM_CONNECTOR_HTTP_ADDR}"
export PRAVAHA_OSM_SNAPSHOT_JOB_MODE="$MODE"

cd "$ROOT"
exec go run ./src/connectors/osm