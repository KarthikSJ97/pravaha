#!/usr/bin/env bash
# Run a Phase 3 benchmark scenario (baseline | burst | recovery).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
DOCKER_DIR="${ROOT}/deployments/docker"
COMPOSE=(docker compose -f "${DOCKER_DIR}/compose.yaml")

SCENARIO="${1:-${SCENARIO:-}}"
if [[ -z "${SCENARIO}" ]]; then
  echo "usage: run-scenario.sh <baseline|burst|recovery>" >&2
  exit 2
fi
FILE="${ROOT}/benchmarks/scenarios/${SCENARIO}.json"
if [[ ! -f "${FILE}" ]]; then
  echo "missing scenario file: ${FILE}" >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "jq is required" >&2
  exit 1
fi

RUN_ID="$(jq -r .run_id "${FILE}")"
DATASET_HOST="$(jq -r .dataset_ref "${FILE}")"
DATASET_CTR="$(jq -r .dataset_manifest_container "${FILE}")"
MPS="$(jq -r .replay_messages_per_second "${FILE}")"
MULT="$(jq -r .replay_speed_multiplier "${FILE}")"
WAIT="$(jq -r .wait_seconds_after_publish "${FILE}")"
PAUSE_CTR="$(jq -r '.recovery.pause_container // ""' "${FILE}")"
PAUSE_SEC="$(jq -r '.recovery.pause_seconds // 0' "${FILE}")"
DRAIN_SEC="$(jq -r '.recovery.drain_wait_seconds // ""' "${FILE}")"

export PRAVAHA_REPLAY_RUN_ID="${RUN_ID}"
export PRAVAHA_REPLAY_DATASET_MANIFEST_PATH="${DATASET_CTR}"
export PRAVAHA_REPLAY_MESSAGES_PER_SECOND="${MPS}"
export PRAVAHA_REPLAY_SPEED_MULTIPLIER="${MULT}"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
REPORT_PATH="${ROOT}/benchmarks/reports/${RUN_ID}-${SCENARIO}-${TS}.json"

bash "${DOCKER_DIR}/scripts/up.sh"
"${COMPOSE[@]}" --profile replay up -d --build --force-recreate \
  osm-normalizer-replay osm-hdfs-sink-replay replay-runner

echo "Waiting for replay workers readyz..."
NORM_PORT="${PRAVAHA_OSM_NORMALIZER_REPLAY_HOST_PORT:-18093}"
SINK_PORT="${PRAVAHA_OSM_HDFS_SINK_REPLAY_HOST_PORT:-18086}"
until curl -sf "http://127.0.0.1:${NORM_PORT}/readyz" >/dev/null; do sleep 1; done
until curl -sf "http://127.0.0.1:${SINK_PORT}/readyz" >/dev/null; do sleep 1; done

if [[ -n "${PAUSE_CTR}" ]]; then
  echo "Recovery: stopping ${PAUSE_CTR}..."
  "${COMPOSE[@]}" stop "${PAUSE_CTR}"
fi

export PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=true
bash "${DOCKER_DIR}/scripts/replay-smoke.sh"

if [[ -n "${PAUSE_CTR}" ]]; then
  sleep "${PAUSE_SEC}"
  echo "Recovery: starting ${PAUSE_CTR}..."
  "${COMPOSE[@]}" start "${PAUSE_CTR}"
  sleep "${DRAIN_SEC:-${WAIT}}"
else
  sleep "${WAIT}"
fi

bash "${ROOT}/benchmarks/scripts/wait-replay-pipeline.sh" "${RUN_ID}" "${BENCHMARK_PIPELINE_TIMEOUT:-120}"

REPORT_ARGS=(
  -run-id "${RUN_ID}"
  -dataset-manifest "${DATASET_HOST}"
  -report-out "${REPORT_PATH}"
  -scenario "${SCENARIO}"
  -replay-mps "${MPS}"
  -replay-speed-multiplier "${MULT}"
)
if [[ -n "${PAUSE_CTR}" ]]; then
  REPORT_ARGS+=(-recovery-paused-service "${PAUSE_CTR}" -recovery-publish-while-paused)
fi

go run ./src/tools/benchmark-replay-report "${REPORT_ARGS[@]}"

TMP="${REPORT_PATH}.tmp"
jq --arg host "$(uname -srm 2>/dev/null || echo unknown)" \
  --arg scenario "${SCENARIO}" \
  '.environment.host = $host | .environment.scenario_profile = $scenario' \
  "${REPORT_PATH}" > "${TMP}" && mv "${TMP}" "${REPORT_PATH}"

jq '{scenario, replay_tuning, recovery, reconciliation}' "${REPORT_PATH}"
echo "Report: ${REPORT_PATH}"