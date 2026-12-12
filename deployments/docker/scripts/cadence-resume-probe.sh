#!/usr/bin/env bash
# Start ResumeProbeWorkflow, restart cadence-worker during the durable sleep, then wait.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
RESUME_ID="${RESUME_ID:-slice8-1}"
WID="pravaha/resume-probe/${RESUME_ID}"
WORKER_PORT="${PRAVAHA_CADENCE_WORKER_HOST_PORT:-18087}"

cadence_cli() {
  docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
    --entrypoint /bin/sh cadence-register-domain \
    -c "cadence --address cadence:7933 --domain ${DOMAIN} $*"
}

echo "Starting ${WID} (ResumeProbeWorkflow)..."
cadence_cli "workflow start --tl ${TASKLIST} --wt ResumeProbeWorkflow --workflow_id ${WID} --wrp 0 --et 120"

sleep 2
echo "Restarting cadence-worker..."
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence restart cadence-worker

echo "Waiting for cadence-worker /readyz..."
ok=0
for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:${WORKER_PORT}/readyz" >/dev/null; then
    ok=1
    break
  fi
  sleep 1
done
if [ "$ok" -ne 1 ]; then
  echo "cadence-worker did not become ready after restart" >&2
  exit 1
fi

echo "Waiting for ${WID} to complete..."
done_ok=0
for _ in $(seq 1 45); do
  desc="$(cadence_cli "workflow describe --workflow_id ${WID}" 2>/dev/null || true)"
  if echo "$desc" | grep -q '"CloseStatus": "COMPLETED"'; then
    done_ok=1
    break
  fi
  if echo "$desc" | grep -Eq '"CloseStatus": "(FAILED|CANCELED|TERMINATED|CONTINUED_AS_NEW|TIMED_OUT)"'; then
    echo "$desc" >&2
    exit 1
  fi
  sleep 2
done
if [ "$done_ok" -ne 1 ]; then
  echo "workflow ${WID} did not complete in time" >&2
  exit 1
fi

cadence_cli "workflow show --workflow_id ${WID}"
