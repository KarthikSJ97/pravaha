#!/usr/bin/env bash
# Run ReplayWorkflow for an isolated replay_run_id (ADR 0019).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
export RUN_ID="${RUN_ID:-${PRAVAHA_REPLAY_RUN_ID:-dev-smoke-1}}"
export MANIFEST="${DATASET_MANIFEST_PATH:-${PRAVAHA_REPLAY_DATASET_MANIFEST_PATH:-/datasets/osm/dev-smoke-1/manifest.json}}"
WID="pravaha/replay/${RUN_ID}"
INPUT="$(python3 - <<'PY'
import json, os
print(json.dumps({
    "run_id": os.environ["RUN_ID"],
    "dataset_manifest_path": os.environ["MANIFEST"],
    "messages_per_second": 0,
}))
PY
)"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  -e CADENCE_INPUT="$INPUT" \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt ReplayWorkflow --workflow_id ${WID} --wrp 0 --et 300 --input \"\$CADENCE_INPUT\""
