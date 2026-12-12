#!/usr/bin/env bash
# Run SnapshotWorkflow (ADR 0023). Does not download the PBF.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
export REGION="${REGION:-karnataka}"
WID="pravaha/snapshot/${REGION}"
INPUT="$(python3 - <<'PY'
import json, os
print(json.dumps({"region": os.environ["REGION"]}))
PY
)"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  -e CADENCE_INPUT="$INPUT" \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt SnapshotWorkflow --workflow_id ${WID} --wrp 0 --et 60 --input \"\$CADENCE_INPUT\""
