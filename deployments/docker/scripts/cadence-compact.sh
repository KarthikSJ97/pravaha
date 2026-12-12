#!/usr/bin/env bash
# Run CompactWorkflow: inventory, optional bounded apply (ADR 0022).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
export RUN_ID="${RUN_ID:-cadence-compact-1}"
export PATH_PREFIX="${PATH_PREFIX:-pravaha}"
export LAYER="${LAYER:-all}"
export DATASET="${DATASET:-}"
export INGEST_DATE="${INGEST_DATE:-}"
export APPLY="${APPLY:-false}"
WID="pravaha/compact/${RUN_ID}"
INPUT="$(python3 - <<'PY'
import json, os
apply = os.environ.get("APPLY", "false").strip().lower() in ("true", "1", "yes")
body = {
    "run_id": os.environ["RUN_ID"],
    "path_prefix": os.environ["PATH_PREFIX"],
    "layer": os.environ.get("LAYER") or "all",
    "apply": apply,
}
if os.environ.get("DATASET"):
    body["dataset"] = os.environ["DATASET"]
if os.environ.get("INGEST_DATE"):
    body["ingest_date"] = os.environ["INGEST_DATE"]
print(json.dumps(body))
PY
)"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  -e CADENCE_INPUT="$INPUT" \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt CompactWorkflow --workflow_id ${WID} --wrp 0 --et 1800 --input \"\$CADENCE_INPUT\""
