#!/usr/bin/env bash
# Run RetentionWorkflow: dry-run (default) or bounded delete after compact (ADR 0022).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
export RUN_ID="${RUN_ID:-cadence-retain-1}"
export PATH_PREFIX="${PATH_PREFIX:-pravaha}"
export LAYER="${LAYER:?LAYER is required (silver|gold)}"
export DATASET="${DATASET:?DATASET is required}"
export INGEST_DATE="${INGEST_DATE:?INGEST_DATE is required (YYYY-MM-DD)}"
export APPLY="${APPLY:-false}"
export MAX_FILES="${MAX_FILES:-32}"
WID="pravaha/retention/${RUN_ID}"
INPUT="$(python3 - <<'PY'
import json, os
apply = os.environ.get("APPLY", "false").strip().lower() in ("true", "1", "yes")
print(json.dumps({
    "run_id": os.environ["RUN_ID"],
    "path_prefix": os.environ["PATH_PREFIX"],
    "layer": os.environ["LAYER"],
    "dataset": os.environ["DATASET"],
    "ingest_date": os.environ["INGEST_DATE"],
    "apply": apply,
    "max_files": int(os.environ.get("MAX_FILES") or "32"),
}))
PY
)"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  -e CADENCE_INPUT="$INPUT" \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt RetentionWorkflow --workflow_id ${WID} --wrp 0 --et 300 --input \"\$CADENCE_INPUT\""
