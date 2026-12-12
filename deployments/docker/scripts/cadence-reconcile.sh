#!/usr/bin/env bash
# Run ReconcileWorkflow against Spark DQ + sink/ETL manifests (ADR 0021).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DOMAIN="${CADENCE_DOMAIN:-pravaha}"
TASKLIST="${PRAVAHA_CADENCE_TASK_LIST:-pravaha-lifecycle}"
export RUN_ID="${RUN_ID:-cadence-spark-1}"
export INGEST_DATE="${INGEST_DATE:?INGEST_DATE is required (YYYY-MM-DD)}"
export PATH_PREFIX="${PATH_PREFIX:-pravaha}"
WID="pravaha/reconcile/${RUN_ID}"
INPUT="$(python3 - <<'PY'
import json, os
print(json.dumps({
    "run_id": os.environ["RUN_ID"],
    "ingest_date": os.environ["INGEST_DATE"],
    "path_prefix": os.environ["PATH_PREFIX"],
}))
PY
)"
docker compose -f compose.yaml -f compose.cadence.yaml --profile cadence run --rm --no-deps \
  -e CADENCE_INPUT="$INPUT" \
  --entrypoint /bin/sh cadence-register-domain \
  -c "cadence --address cadence:7933 --domain ${DOMAIN} workflow run --tl ${TASKLIST} --wt ReconcileWorkflow --workflow_id ${WID} --wrp 0 --et 300 --input \"\$CADENCE_INPUT\""
