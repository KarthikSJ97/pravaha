#!/usr/bin/env bash
# Write a side-by-side summary of OSM vs GitHub replay reports for the same run_id.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

RUN_ID="${RUN_ID:-dev-smoke-1}"
OSM_REPORT="${OSM_REPORT:-}"
GITHUB_REPORT="${GITHUB_REPORT:-}"

if [[ -z "${OSM_REPORT}" ]]; then
  OSM_REPORT="$(ls -t benchmarks/reports/${RUN_ID}-*.json 2>/dev/null | head -1 || true)"
fi
if [[ -z "${GITHUB_REPORT}" ]]; then
  GITHUB_REPORT="$(ls -t benchmarks/reports/github-${RUN_ID}-*.json 2>/dev/null | head -1 || true)"
fi

if [[ -z "${OSM_REPORT}" || ! -f "${OSM_REPORT}" ]]; then
  echo "OSM report not found; run: make benchmark-replay-dry-run RUN_ID=${RUN_ID}" >&2
  exit 1
fi
if [[ -z "${GITHUB_REPORT}" || ! -f "${GITHUB_REPORT}" ]]; then
  echo "GitHub report not found; run: make benchmark-github-replay-dry-run RUN_ID=${RUN_ID}" >&2
  exit 1
fi

OUT="${COMPARE_OUT:-benchmarks/reports/compare-${RUN_ID}.json}"
if ! command -v jq >/dev/null 2>&1; then
  echo "jq required" >&2
  exit 1
fi

jq -n \
  --arg run_id "${RUN_ID}" \
  --slurpfile osm "${OSM_REPORT}" \
  --slurpfile gh "${GITHUB_REPORT}" \
  '{
    run_id: $run_id,
    osm: { report: $osm[0].run, metrics: $osm[0].metrics, reconciliation: $osm[0].reconciliation },
    github: { report: $gh[0].run, metrics: $gh[0].metrics, reconciliation: $gh[0].reconciliation }
  }' > "${OUT}"

echo "Compare summary: ${OUT}"
jq '{run_id, osm_complete: .osm.reconciliation.pipeline_complete, github_complete: .github.reconciliation.pipeline_complete}' "${OUT}"