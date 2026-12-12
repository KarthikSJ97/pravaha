#!/usr/bin/env bash
# Repeatable dev replay benchmark: optional pipeline run, then write run manifest + report JSON.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

RUN_ID="${RUN_ID:-${PRAVAHA_REPLAY_RUN_ID:-dev-smoke-1}}"
SKIP_RUN="${BENCHMARK_SKIP_RUN:-false}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
REPORT_PATH="${BENCHMARK_REPORT_PATH:-benchmarks/reports/${RUN_ID}-${TS}.json}"

mkdir -p benchmarks/runs benchmarks/reports

if [[ "${SKIP_RUN}" != "true" ]]; then
  export PRAVAHA_REPLAY_RUN_ID="${RUN_ID}"
  make replay-chain-smoke
fi

go run ./src/tools/benchmark-replay-report \
  -run-id "${RUN_ID}" \
  -report-out "${REPORT_PATH}"

echo "Report written: ${REPORT_PATH}"
if command -v jq >/dev/null 2>&1; then
  jq '.reconciliation' "${REPORT_PATH}"
fi