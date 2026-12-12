#!/usr/bin/env bash
# Phase 7 slice 8: GitHub replay-runner → github-normalizer-replay → github-hdfs-sink-replay.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUN_ID="${PRAVAHA_REPLAY_RUN_ID:-dev-smoke-1}"
export PRAVAHA_REPLAY_RUN_ID="$RUN_ID"

bash scripts/up-replay.sh

export PRAVAHA_REPLAY_DATASET_MANIFEST_PATH="${PRAVAHA_REPLAY_DATASET_MANIFEST_PATH:-/datasets/github/dev-smoke-1/manifest.json}"
export PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=true
bash scripts/replay-smoke.sh

NORM_PORT="${PRAVAHA_GITHUB_NORMALIZER_REPLAY_HOST_PORT:-18097}"
SINK_PORT="${PRAVAHA_GITHUB_HDFS_SINK_REPLAY_HOST_PORT:-18098}"
bash ../../benchmarks/scripts/wait-replay-pipeline-github.sh "${RUN_ID}" "${BENCHMARK_PIPELINE_TIMEOUT:-120}" || true

echo "--- replay-runner (github dataset) ---"
curl -sf "http://localhost:${PRAVAHA_REPLAY_RUNNER_HOST_PORT:-18085}/metrics" \
  | grep -E 'pravaha_replay_runner_messages_published|pravaha_replay_runner_publish_errors' || true

echo "--- github-normalizer-replay ---"
curl -sf "http://localhost:${NORM_PORT}/metrics" \
  | grep -E 'pravaha_github_normalizer_events_published|pravaha_github_normalizer_raw_messages' || true

echo "--- github-hdfs-sink-replay ---"
curl -sf "http://localhost:${SINK_PORT}/metrics" \
  | grep -E 'pravaha_github_hdfs_sink_normalized_records_committed|pravaha_github_hdfs_sink_raw_records_committed' || true

echo "--- HDFS replay prefix (github) ---"
docker compose -f compose.yaml exec github-hdfs-sink-replay \
  ls -la "/hdfs/pravaha/replay/run_id=${RUN_ID}/" 2>/dev/null || \
  echo "(no replay landing yet — check replay workers and runner logs)"