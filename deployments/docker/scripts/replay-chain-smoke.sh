#!/usr/bin/env bash
# Slice 3: replay-runner → normalizer-replay → hdfs-sink-replay (dev-smoke-1).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUN_ID="${PRAVAHA_REPLAY_RUN_ID:-dev-smoke-1}"
export PRAVAHA_REPLAY_RUN_ID="$RUN_ID"

bash scripts/up-replay.sh

export PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=true
bash scripts/replay-smoke.sh

NORM_PORT="${PRAVAHA_OSM_NORMALIZER_REPLAY_HOST_PORT:-18093}"
SINK_PORT="${PRAVAHA_OSM_HDFS_SINK_REPLAY_HOST_PORT:-18086}"
bash ../../benchmarks/scripts/wait-replay-pipeline.sh "${RUN_ID}" "${BENCHMARK_PIPELINE_TIMEOUT:-120}" || true

echo "--- replay-runner ---"
curl -sf "http://localhost:${PRAVAHA_REPLAY_RUNNER_HOST_PORT:-18085}/metrics" \
  | grep -E 'pravaha_replay_runner_messages_published|pravaha_replay_runner_publish_errors' || true

echo "--- osm-normalizer-replay ---"
curl -sf "http://localhost:${NORM_PORT}/metrics" \
  | grep -E 'pravaha_osm_normalizer_events_published|pravaha_osm_normalizer_raw_messages' || true

echo "--- osm-hdfs-sink-replay ---"
curl -sf "http://localhost:${SINK_PORT}/metrics" \
  | grep -E 'pravaha_osm_hdfs_sink_batches_committed|pravaha_osm_hdfs_sink_records_committed' || true

echo "--- HDFS replay prefix ---"
docker compose -f compose.yaml exec osm-hdfs-sink-replay \
  ls -la "/hdfs/pravaha/replay/run_id=${RUN_ID}/" 2>/dev/null || \
  echo "(no replay landing yet — check replay workers and runner logs)"

echo "When finished: set PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=false in deployments/docker/.env, then run:"
echo "  docker compose -f deployments/docker/compose.yaml up -d --force-recreate replay-runner"