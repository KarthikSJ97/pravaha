#!/usr/bin/env bash
# One-shot replay smoke: enable worker, publish dev-smoke-1 dataset, show topic + metrics.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
RUN_ID="${PRAVAHA_REPLAY_RUN_ID:-dev-smoke-1}"
export PRAVAHA_REPLAY_RUNNER_WORKER_ENABLED=true
export PRAVAHA_REPLAY_RUN_ID="$RUN_ID"
docker compose -f compose.yaml up -d --build --force-recreate replay-runner
echo "Waiting for replay-runner publish..."
sleep 8
curl -sf "http://localhost:${PRAVAHA_REPLAY_RUNNER_HOST_PORT:-18085}/metrics" | grep pravaha_replay_runner_messages || true
docker compose -f compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep "pravaha.replay.${RUN_ID}" || true