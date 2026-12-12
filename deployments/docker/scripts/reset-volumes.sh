#!/usr/bin/env bash
# Destructive: removes named Compose volumes for the dev profile.
set -euo pipefail
if [[ "${PRAVAHA_CONFIRM_DESTROY:-}" != "yes" ]]; then
  echo "Refusing to delete volumes. Re-run with PRAVAHA_CONFIRM_DESTROY=yes" >&2
  exit 1
fi
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose -f compose.yaml down -v
echo "Dev profile volumes removed."