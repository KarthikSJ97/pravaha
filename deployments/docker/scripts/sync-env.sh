#!/usr/bin/env bash
# Merge deployments/docker/.env.example into .env (macOS Bash 3.2 compatible).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

EXAMPLE=".env.example"
ENV=".env"
PRESERVE_SECRETS=(GRAFANA_ADMIN_PASSWORD TRINO_PASSWORD)

get_existing() {
  local key=$1
  if [[ ! -f "$ENV" ]]; then
    return 1
  fi
  local line
  line=$(grep -E "^${key}=" "$ENV" 2>/dev/null | head -1 || true)
  [[ -z "$line" ]] && return 1
  echo "${line#*=}"
}

is_secret() {
  local key=$1 s
  for s in "${PRESERVE_SECRETS[@]}"; do
    [[ "$s" == "$key" ]] && return 0
  done
  return 1
}

should_keep_existing() {
  local key=$1 old
  old=$(get_existing "$key" || true)
  [[ -z "$old" ]] && return 1
  if is_secret "$key"; then
    [[ "$old" != "change-me" ]] && return 0
    return 1
  fi
  return 0
}

TMP="$(mktemp)"
while IFS= read -r line || [[ -n "$line" ]]; do
  case "$line" in
    ''|\#*) printf '%s\n' "$line" >>"$TMP" ;;
    *=*)
      key="${line%%=*}"
      val="${line#*=}"
      if should_keep_existing "$key"; then
        printf '%s=%s\n' "$key" "$(get_existing "$key")" >>"$TMP"
      else
        printf '%s=%s\n' "$key" "$val" >>"$TMP"
      fi
      ;;
    *) printf '%s\n' "$line" >>"$TMP" ;;
  esac
done <"$EXAMPLE"

if [[ -f "$ENV" ]]; then
  cp "$ENV" "${ENV}.bak"
fi
mv "$TMP" "$ENV"
echo "Synced $ENV from $EXAMPLE (backup at ${ENV}.bak if present)."

if is_secret GRAFANA_ADMIN_PASSWORD; then
  pw=$(get_existing GRAFANA_ADMIN_PASSWORD || true)
  if [[ -z "$pw" || "$pw" == "change-me" ]]; then
    echo "REVIEW: set GRAFANA_ADMIN_PASSWORD in $ENV (local secret; not committed)."
  else
    echo "Kept existing GRAFANA_ADMIN_PASSWORD in $ENV."
  fi
fi