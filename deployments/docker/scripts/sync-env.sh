#!/usr/bin/env bash
# Merge deployments/docker/.env.example into .env:
# - Adds any missing keys from the example
# - Preserves existing .env values (especially secrets)
# - Rewrites .env to match example section order and comments
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

EXAMPLE=".env.example"
ENV=".env"

# Keys that should keep your local value when already set (not example placeholders).
PRESERVE_SECRETS=(GRAFANA_ADMIN_PASSWORD)

declare -A EXISTING=()
if [[ -f "$ENV" ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" =~ ^[[:space:]]*# ]] && continue
    [[ -z "${line// }" ]] && continue
    if [[ "$line" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
      EXISTING[${BASH_REMATCH[1]}]=${BASH_REMATCH[2]}
    fi
  done <"$ENV"
fi

is_secret() {
  local key=$1
  for s in "${PRESERVE_SECRETS[@]}"; do
    [[ "$s" == "$key" ]] && return 0
  done
  return 1
}

should_keep_existing() {
  local key=$1
  local old=${EXISTING[$key]-}
  [[ -z "$old" ]] && return 1
  if is_secret "$key"; then
    [[ "$old" != "change-me" ]] && return 0
    return 1
  fi
  return 0
}

TMP="$(mktemp)"
while IFS= read -r line || [[ -n "$line" ]]; do
  if [[ "$line" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]] && [[ ! "$line" =~ ^[[:space:]]*# ]]; then
    key=${BASH_REMATCH[1]}
    val=${BASH_REMATCH[2]}
    if should_keep_existing "$key"; then
      echo "${key}=${EXISTING[$key]}" >>"$TMP"
    else
      echo "${key}=${val}" >>"$TMP"
    fi
  else
    echo "$line" >>"$TMP"
  fi
done <"$EXAMPLE"

if [[ -f "$ENV" ]]; then
  cp "$ENV" "${ENV}.bak"
fi
mv "$TMP" "$ENV"
echo "Synced $ENV from $EXAMPLE (previous file saved to ${ENV}.bak if it existed)."

needs_review=0
for s in "${PRESERVE_SECRETS[@]}"; do
  if [[ "${EXISTING[$s]-}" == "change-me" ]] || [[ -z "${EXISTING[$s]-}" ]]; then
    echo "REVIEW: set $s in $ENV (local secret; not committed)."
    needs_review=1
  fi
done
if [[ $needs_review -eq 0 ]] && [[ -n "${EXISTING[GRAFANA_ADMIN_PASSWORD]-}" ]]; then
  echo "Kept existing GRAFANA_ADMIN_PASSWORD in $ENV."
fi