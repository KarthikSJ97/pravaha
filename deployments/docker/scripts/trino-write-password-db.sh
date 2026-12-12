#!/usr/bin/env bash
# Write Trino htpasswd (bcrypt cost 10) from TRINO_USER / TRINO_PASSWORD.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
env_val() {
  local key=$1
  if [[ -f .env ]]; then
    local line
    line=$(grep -E "^${key}=" .env 2>/dev/null | head -1 || true)
    [[ -n "$line" ]] && echo "${line#*=}"
  fi
}
USER_NAME="${TRINO_USER:-$(env_val TRINO_USER)}"
USER_NAME="${USER_NAME:-trino}"
PASS="${TRINO_PASSWORD:-$(env_val TRINO_PASSWORD)}"
PASS="${PASS:-change-me}"
mkdir -p config/trino/auth
docker run --rm \
  --entrypoint /bin/sh \
  -v "${ROOT}/config/trino/auth:/auth" \
  -e USER_NAME="${USER_NAME}" \
  -e PASS="${PASS}" \
  httpd:2.4.62-alpine \
  -c 'htpasswd -B -C 10 -b -c /auth/password.db "$USER_NAME" "$PASS" && chmod 644 /auth/password.db'
docker run --rm \
  --entrypoint /bin/sh \
  -v "${ROOT}/config/trino/auth:/auth" \
  alpine:3.20 \
  -c 'apk add --no-cache openssl >/dev/null && openssl req -x509 -newkey rsa:2048 -sha256 -days 3650 -nodes -keyout /auth/key.pem -out /auth/cert.pem -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,DNS:trino,IP:127.0.0.1" && cat /auth/key.pem /auth/cert.pem > /auth/tls.pem && chmod 644 /auth/tls.pem /auth/key.pem /auth/cert.pem'
