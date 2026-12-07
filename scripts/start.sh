#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if ! docker compose version >/dev/null 2>&1; then
  echo 'Install Docker Desktop with Docker Compose v2 and open it first.' >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo 'Docker daemon is not running. Start Docker Desktop first.' >&2
  exit 1
fi
if [[ ! -f .env ]]; then
  umask 077
  password=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
  printf 'POSTGRES_PASSWORD=%s\nEVENT_INTERVAL=1\nDASHBOARD_BIND=127.0.0.1\nDASHBOARD_PORT=8501\n' "$password" > .env
fi
docker compose up --build -d
echo 'Dashboard: http://localhost:8501 (default port)'
echo 'Inspect: docker compose ps -a'
