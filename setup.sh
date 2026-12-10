#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

if [[ "${1:-}" != "" && "${1:-}" != "--no-download" ]]; then
  echo "Usage: bash setup.sh [--no-download]" >&2
  exit 2
fi

command -v python3 >/dev/null || { echo "Python 3.10+ required"; exit 1; }
command -v docker >/dev/null || { echo "Docker Desktop / Docker Engine required"; exit 1; }
command -v curl >/dev/null || { echo "curl required"; exit 1; }

python3 - <<'PY'
import sys
if sys.version_info < (3, 10):
    raise SystemExit("Python 3.10 or newer required")
PY

python3 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt

if [[ ! -f .env ]]; then
  cp .env.example .env
  echo "Created local .env (development values only)"
fi

docker compose up -d db
for i in $(seq 1 30); do
  if docker compose exec -T db sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"'  >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

docker compose exec -T db sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"' 
if [[ "${1:-}" != "--no-download" ]]; then
  bash scripts/download_data.sh
fi
python -m taxi_pipeline.cli init-db
printf '\nSetup complete. Next: .venv/bin/python -m taxi_pipeline.cli batch --sample-rows 20000\n'
