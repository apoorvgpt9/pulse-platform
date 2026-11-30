#!/usr/bin/env bash
# Tier A MLflow tracking server + model registry: Postgres backend store (the `mlflow` database, psycopg 3
# driver), artifacts on the local filesystem served through the server (Tier B: S3 on RustFS). ADR 0014.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
mkdir -p "$ROOT/.data/mlflow-artifacts"
export MLFLOW_DISABLE_AGENT_HINT=1
exec "$ROOT/.venv/bin/mlflow" server \
  --backend-store-uri "postgresql+psycopg://mlflow:pulse-local@localhost:5432/mlflow" \
  --artifacts-destination "$ROOT/.data/mlflow-artifacts" \
  --host 127.0.0.1 --port "${PULSE_MLFLOW_PORT:-5000}" --workers 1
