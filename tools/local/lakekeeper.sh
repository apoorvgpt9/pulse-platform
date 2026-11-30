#!/usr/bin/env bash
# Tier A Iceberg REST catalog candidate: Lakekeeper (Rust, Postgres-backed).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export LAKEKEEPER__PG_DATABASE_URL_READ="postgresql://lakekeeper:pulse-local@localhost:5432/lakekeeper"
export LAKEKEEPER__PG_DATABASE_URL_WRITE="$LAKEKEEPER__PG_DATABASE_URL_READ"
# Encrypts storage credentials at rest in Postgres. Local-only value; Tier B reads it from a Secret.
export LAKEKEEPER__PG_ENCRYPTION_KEY="${PULSE_LAKEKEEPER_KEY:-pulse-local-encryption-key-not-a-secret}"
export LAKEKEEPER__LISTEN_PORT="${PULSE_LAKEKEEPER_PORT:-8281}"
export LAKEKEEPER__BIND_IP=127.0.0.1
export LAKEKEEPER__BASE_URI="http://localhost:${LAKEKEEPER__LISTEN_PORT}"
export LAKEKEEPER__AUTHZ_BACKEND=allowall
export LAKEKEEPER__METRICS_PORT=9180   # default 9000 collides with S3 (RustFS)
export RUST_LOG="${RUST_LOG:-info}"
"$ROOT/.tools/lakekeeper/lakekeeper" migrate
exec "$ROOT/.tools/lakekeeper/lakekeeper" serve
