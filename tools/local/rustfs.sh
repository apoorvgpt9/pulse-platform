#!/usr/bin/env bash
# Tier A S3-compatible object store (RustFS, Apache-2.0; replaced the MinIO community image in AS OF).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
mkdir -p "$PULSE_DATA/rustfs"
export RUSTFS_ACCESS_KEY="${PULSE_S3_ACCESS_KEY:-pulse-local-access}"
export RUSTFS_SECRET_KEY="${PULSE_S3_SECRET_KEY:-pulse-local-secret}"
export RUSTFS_ADDRESS="127.0.0.1:9000"
export RUSTFS_CONSOLE_ENABLE=false
export RUSTFS_REGION=ap-south-1
exec "$ROOT/.tools/rustfs/rustfs" server "$PULSE_DATA/rustfs"
