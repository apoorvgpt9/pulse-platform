#!/usr/bin/env bash
# Tier A Postgres 16 (Ubuntu package binaries, our own data directory). Runs as the `postgres` OS user.
# wal_level=logical is required by Debezium (policy.changes CDC, PLAN.md Phase 3).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export PULSE_DATA="${PULSE_DATA:-$ROOT/.data}"
PGBIN=/usr/lib/postgresql/16/bin
PGDATA="$PULSE_DATA/postgres"
mkdir -p "$PGDATA" "$PULSE_DATA/logs"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  runuser -u postgres -- "$PGBIN/initdb" -D "$PGDATA" -U postgres --auth-local=trust --auth-host=scram-sha-256 -E UTF8 --locale=C.UTF-8 >/dev/null
  echo "host replication all 127.0.0.1/32 scram-sha-256" >> "$PGDATA/pg_hba.conf"
fi
exec runuser -u postgres -- "$PGBIN/postgres" -D "$PGDATA" \
  -c listen_addresses=localhost -c port="${PULSE_PG_PORT:-5432}" -c unix_socket_directories=/tmp \
  -c shared_buffers=256MB -c max_connections=200 -c wal_level=logical -c max_wal_senders=10 \
  -c max_replication_slots=10 -c synchronous_commit=on -c log_min_messages=warning
