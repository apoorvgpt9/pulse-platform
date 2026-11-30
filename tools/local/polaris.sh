#!/usr/bin/env bash
# Tier A Iceberg REST catalog candidate: Apache Polaris (Java/Quarkus).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export POLARIS_JAVA_OPTS="-Xms128m -Xmx384m -XX:+UseSerialGC -Dquarkus.config.locations=file://$ROOT/infra/local/polaris/application.properties"
# Never inherit ambient cloud credentials: point the AWS SDK at the local S3 (RustFS) explicitly.
export AWS_REGION=ap-south-1
export AWS_ACCESS_KEY_ID="${PULSE_S3_ACCESS_KEY:-pulse-local-access}"
export AWS_SECRET_ACCESS_KEY="${PULSE_S3_SECRET_KEY:-pulse-local-secret}"
export AWS_ENDPOINT_URL_S3="http://127.0.0.1:9000"
unset AWS_SESSION_TOKEN AWS_PROFILE
exec "$ROOT/.tools/polaris/bin/server"
