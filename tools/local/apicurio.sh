#!/usr/bin/env bash
# Tier A schema registry: Apicurio Registry 3.x (Quarkus) with KafkaSQL storage (schemas live in a
# compacted Kafka topic, like Karapace/Confluent). Confluent-compatible API: /apis/ccompat/v7.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export QUARKUS_HTTP_PORT="${PULSE_REGISTRY_PORT:-8081}"
export QUARKUS_HTTP_HOST=localhost
# Quarkus opens a management interface on :9000 by default, which collides with S3 (RustFS).
export QUARKUS_MANAGEMENT_PORT=8781
export QUARKUS_MANAGEMENT_HOST=localhost
export QUARKUS_HTTP_ACCESS_LOG_ENABLED=false
export APICURIO_STORAGE_KIND=kafkasql
export APICURIO_KAFKASQL_BOOTSTRAP_SERVERS="${PULSE_KAFKA_BOOTSTRAP:-localhost:9092}"
export APICURIO_KAFKASQL_TOPIC=_apicurio_registry
# Confluent-compat ids are content ids by default (the same schema text has the same id, as in Confluent).
# Legacy id mode (global ids per version) stays off.
export APICURIO_REST_DELETION_ARTIFACT_ENABLED=true
export APICURIO_REST_DELETION_ARTIFACT_VERSION_ENABLED=true
export APICURIO_REST_DELETION_GROUP_ENABLED=true
exec java -Xms128m -Xmx384m -XX:+UseSerialGC -jar "$ROOT/.tools/apicurio/quarkus-run.jar"
