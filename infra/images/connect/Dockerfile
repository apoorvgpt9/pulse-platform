# Kafka Connect for Strimzi with the Debezium Postgres connector (Tier B). Strimzi's in-cluster image build would
# download the plugin from Maven, which pods here cannot reach, so the image is built on the host (ADR 0005).
ARG BASE=quay.io/strimzi/kafka:1.3.1-kafka-4.3.2
FROM ${BASE}
USER root:root
COPY plugins/ /opt/kafka/plugins/
USER 1001
