-- Real-time analytics (ADR 0016): ClickHouse consumes `decisions` and `stay.events` straight from Kafka.
-- Kafka engine tables decode the Confluent-framed Avro through the registry; materialised views write to
-- ReplacingMergeTree tables keyed by each record's identity, so a redelivered or re-emitted record (the
-- Kafka engine is at least once; the decision service re-emits stored bytes after a crash) collapses on merge.
-- Queries that must be exact read with FINAL. Undecodable records go to `pulse.kafka_errors`.
-- Statements are separated by lines containing only ';;' (applied one by one by pulse.analytics.store).

CREATE DATABASE IF NOT EXISTS pulse
;;
CREATE TABLE IF NOT EXISTS pulse.kafka_errors
(
    topic String,
    kafka_partition Int64,
    kafka_offset Int64,
    error String,
    raw String,
    seen_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (topic, kafka_partition, kafka_offset)
;;
CREATE TABLE IF NOT EXISTS pulse.decisions
(
    decision_id String,
    request_id String,
    decision_version Int32,
    member_token String,
    hospital_id String,
    policy_id String,
    request_type LowCardinality(String),
    outcome LowCardinality(String),
    is_final Bool,
    approved_amount_paise Nullable(Int64),
    reason_codes Array(String),
    decided_by LowCardinality(String),
    fraud_score Nullable(Float64),
    model_version Nullable(String),
    challenger_score Nullable(Float64),
    flags Array(String),
    input_topic LowCardinality(String),
    input_partition Int32,
    input_offset Int64,
    request_event_time DateTime64(3, 'UTC'),
    request_ingest_time DateTime64(3, 'UTC'),
    decided_at DateTime64(3, 'UTC'),
    sla_deadline Nullable(DateTime64(3, 'UTC')),
    trace_id String,
    kafka_partition Int64,
    kafka_offset Int64,
    decision_ingest_time DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(request_ingest_time)
ORDER BY (request_id, decision_version)
;;
CREATE TABLE IF NOT EXISTS pulse.decisions_queue
(
    decision_id String,
    request_id String,
    decision_version Int32,
    member_token String,
    hospital_id String,
    policy_id String,
    request_type String,
    outcome String,
    is_final Bool,
    approved_amount_paise Nullable(Int64),
    reason_codes Array(String),
    decided_by String,
    fraud_score Nullable(Float64),
    model_version Nullable(String),
    challenger_score Nullable(Float64),
    flags Array(String),
    input_topic String,
    input_partition Int32,
    input_offset Int64,
    request_event_time DateTime64(3, 'UTC'),
    request_ingest_time DateTime64(3, 'UTC'),
    decided_at DateTime64(3, 'UTC'),
    sla_deadline Nullable(DateTime64(3, 'UTC')),
    trace_id String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{bootstrap}', kafka_topic_list = 'decisions', kafka_group_name = '{group_prefix}decisions',
         kafka_format = 'AvroConfluent', kafka_num_consumers = 1, kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 1000, format_avro_schema_registry_url = '{registry}'
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.decisions_mv TO pulse.decisions AS
SELECT decision_id, request_id, decision_version, member_token, hospital_id, policy_id, request_type, outcome,
       is_final, approved_amount_paise, reason_codes, decided_by, fraud_score, model_version, challenger_score, flags,
       input_topic, input_partition, input_offset, request_event_time, request_ingest_time, decided_at, sla_deadline,
       trace_id, _partition AS kafka_partition, _offset AS kafka_offset,
       toDateTime64(assumeNotNull(_timestamp_ms), 3, 'UTC') AS decision_ingest_time
FROM pulse.decisions_queue
WHERE length(_error) = 0
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.decisions_errors_mv TO pulse.kafka_errors AS
SELECT 'decisions' AS topic, _partition AS kafka_partition, _offset AS kafka_offset, _error AS error,
       _raw_message AS raw
FROM pulse.decisions_queue
WHERE length(_error) > 0
;;
CREATE TABLE IF NOT EXISTS pulse.stay_events
(
    event_id String,
    admission_id String,
    member_token String,
    hospital_id String,
    event_type LowCardinality(String),
    amount_paise Int64,
    room_category Nullable(String),
    event_time DateTime64(3, 'UTC'),
    trace_id String,
    kafka_partition Int64,
    kafka_offset Int64,
    ingest_time DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(ingest_time)
ORDER BY (event_id)
;;
CREATE TABLE IF NOT EXISTS pulse.stay_events_queue
(
    event_id String,
    admission_id String,
    member_token String,
    hospital_id String,
    event_type String,
    amount_paise Int64,
    room_category Nullable(String),
    event_time DateTime64(3, 'UTC'),
    trace_id String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{bootstrap}', kafka_topic_list = 'stay.events', kafka_group_name = '{group_prefix}stay',
         kafka_format = 'AvroConfluent', kafka_num_consumers = 1, kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 1000, format_avro_schema_registry_url = '{registry}'
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.stay_events_mv TO pulse.stay_events AS
SELECT event_id, admission_id, member_token, hospital_id, event_type, amount_paise, room_category, event_time, trace_id,
       _partition AS kafka_partition, _offset AS kafka_offset,
       toDateTime64(assumeNotNull(_timestamp_ms), 3, 'UTC') AS ingest_time
FROM pulse.stay_events_queue
WHERE length(_error) = 0
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.stay_errors_mv TO pulse.kafka_errors AS
SELECT 'stay.events' AS topic, _partition AS kafka_partition, _offset AS kafka_offset, _error AS error,
       _raw_message AS raw
FROM pulse.stay_events_queue
WHERE length(_error) > 0
;;
-- per-hop instants: the LogAppendTime of each request's record on each topic of the automated path (B1's
-- per-hop breakdown, B7's latency per hop). One Kafka engine table reads the three preauth topics; each message's
-- writer schema comes from the registry, and `revision` is absent from preauth.requested (default 0).
CREATE TABLE IF NOT EXISTS pulse.hops
(
    topic LowCardinality(String),
    request_id String,
    version Int32,
    kafka_partition Int64,
    kafka_offset Int64,
    ingest_time DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
ORDER BY (request_id, topic, version, kafka_partition, kafka_offset)
;;
CREATE TABLE IF NOT EXISTS pulse.preauth_queue
(
    request_id String,
    revision Int32
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{bootstrap}', kafka_topic_list = 'preauth.requested,preauth.validated,preauth.enriched',
         kafka_group_name = '{group_prefix}preauth', kafka_format = 'AvroConfluent', kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream', kafka_flush_interval_ms = 1000,
         format_avro_schema_registry_url = '{registry}', input_format_avro_allow_missing_fields = 1
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.preauth_hops_mv TO pulse.hops AS
SELECT _topic AS topic, request_id, revision AS version, _partition AS kafka_partition, _offset AS kafka_offset,
       toDateTime64(assumeNotNull(_timestamp_ms), 3, 'UTC') AS ingest_time
FROM pulse.preauth_queue
WHERE length(_error) = 0
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.preauth_errors_mv TO pulse.kafka_errors AS
SELECT _topic AS topic, _partition AS kafka_partition, _offset AS kafka_offset, _error AS error, _raw_message AS raw
FROM pulse.preauth_queue
WHERE length(_error) > 0
;;
CREATE MATERIALIZED VIEW IF NOT EXISTS pulse.decision_hops_mv TO pulse.hops AS
SELECT 'decisions' AS topic, request_id, decision_version AS version, kafka_partition, kafka_offset,
       decision_ingest_time AS ingest_time
FROM pulse.decisions
