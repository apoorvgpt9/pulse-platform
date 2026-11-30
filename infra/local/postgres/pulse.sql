-- The decision store (ADR 0013): decisions keyed by (request_id, decision_version), the transactional outbox,
-- and the hospital notifier simulator's inbox. Idempotent DDL; applied by `pulse decide init-db`.
CREATE TABLE IF NOT EXISTS decisions (
    request_id            text        NOT NULL,
    decision_version      integer     NOT NULL,
    decision_id           text        NOT NULL UNIQUE,
    member_token          text        NOT NULL,
    hospital_id           text        NOT NULL,
    outcome               text        NOT NULL,
    is_final              boolean     NOT NULL,
    approved_amount_paise bigint,
    reason_codes          text[]      NOT NULL,
    decided_by            text        NOT NULL,
    fraud_score           double precision,
    model_name            text,
    model_version         text,
    model_sha256          text,
    feature_set           text,
    input_topic           text        NOT NULL,
    input_partition       integer     NOT NULL,
    input_offset          bigint      NOT NULL,
    decided_at            timestamptz NOT NULL,
    record                bytea       NOT NULL,   -- the Avro decision exactly as produced (re-emitted byte for byte)
    explanation           jsonb       NOT NULL,   -- logged features + versions, rules, score, SHAP top-k, trace id
    published             boolean     NOT NULL DEFAULT false,  -- its Kafka transaction committed
    PRIMARY KEY (request_id, decision_version)
);
-- the input that produced a decision (a re-processed offset finds its stored decision)
CREATE UNIQUE INDEX IF NOT EXISTS decisions_by_input ON decisions (input_topic, input_partition, input_offset, decision_version);
-- S1 enforced by the database: at most one final decision per request
CREATE UNIQUE INDEX IF NOT EXISTS decisions_one_final ON decisions (request_id) WHERE is_final;

CREATE TABLE IF NOT EXISTS outbox (
    notification_id text        PRIMARY KEY,      -- the idempotency key the hospital sees
    request_id      text        NOT NULL,
    decision_id     text        NOT NULL,
    hospital_id     text        NOT NULL,
    payload         jsonb       NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    delivered_at    timestamptz,
    attempts        integer     NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at) WHERE delivered_at IS NULL;

-- the hospital notifier simulator's own store: one row per notification, deliveries counted
CREATE TABLE IF NOT EXISTS hospital_inbox (
    notification_id text        PRIMARY KEY,
    hospital_id     text        NOT NULL,
    payload         jsonb       NOT NULL,
    first_received  timestamptz NOT NULL DEFAULT now(),
    deliveries      integer     NOT NULL DEFAULT 1
);

-- Phase 8: the human review queue (ADR 0023). One case per PEND decision, opened in the decision service's
-- transaction. `version` is the optimistic-concurrency counter: an action names the version it saw and applies
-- only if the case is still at that version and undecided; applying it increments the version. The 40-minute SLA
-- escalation only raises priority (escalated_at), so it never invalidates what a reviewer is looking at.
CREATE TABLE IF NOT EXISTS review_cases (
    request_id              text        PRIMARY KEY,
    member_token            text        NOT NULL,
    hospital_id             text        NOT NULL,
    request_type            text        NOT NULL,
    status                  text        NOT NULL,   -- OPEN | SUPERVISOR | DECIDED
    version                 integer     NOT NULL DEFAULT 0,
    reason_codes            text[]      NOT NULL,
    fraud_score             double precision,
    high_risk               boolean     NOT NULL,
    estimated_cost_paise    bigint      NOT NULL,
    approvable_amount_paise bigint,                 -- what the rules would approve (min of estimate, SI, sub-limit)
    opened_at               timestamptz NOT NULL,
    sla_deadline            timestamptz NOT NULL,
    escalated_at            timestamptz,
    supervisor_at           timestamptz,
    decided_by              text,                   -- REVIEWER | SLA_TIMER
    final_action            text,                   -- APPROVE | REJECT
    final_amount_paise      bigint,
    actor                   text,                   -- reviewer id, or sla-timer
    winning_action_id       text,
    decided_at              timestamptz,
    trace_id                text        NOT NULL
);
CREATE INDEX IF NOT EXISTS review_queue ON review_cases (sla_deadline) WHERE status <> 'DECIDED';

-- every action attempt, applied or not (the audit trail), and the reviewer.actions outbox (applied reviewer
-- actions carry their Avro record; the relay publishes them and stamps published_at)
CREATE TABLE IF NOT EXISTS review_actions (
    action_id        text        PRIMARY KEY,
    request_id       text        NOT NULL,
    source           text        NOT NULL,   -- REVIEWER | SLA_TIMER
    actor            text        NOT NULL,
    action           text        NOT NULL,   -- APPROVE | REJECT | ESCALATE | AUTO_APPROVE | SUPERVISOR
    expected_version integer     NOT NULL,
    result           text        NOT NULL,   -- APPLIED | CONFLICT
    detail           text,
    record           bytea,
    created_at       timestamptz NOT NULL DEFAULT now(),
    published_at     timestamptz
);
CREATE INDEX IF NOT EXISTS review_actions_unpublished ON review_actions (created_at)
    WHERE record IS NOT NULL AND published_at IS NULL;
