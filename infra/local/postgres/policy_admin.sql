-- The synthetic policy administration system (source of the policy.changes CDC stream, Phase 3).
--
-- Bitemporal and insert-only (src/pulse/generator/policy_admin.py explains why): every endorsement inserts
-- new versions; a backdated one restates later versions. effective_from = valid time, recorded_at =
-- transaction time. Times are epoch milliseconds (BIGINT) everywhere in PULSE, which also keeps Debezium's
-- temporal-type conversions out of the contract.
\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS policy_versions (
    policy_id          TEXT    NOT NULL,
    version_no         INTEGER NOT NULL,
    effective_from     BIGINT  NOT NULL,   -- valid time
    recorded_at        BIGINT  NOT NULL,   -- transaction time
    status             TEXT    NOT NULL CHECK (status IN ('ACTIVE', 'CANCELLED')),
    policy_type        TEXT    NOT NULL CHECK (policy_type IN ('INDIVIDUAL', 'FLOATER')),
    city               TEXT    NOT NULL,
    start_date         BIGINT  NOT NULL,
    sum_insured_paise  BIGINT  NOT NULL CHECK (sum_insured_paise > 0),
    si_utilised_paise  BIGINT  NOT NULL CHECK (si_utilised_paise >= 0),
    room_cap           TEXT    NOT NULL,
    PRIMARY KEY (policy_id, version_no)
);

CREATE TABLE IF NOT EXISTS member_versions (
    member_token   TEXT    NOT NULL,       -- HMAC token; identity lives only in the PII vault
    version_no     INTEGER NOT NULL,
    effective_from BIGINT  NOT NULL,
    recorded_at    BIGINT  NOT NULL,
    policy_id      TEXT    NOT NULL,
    status         TEXT    NOT NULL CHECK (status IN ('ACTIVE', 'REMOVED')),
    covered_from   BIGINT  NOT NULL,
    relation       TEXT    NOT NULL,
    age_band       TEXT    NOT NULL,
    gender         TEXT    NOT NULL,
    ped_codes      TEXT    NOT NULL DEFAULT '',
    PRIMARY KEY (member_token, version_no)
);

CREATE INDEX IF NOT EXISTS member_versions_policy ON member_versions (policy_id);

-- Insert-only: updates and deletes would silently rewrite history, so they are refused.
CREATE OR REPLACE FUNCTION refuse_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'policy admin tables are insert-only (bitemporal versions); insert a new version instead';
END $$;
DROP TRIGGER IF EXISTS policy_versions_insert_only ON policy_versions;
CREATE TRIGGER policy_versions_insert_only BEFORE UPDATE OR DELETE ON policy_versions
    FOR EACH ROW EXECUTE FUNCTION refuse_rewrite();
DROP TRIGGER IF EXISTS member_versions_insert_only ON member_versions;
CREATE TRIGGER member_versions_insert_only BEFORE UPDATE OR DELETE ON member_versions
    FOR EACH ROW EXECUTE FUNCTION refuse_rewrite();

-- Debezium reads through this publication (created by the table owner; Debezium only needs REPLICATION).
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'pulse_policy_pub') THEN
        CREATE PUBLICATION pulse_policy_pub FOR TABLE policy_versions, member_versions;
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON policy_versions, member_versions TO debezium;
