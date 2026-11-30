-- Tier A Postgres bootstrap: one role and one database per service (least privilege, even locally).
-- Passwords are local-only development values (config/profiles/local.yaml); Tier B uses generated secrets.
\set ON_ERROR_STOP on
SELECT 'CREATE ROLE pulse_app LOGIN PASSWORD ''pulse-local'''  WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='pulse_app') \gexec
SELECT 'CREATE ROLE policy_admin LOGIN PASSWORD ''pulse-local''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='policy_admin') \gexec
SELECT 'CREATE ROLE debezium LOGIN REPLICATION PASSWORD ''pulse-local''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='debezium') \gexec
SELECT 'CREATE ROLE lakekeeper LOGIN PASSWORD ''pulse-local''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='lakekeeper') \gexec
SELECT 'CREATE ROLE polaris LOGIN PASSWORD ''pulse-local''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='polaris') \gexec
SELECT 'CREATE ROLE mlflow LOGIN PASSWORD ''pulse-local''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='mlflow') \gexec
SELECT 'CREATE DATABASE pulse OWNER pulse_app' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='pulse') \gexec
SELECT 'CREATE DATABASE policy_admin OWNER policy_admin' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='policy_admin') \gexec
SELECT 'CREATE DATABASE lakekeeper OWNER lakekeeper' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='lakekeeper') \gexec
SELECT 'CREATE DATABASE polaris OWNER polaris' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='polaris') \gexec
SELECT 'CREATE DATABASE mlflow OWNER mlflow' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname='mlflow') \gexec
-- Debezium may read the policy tables and create its publication there (Phase 3 grants table access).
GRANT CONNECT ON DATABASE policy_admin TO debezium;
