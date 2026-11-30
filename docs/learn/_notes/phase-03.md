# Phase 3 notes: CDC and the temporal policy join

## What was built
- `infra/local/postgres/policy_admin.sql`: insert-only bitemporal version tables, publication, grants.
- Tier A Kafka Connect + Debezium 3.7.1 (`tools/local/connect.sh`, `infra/local/connect/`).
- `flink/jobs/temporal-policy`: decode (DLQ on failure) -> dedupe retries -> keyed temporal join with
  broadcast network status -> preauth.validated (at-least-once) + policy.corrections (exactly-once).
- `src/pulse/replay/files.py` (replay Parquet into Kafka/Postgres in delivery order),
  `reference.py` (batch reference), `harness.py` (Flink REST, Connect, topic reset, lag, read-all).
- Generator: planted backdated endorsements; warm-up policy changes now in the seed; warm-up network
  changes delivered at window start (topic history).

## Lessons worth teaching
- **Speculate, then correct** (ch. 06): joining with what is known now and correcting later gives seconds
  latency AND full-knowledge correctness at the end. The test compares the *final* revision.
- **Connector state lives in Kafka, keyed by name** (ch. 06): same name = resume, no snapshot.
- **A missing topic can stall a healthy-looking connector** (ch. 06, 15): RUNNING status, zero errors,
  only producer WARNs about an unknown topic; detect by counting what arrives, not by status pages.
- **Flink type extraction and lambdas** (ch. 07): lambda SerializationSchemas fail at submission; use
  small concrete classes.
- **Startup races inflate corrections** (ch. 06): absorb reference data before traffic.
