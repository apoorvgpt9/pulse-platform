# Phase 2 notes: streaming backbone and stream contracts

## What was built
- `config/topics.yaml` (16 topics: partitions, retention, compaction, LogAppendTime, DLQs) and
  `pulse topics apply`; `config/acls.yaml` and `tools/gen_strimzi.py` -> Strimzi KafkaTopic/KafkaUser.
- Avro schemas for all 11 Avro topics; `schemas/avro/<topic>/vN.avsc`; derived-topic contracts designed
  for determinism (no processing timestamps in payloads: per-hop latency comes from LogAppendTime).
- `pulse.common.avro`: Confluent wire format against Apicurio ccompat; epoch-ms integers on the read path.
- `tools/schemas_check.py` + `make schemas-check` + `.github/workflows/schemas.yml`: history replayed into
  ephemeral subjects, every version checked against all earlier ones under BACKWARD_ and FULL_TRANSITIVE.
- Contract tests: schema/topic coverage, snake_case, no PII-shaped fields unless *_token, member keys,
  generator output validates; B5 fixtures prove v2 passes and v3 fails the gate.
- `infra/strimzi/kafka.yaml`: TLS-only listener with mTLS, simple authorization, no superuser.

## Lessons worth teaching
- **BACKWARD_TRANSITIVE is not enough for producer-first rollouts** (ch. 05): it guarantees new readers
  read old data; B5 needs old readers to read new data too (FULL).
- **Ask the registry the right question** (ch. 05): `/versions/latest` checks one version even under a
  transitive rule (Apicurio, per Confluent's API reference); only `/versions` checks them all.
- **A PII check needs context** (ch. 17): `name` is personal data on a person and harmless on a feature.
- **Union defaults** (ch. 05): a `["null","string"]` writer cannot be read by a plain `string` reader.
