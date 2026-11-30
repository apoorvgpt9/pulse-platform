# 0002: Avro contracts in Apicurio Registry (Confluent-compatible API)

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 0 spike 4

## Context

Every topic carries Avro with a schema in a registry set to BACKWARD_TRANSITIVE (PLAN.md §5, B5). PLAN.md named Karapace or Apicurio "whichever passes the spike". The registry must also run as a native process at Tier A, where Docker may be absent.

Spike 4 ([spikes.md](../spikes.md#spike-4-in-detail-two-schema-registries)) ran the same checks against both: per-subject BACKWARD_TRANSITIVE, a compatible v2, a v3 compatible with v2 but not v1, a type change, and a full Avro round trip with confluent-kafka's serializers, including an old v1 reader reading v2 data.

## Decision

Use **Apicurio Registry 3.3.6** at every tier, with **KafkaSQL** storage (schemas live in a compacted Kafka topic, `_apicurio_registry`) and clients speaking the **Confluent-compatible API** (`/apis/ccompat/v7`) and the Confluent wire format (magic byte 0, 4-byte schema id, Avro binary). CI checks changed schemas with `POST /compatibility/subjects/{subject}/versions` (all versions).

## Alternatives considered

| Option | Why not |
|---|---|
| Karapace 6.2.4 | Passed the essential test (409 on the breaking version) but has no native distribution reachable here (not on PyPI, source archive blocked), and does not implement the all-versions compatibility endpoint (404) |
| Confluent Schema Registry | Confluent Community License, not OSI open source; PLAN.md asks for open components |
| JSON without schemas | No enforced contract; B5 would be impossible |
| Protobuf | Equally good technically. Avro wins on Flink/Iceberg tooling maturity and on schema resolution being part of the format (reader/writer schemas), which is exactly what B5 exercises |

## Consequences

- One registry at both tiers; Tier A needs only Java.
- Apicurio follows Confluent's documented semantics exactly (`/versions/latest` checks one version), so the CI gate must call the all-versions endpoint; a gate that called `/latest` would silently skip transitivity.
- KafkaSQL storage means the registry has no database of its own, but Kafka must be up first.
- Quarkus opens a management port on :9000 by default; PULSE moves it to :8781.

## What would change this

A Karapace build that runs natively and implements the all-versions endpoint, or Apicurio dropping the ccompat API.
