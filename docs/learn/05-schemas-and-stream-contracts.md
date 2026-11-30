# 05. Schemas and stream contracts

> **In one sentence:** every PULSE topic has a written contract (an [Avro](../glossary.md#avro) schema in Git, a compatibility rule enforced by a [schema registry](../glossary.md#schema-registry), and a CI gate that checks every version against every earlier one), so a producer can change its data without breaking a consumer that is still running.

## In one picture

```mermaid
flowchart LR
  subgraph Git["Git (the source of truth)"]
    S1["schemas/avro/&lt;topic&gt;/v1.avsc ... vN.avsc"]
    T["config/topics.yaml<br/>partitions, key, retention"]
  end
  subgraph CI["CI gate (schemas.yml)"]
    G["tools/schemas_check.py<br/>vK vs v1..vK-1<br/>BACKWARD_ and FULL_TRANSITIVE"]
  end
  subgraph Run["Runtime"]
    R[("Apicurio registry<br/>ccompat API<br/>BACKWARD_TRANSITIVE per subject")]
    P[producer] -->|"0x00 + schema id + Avro bytes"| K[(Kafka topic)]
    K --> C[consumer]
    P -. registers / looks up id .-> R
    C -. fetches writer schema by id .-> R
  end
  S1 --> G
  S1 -->|pulse schemas register| R
  G -->|exit 1 blocks the merge| Git
```

A record on the wire carries only a 5-byte header (a magic byte and the schema id) before the Avro payload. Every reader resolves the *writer's* schema, fetched once by id, to its *own* reader schema.

## The problem

Kestrel's hospital gateway is about to add a field to every pre-auth request: the form version (`preauth_form_version`), because a new national form is coming. At the same moment, four Flink jobs and two decision-service pods are reading `preauth.requested`, and none of them may stop: a cashless request waiting at a hospital desk has a 15-minute SLA (chapter 12).

Without a contract, three things go wrong. A consumer written against yesterday's fields crashes on a record it cannot parse. A producer renames a field, and every consumer silently reads `null`. And the breakage is found in production, at 2 a.m., not in a pull request.

## How it works

### Concepts first

- A **schema** is the shape of a record: field names, types, defaults, documentation. Avro schemas are JSON; Avro records are compact binary without field names, so the reader needs the writer's schema to decode them.
- **Schema resolution**: Avro decodes with two schemas. The writer's schema says how the bytes were laid out; the reader's says what the program wants. Fields are matched by name; a field the reader wants but the writer did not write gets the reader's **default**; a field the writer wrote but the reader does not know is skipped.
- **Compatibility** is a promise about *versions*:
  - **BACKWARD**: a reader using the new schema can read data written with the old one (consumers upgrade first);
  - **FORWARD**: a reader using the old schema can read data written with the new one (producers upgrade first);
  - **FULL**: both. The **TRANSITIVE** variants check against *every* earlier version, not just the previous one.
- A **schema registry** stores the versions per *subject* (PULSE: `<topic>-value`), hands out the ids, and refuses a registration that breaks the subject's compatibility rule.

```mermaid
flowchart TB
  subgraph Safe["Safe changes (pass FULL_TRANSITIVE)"]
    A1["add an optional field<br/>with a default"]
    A2["remove a field<br/>that had a default"]
    A3["add a documented<br/>enum symbol with a default"]
  end
  subgraph Breaking["Breaking changes (refused)"]
    B1["rename a field"]
    B2["change a field's type<br/>(string -> int)"]
    B3["add a field<br/>without a default"]
  end
  Safe --> OK["registry: 200<br/>CI gate: exit 0"]
  Breaking --> NO["registry: 409<br/>CI gate: exit 1"]
```

### How it works here

- **Schemas live in Git**: `schemas/avro/<topic>/v1.avsc`, one directory per topic, versions numbered without gaps. `tests/contract/test_schemas.py` checks that every Avro topic in `config/topics.yaml` has a schema and vice versa, that every schema is documented and contiguous, that **no schema contains plaintext personal data** (tokens only: chapter 17), and that the generator's output matches the source schemas.
- **The registry is Apicurio 3.3.6** through its Confluent-compatible API (`/apis/ccompat/v7`), chosen over Karapace in spike 4 (ADR 0002). `pulse schemas register` registers every version and sets each subject to **BACKWARD_TRANSITIVE**.
- **The CI gate checks more than the registry does.** `tools/schemas_check.py` replays each topic's history into throw-away subjects and asks the registry, version by version, whether vK is compatible with v1..vK-1 at **two** levels: BACKWARD_TRANSITIVE (the registry's rule) and FULL_TRANSITIVE (ADR 0001, conflict C11). FULL is needed because, in B5, the *producer* upgrades first while consumers keep running with the old reader schema. It uses the all-versions endpoint, never `/versions/latest`, which only checks one version (a trap found in spike 4).
- **The topic contract** is `config/topics.yaml`: partitions (12 on the decision path), the partition key (`member_token`: chapter 04), retention, cleanup policy, and the format (`avro`, `debezium-json` for CDC, `original-bytes` for dead-letter topics). `pulse topics apply` creates topics from it at Tier A; `tools/gen_strimzi.py` renders the same file into Strimzi `KafkaTopic` resources at Tier B.
- **Records that cannot be decoded go to a dead-letter topic** (`<topic>.dlq`) with the original bytes and the error in headers, instead of stopping the job. B5 asserts that the DLQs do not grow during a rollout.

```mermaid
sequenceDiagram
  autonumber
  participant GW as Hospital gateway (producer)
  participant REG as Apicurio
  participant K as preauth.requested
  participant F as Flink temporal join (reader v1)
  GW->>REG: register v2 (adds preauth_form_version, default null)
  REG-->>GW: 200, id 12 (BACKWARD_TRANSITIVE holds)
  GW->>K: 0x00 | id 12 | Avro(v2)
  F->>K: poll
  K-->>F: record with id 12
  F->>REG: GET schema 12 (once, then cached)
  REG-->>F: writer schema v2
  Note over F: resolve writer v2 to reader v1:<br/>the unknown field is skipped
  F->>F: process as before, no restart
```

## See it run

B5 ran at Tier A and again at Tier B (kind). From `docs/_generated/b5/b5-schema-evolution-kind.json` (Tier B):

| Check | Result |
|---|---|
| requests, by writer schema | 937 on v1, 1,367 on v2 (switched 36 s into a 72 s paced replay) |
| undecided requests | 0 (v1: 0, v2: 0) |
| Flink restarts, temporal join and request features | 2 → 2 and 0 → 0 (unchanged) |
| decision-service pods | same pod ids, same container restart counts |
| dead-letter growth | 0 on all three DLQs |
| breaking v3 (`member_token` renamed and retyped) | registry **409**; CI gate **exit 1** |

The CI gate on the repository's own schemas (`make schemas-check`, `docs/_generated/schemas-check.json`): **33 of 33 checks pass**, every version at both levels.

```mermaid
timeline
  title B5 at Tier B (kind, 2026-11-30)
  section Before
    v1 only : 937 requests decided
  section Rollout (t = 36 s)
    v2 registered : schema id 12
    producer switches : 1,367 v2 requests
    consumers : no restart, DLQs flat
  section Attempt
    v3 breaking : registry 409
                : CI gate exit 1
```

## Why this way

- **ADR 0010 (Avro contracts)**: Avro over JSON Schema and Protobuf: compact, schema resolution by name, the broadest support in Flink, Kafka Connect and ClickHouse (`AvroConfluent`).
- **ADR 0002 (Apicurio)**: the registry that enforced `BACKWARD_TRANSITIVE` correctly in spike 4, with a Confluent-compatible API and SQL storage (Tier B keeps it in its own Postgres database).
- **ADR 0001, C11**: the registry rule alone (BACKWARD) would let a producer-first change break running consumers, so the gate also checks FULL_TRANSITIVE.
- *Rejected: compatibility checks only in the registry.* A breaking change would be found when a producer deploys, not in review.
- *Rejected: JSON without a schema.* No contract to check; every consumer re-implements parsing and defaults.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a field is added without a default | old data cannot be read with the new schema | CI gate (BACKWARD fails), registry 409 |
| a producer-first change only passes BACKWARD | running consumers cannot read the new records | CI gate (FULL_TRANSITIVE fails) |
| the registry is down | new producers cannot register; running clients keep working from their cached ids | registry readiness probe; producers fail fast at start |
| a record is corrupt | the job sends it to `<topic>.dlq` with the error, and continues | DLQ growth (an alert in chapter 15; B5 asserts 0) |
| someone checks `/versions/latest` only | an incompatibility with an older version slips through | the gate uses the all-versions endpoint (spike 4) |

## Check yourself

1. Why does PULSE check FULL_TRANSITIVE in CI when the registry only enforces BACKWARD_TRANSITIVE?
   <details><summary>Answer</summary>Because producers upgrade first and consumers are never restarted for a schema change. Old readers must read new data (FORWARD) as well as new readers reading old data (BACKWARD): FULL. TRANSITIVE because data from every earlier version is still in the topic and the lake.</details>
2. A v1 reader receives a v2 record with a field it does not know. What happens?
   <details><summary>Answer</summary>Avro resolution skips the writer's field the reader does not have. The reader sees exactly the v1 shape.</details>
3. Why is renaming a field breaking even if the type stays the same?
   <details><summary>Answer</summary>Avro matches fields by name (aliases aside). A new reader finds no value for the new name in old data, and has no default for it; an old reader finds no value for the old name in new data.</details>
4. What is in the 5 bytes before every PULSE Avro payload?
   <details><summary>Answer</summary>A magic byte 0 and the 4-byte schema id: the Confluent wire format, which lets any consumer fetch the exact writer schema from the registry.</details>
5. Where does an undecodable record go, and why not stop the job?
   <details><summary>Answer</summary>To `<topic>.dlq` with the original bytes and the error. Stopping would block every other request on that partition; the DLQ keeps the evidence for replay after a fix.</details>
