# 09. Features: online, offline and point-in-time correctness

> **In one sentence:** a feature value is only trustworthy if you can say exactly which inputs it saw; PULSE defines "saw" with the broker's clock, so the vector logged with each decision can be recomputed offline, bit for bit, from history.

## In one picture

```mermaid
sequenceDiagram
  participant H as Hospital H07
  participant K as Kafka (ingest time = broker clock)
  participant F as Flink request features
  participant D as Decision service
  Note over K: visibility rule: input X is visible to request R iff<br/>ingest(X) + lag(topic) < ingest(R)  (ties: rank, partition, offset)
  H->>K: request R1 (ingest 10:00:00.0)
  H->>K: interim bill B (ingest 10:00:03.2)
  H->>K: request R2 (ingest 10:00:03.9)
  K->>F: R1, B, R2 (any order, any delay)
  F->>F: R1 sees nothing of B (B is later)
  F->>F: R2 does not see B (10:00:03.2 + 1 s lag > 10:00:03.9)
  F->>D: vectors for R1, R2 (logged with each decision)
  Note over F,D: offline, the same rule over the Iceberg history<br/>gives the same vectors (B4)
```

## The problem

A model trained on "requests per hospital in the last 24 hours" must be served the *same* definition at decision time. Two classic failures break this:

1. **Training-serving skew**: training computes the feature in SQL over a table, while serving reads a counter that a stream job updates. The definitions drift apart.
2. **Point-in-time leakage**: training computes the feature "as of" the request using everything in the table, including events that had not yet *arrived* when the decision was made.

Reading the online store at decision time does not fix either: the value depends on how far the stream job had got at that instant, which no offline computation can reproduce.

## How it works

### Concepts first

- **Online features**: computed continuously and served at decision time (here: by Flink, written to Valkey and into the request's enriched record).
- **Offline features**: recomputed from history for training and audits.
- **Point-in-time (PIT) correct**: an offline value uses only what the online system could have seen at that moment.
- **Two clocks** (ADR 0029): *event time* says what a window contains ("admissions in the last 30 days" = event times in [t − 30 d, t)); *ingest time* (the broker's `LogAppendTime`) says what was known.
- **Visibility lag**: a per-topic delay (1 s for requests and stay events, 30 s for decisions, longer than a decision-service transaction). A request waits for nothing, because inputs within the lag are by definition not yet visible.
- **Exact vs approximate features**: 21 features are exact (counts, sums, ratios over integers); one is a t-digest median (approximate, checked by rank error), and two are derived from it.

### How it works here

- **One definition file**: `config/features/core.yaml` defines 24 request features, their entities, windows, sources and versions (ADR 0025). The Flink job (`PitFeatures.java`) and the Python reference (`src/pulse/features/offline.py`) both read it, and the Python mirrors the Java arithmetic operation for operation (same IEEE-754 doubles).
- **Watermarks in the visibility domain**: Flink stamps each input with ingest + lag, and generates watermarks per Kafka partition (`IngestWatermarks`). A busy partition follows its records; a quiet one is assumed complete up to *now − 900 ms* only if its last record was fresh. A request is evaluated once the watermark passes its ingest time, which with the lags is normally already true when it arrives.
- **Seven keyed entity operators** (member, admission, hospital, hospital × procedure, city × procedure, phone token, address token) each keep their inputs and evaluate requests over the visible ones. An assembler joins the parts into one vector, which goes into `preauth.enriched` with the request and into Valkey.
- **The vector is logged with the decision** (Chapter 10), with feature names and versions. B4 compares it with an offline recomputation over the Iceberg history (Chapter 13).
- **Late visibility exceptions**: an input that arrives after the watermark passed its visibility time may have been missed by an earlier request. It is counted per key (in the vector) and as a metric; B4 requires zero.

```mermaid
flowchart LR
  subgraph Online["at decision time"]
    V[(preauth.validated)] --> E[entity operators]
    S[(stay.events)] --> E
    DD[(decisions)] --> E
    E --> A[assembler] --> EN[(preauth.enriched<br/>vector logged)]
  end
  subgraph Offline["afterwards"]
    I[(Iceberg raw.events:<br/>bytes + partition, offset,<br/>ingest time)] --> PY[Python reference<br/>same YAML, same rule]
    I --> BF[Kappa backfill:<br/>same Flink code]
  end
  EN --> CMP{equal?}
  PY --> CMP
  BF --> CMP
```

## See it run

| Run | Vectors | Exact features equal | Median within tolerance | Late visibility exceptions |
|---|---|---|---|---|
| Phase 4, 1 day (`docs/_generated/phase4/request-features-vs-offline.json`) | 4,487 | 21 / 21, all vectors | 4,487 / 4,487 | 0 |
| B4, 30 days, offline reference over Iceberg (Chapter 13) | 61,051 | 21 / 21, all vectors | 61,051 | 0 |
| B4, Kappa backfill vs logged | 61,051 | 0 differences in any feature | — | — |

A finding worth teaching: the first 30-day B4 run reported 810 skewed vectors. They came from the *reference*, not the pipeline: it pruned inputs by ingest time on the assumption that ingest is never much earlier than event time. A compressed replay whose simulated dates run past today's wall clock breaks that assumption: records are "ingested" before their simulated event time. The fix prunes by event time only, and a property test now compares the reference with brute force on worlds where the two clocks are independent (`tests/unit/features/test_offline_reference.py`).

How B4 proves there is no training–serving skew:

```mermaid
flowchart LR
  subgraph Online["online, at decision time"]
    E1[(events as they arrive)] --> FJ[Flink request features] --> LOG["logged vector<br/>on decisions"]
  end
  subgraph Offline["offline, later"]
    ICE[(Iceberg: every event<br/>with its ingest time)] --> REF["reference: what was<br/>visible at ingest time T"]
    ICE --> BF[Kappa backfill:<br/>the same Flink code]
  end
  LOG --> CMP{equal?}
  REF --> CMP
  BF --> CMP
  CMP -->|"61,051 / 61,051"| OK[0 skew]
```

## Why this way

- **ADR 0029**: two clocks, ingest-time visibility. *Rejected:* reading Valkey at decision time (not reproducible); event-time PIT with waiting (decisions would wait for skewed clocks and 6-hour-late batches); heartbeat records in every partition (pollutes shared topics).
- **ADR 0025**: one YAML for definitions. *Rejected:* separate SQL for training (drifts).
- **ADR 0012**: Feast with a thin in-house registry. The registry here is the YAML; Feast is a possible serving layer (spike 5) but not on the decision path.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| an input is delivered more than 900 ms after its append while its partition looks quiet | a request may miss it: a late visibility exception | counted in each vector and as a metric; B4 fails on any |
| the machine is saturated (unpaced replay on 4 cores) | delivery is delayed; thousands of exceptions (measured: 23,752 summed over a 2-day run) | B4; the operating envelope is "not CPU-saturated" (ADR 0029) |
| someone edits a feature in one engine only | online and offline diverge | both read one YAML; B4 and the Phase 4 test compare every vector |
| a feature's definition changes | its version changes; logged vectors keep the old version | vector entries carry `version` |

## Check yourself

1. Why is "the value in the online store at decision time" not a reproducible feature?
   <details><summary>Answer</summary>It depends on how far the stream job had processed at that instant, which is not recorded anywhere; no offline computation can know it.</details>
2. What does the 1-second visibility lag buy, and what does it cost?
   <details><summary>Answer</summary>It buys zero waiting: inputs younger than 1 s are by definition not visible, so the watermark has normally passed the request when it arrives. It costs freshness: an interim bill ingested 0.5 s before the request is not in that request's vector.</details>
3. Why does `decisions` have a 30-second lag?
   <details><summary>Answer</summary>Decisions are written in Kafka transactions: a record carries its append time but becomes readable only at commit. The lag covers the longest transaction (10 s timeout) plus margin.</details>
4. The backfill and the online job are the same code. Why is the Python reference still needed?
   <details><summary>Answer</summary>The same code would repeat the same bug. The reference is an independent implementation of the definitions, so agreement means the definition was computed, not just repeated.</details>
