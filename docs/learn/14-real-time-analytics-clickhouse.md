# 14. Real-time analytics with ClickHouse

> **In one sentence:** ClickHouse reads the decision and stay-event topics itself, deduplicates them by record identity, and answers operational questions (turnaround against the SLA, approval and fraud-flag rates, hospital scorecards, per-hop latency) within about a second of each decision.

## In one picture

```mermaid
flowchart LR
  subgraph Kafka
    D[(decisions)]
    S[(stay.events)]
    P[(preauth.requested / validated / enriched)]
  end
  subgraph CH["ClickHouse (pulse database)"]
    KD["decisions_queue<br/>Kafka engine, AvroConfluent"] --> MD[["decisions_mv"]] --> TD[("decisions<br/>ReplacingMergeTree<br/>(request_id, decision_version)")]
    KS["stay_events_queue"] --> MS[["stay_events_mv"]] --> TS[("stay_events<br/>by event_id")]
    KP["preauth_queue<br/>3 topics, 3 schemas"] --> MP[["preauth_hops_mv"]] --> TH[("hops<br/>broker time per topic")]
    TD --> MH[["decision_hops_mv"]] --> TH
    KD & KS & KP -. undecodable .-> TE[("kafka_errors")]
  end
  D --> KD
  S --> KS
  P --> KP
  REG[schema registry<br/>ccompat API] -.writer schemas.-> KD & KS & KP
```

## The problem

At 11:00 the operations lead at Kestrel wants to know four things. How many cashless decisions breached the 60-minute SLA today? Which hospitals have unusual approval rates? Is the fraud-flag rate drifting? Where does the decision path spend its time? Postgres holds the decisions, but it serves the effectively-once write path (Chapter 08) and should not run analytical scans. The lakehouse (Chapter 13) holds history, but its commits are checkpoint-paced and its readers are batch engines. Operations need fresh answers from a store built for aggregation.

## How it works

### Concepts first

- **Columnar OLAP store**: data is stored by column and compressed, so aggregations over millions of rows read only the columns they need. ClickHouse does this on one node with a single binary.
- **Kafka engine table**: a table that *is* a Kafka consumer. Selecting from it consumes; a **materialised view** selects from it continuously and inserts into a normal table. The consumer group's offsets live in Kafka.
- **ReplacingMergeTree**: rows with the same sorting key collapse into one during background merges. `SELECT ... FINAL` collapses at read time, which gives exact answers even before merges run.
- **AvroConfluent**: ClickHouse's decoder for the Confluent wire format; it fetches each writer schema from the registry by id.

### How it works here

- **The DDL** is `src/pulse/analytics/clickhouse.sql`, applied by `pulse.analytics.store.init`. Each topic gets a Kafka engine table (`read_committed`, so aborted decision transactions never appear), a materialised view, a ReplacingMergeTree table keyed by record identity, and an error view that writes undecodable messages to `kafka_errors` with their coordinates (`kafka_handle_error_mode='stream'`).
- **At least once, exact anyway**: the Kafka engine may redeliver after a restart, and the decision service re-emits stored bytes after a crash. Either way the duplicate has the same key, so it collapses.
- **Hops**: one Kafka engine table reads the three preauth topics. Each message carries its own writer-schema id, and `revision` is absent from `preauth.requested` (`input_format_avro_allow_missing_fields`). A cascading view adds the decision's broker time. The explain API (Chapter 10) and B1 read per-hop instants from here.
- **The questions** (`src/pulse/analytics/store.py`): turnaround by request type (automated p50/p99, pended cases, within SLA, breached), rates per day (approve, pend, reject, fraud-flag, SLA auto-approvals), hospital scorecards (requests, approvals, flags, mean score, approved rupees, admissions from stay events).

```mermaid
sequenceDiagram
  participant K as Kafka (decisions)
  participant Q as decisions_queue (Kafka engine)
  participant V as decisions_mv
  participant T as decisions (ReplacingMergeTree)
  participant U as Dashboard query
  K->>Q: batch (read_committed), flushed every 1 s
  Q->>V: rows decoded with the writer schema from the registry
  V->>T: insert (a duplicate has the same key)
  U->>T: SELECT ... FROM decisions FINAL (collapses duplicates at read time)
```

## See it run

From the B7 run (`tests/acceptance/test_b7_explain.py::test_analytics_are_exact_and_answer_the_questions`, `docs/_generated/b7/analytics.json`; two simulated days, Tier A):

| Check | Result |
|---|---|
| decisions in ClickHouse (FINAL) vs Postgres | 4,680 = 4,680 |
| stay events in ClickHouse vs the topic | 6,705 = 6,705 |
| undecodable messages | 0 |

| Request type | Requests | Automated p50 / p99 | Pended | Pended decided | Breached |
|---|---|---|---|---|---|
| INITIAL | 2,076 | 81 / 164 ms | 216 | 214 | 0 |
| ENHANCEMENT | 548 | 73 / 166 ms | 51 | 38 | 0 |
| DISCHARGE | 1,738 | 76 / 198 ms | 183 | 66 | 0 |

The day's rates: 79.0 % auto-approved, 10.3 % pended, 10.7 % rejected (rules only), 0.76 % flagged high-risk by the model; the SLA timer auto-approved 168 cases. In this test the timer offsets are compressed (it acts 40 s after the request), and the discharge cases still pending were simply not yet due (180 minutes). Charts: `analytics-decision-path-latency.png`, `analytics-who-decides.png`, `analytics-hospital-scorecard.png`.

Why the counts in ClickHouse match Postgres exactly, even though Kafka delivers at least once to it:

```mermaid
sequenceDiagram
  autonumber
  participant K as decisions topic
  participant KE as ClickHouse Kafka engine
  participant MV as materialised view
  participant RMT as ReplacingMergeTree
  K->>KE: record (key request_id, version)
  KE->>MV: decode AvroConfluent via the registry
  MV->>RMT: insert row (request_id, decision_version, ...)
  K->>KE: same record again (a redelivery)
  KE->>MV: decode
  MV->>RMT: insert the duplicate row
  Note over RMT: background merges keep one row per key;<br/>queries use FINAL, so they see one row now
```

## Why this way

- **ADR 0016**. *Rejected:* analytics on Postgres (competes with the decision path); Druid or Pinot (several process roles, heavy for Tier A); pre-aggregating in Flink (no ad-hoc questions); a Kafka Connect sink (one more moving part); querying Iceberg (minutes of freshness).

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| the registry is unreachable | messages cannot be decoded; they go to `kafka_errors` | error count; the `analytics-freshness` alert |
| a schema adds a field | the new field is ignored until the table is altered; no errors | schema review (B5) |
| ClickHouse restarts | its consumer groups resume; redelivered rows collapse | counts stay exact (FINAL) |
| a query forgets FINAL | it may count a redelivered row twice until merges run | queries in `store.py` use FINAL |

## Check yourself

1. Why is it safe for ClickHouse's Kafka engine to deliver at least once?
   <details><summary>Answer</summary>Every table is a ReplacingMergeTree keyed by the record's identity (request id and decision version, or event id), so a duplicate collapses; exact queries read with FINAL.</details>
2. Why read `decisions` with `read_committed`?
   <details><summary>Answer</summary>The decision service writes in Kafka transactions; an aborted transaction's records must never be counted.</details>
3. How can one Kafka engine table read three topics with three different schemas?
   <details><summary>Answer</summary>AvroConfluent resolves each message's writer schema by its id from the registry, and the table only selects fields they share (`request_id`, and `revision` where present).</details>
