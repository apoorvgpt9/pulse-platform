# 0029: Two clocks: ingest-time visibility for point-in-time features

- **Status:** accepted (implemented in Phase 4; the freshness rule and the measured saturation limit were added in Phase 7)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 4 (refines ADR 0001 C4 and C5)

## Context

A decision is scored on a feature vector. B4 demands that the vector logged at decision time equals an *offline* point-in-time computation with zero skew for exact features. So the online vector must be a deterministic function of the input, not of how far Flink happened to have got when the request arrived (reading Valkey at decision time would be exactly that race).

Two clocks exist and both matter:

- **Event time** (`event_time`, set by the hospital, skewed ±5 min, outage batches up to 6 h late) says *what a window contains*: "admissions in the last 30 days" means event times in `[t − 30 d, t)`.
- **Ingest time** (Kafka `LogAppendTime`, stamped by the broker; topics are configured with `message.timestamp.type=LogAppendTime`) says *what was known* when the request arrived.

Waiting for event-time completeness (an event-time watermark past the request) would hold decisions for minutes to hours. Ordering by ingest time needs no waiting on skewed clocks, but a plain "everything ingested before the request" rule still forces each request to wait until every input partition has shown progress past its ingest time. At 10× dev peak the request topic carries about 12 requests/s over 12 partitions, so a partition often has no record for a second or more. A request would then wait for the quietest partition, which can take seconds.

There is a second trap: `decisions` is written in Kafka transactions. A transactional record carries the time it was *appended* but becomes readable only at *commit*, so for a short while "ingested before" and "readable" disagree.

## Decision

**Visibility rule.** An input X is visible to request R iff

```
(ingest(X) + lag(topic(X)), rank(topic(X)), partition(X), offset(X))  <  (ingest(R), rank(R), partition(R), offset(R))
```

compared left to right, with per-topic lags and ranks in `config/features/core.yaml`:

| topic | rank | lag | why |
|---|---|---|---|
| `decisions` | 0 | 30 s | longer than any decision-service transaction (10 s timeout) plus the coordinator's abort check |
| `stay.events` | 1 | 1 s | |
| `preauth.validated` | 2 | 1 s | |

Windows are trailing in event time and end at R's event time. So "the request's features reflect everything ingested at least 1 s (decisions: 30 s) before it" is the documented freshness of the feature vector.

**Mechanism (flink/jobs/features, `RequestFeaturesJob`).** Record timestamps are `ingest + lag` (the visibility domain), and watermarks are generated *per Kafka partition* by `IngestWatermarks`:
- a busy partition's watermark follows its records (LogAppendTime only grows within a partition);
- a partition that delivered nothing for 500 ms of *input-active* time (Flink's input-activity clock pauses under backpressure, so a slow job is not mistaken for a quiet partition) is assumed complete up to `now − 900 ms`. This assumption is what makes a request wait only for partitions that are really behind. Any margin up to the 1 s lag costs no latency (a quiet partition's watermark is then about "now"). The first margin, 250 ms, produced 4 late visibility exceptions in one Tier A run on this 4-core machine, and none of them changed a feature value;
- a partition is advanced by the wall clock only if its last record was *fresh*: read within 2 s of its LogAppendTime (Phase 7). A partition whose last record was old is working through a backlog and only waiting for its turn in the fetcher. Advancing it would turn every record still in the backlog into a late input. A partition that has delivered nothing at all needs 5 s of silence;
- bounded runs (replays, backfills) turn the wall-clock advance off and advance on data only.

Each keyed entity operator (member, admission, hospital, hospital × procedure, city × procedure, phone token, address token) keeps its inputs and evaluates a request over the inputs visible to it. Arrival order does not matter, only completeness: the request is evaluated once the watermark reaches its ingest time. Because of the lags, that is normally already true when the request arrives. An assembler keyed by `request_id` joins the parts in definition order; the vector goes to `preauth.enriched` (at-least-once, byte-identical on replay) and to Valkey.

**Late visibility exceptions.** If an input arrives after the watermark has passed its visibility time, a request evaluated earlier may have missed it. That is counted per key (logged in each vector as `late_visibility_exceptions`) and as a Flink metric. B4 and the Phase 4 test require it to be zero.

## Alternatives considered

| Option | Why not |
|---|---|
| Read Valkey at decision time | Non-deterministic: the value depends on Flink's progress at that instant, so no offline computation can reproduce it (C5) |
| Event-time point-in-time (features as of R's event time, wait for the event-time watermark) | Correct offline semantics, but decisions would wait for skewed clocks and 6-hour-late outage batches |
| "Ingested before" with no lag | Exact, but every request waits for the quietest of 36 partitions; measured inter-arrival per request partition at 10× peak is about 1 s |
| Heartbeat ("tick") records written into every input partition | Gives exact progress even for transactions (a tick behind an open transaction is unreadable until it commits), but pollutes three shared topics that ClickHouse, Iceberg and the notifier also read |
| A custom Kafka source that reads the consumer's lag (high watermark / last stable offset) | The most precise idle signal, but it means forking the connector's split reader; reconsider if late visibility exceptions are seen in practice |

## Consequences

- Online vectors are reproducible offline: `src/pulse/features/offline.py` applies the same rule to the records read back from Kafka (with their LogAppendTime, partition and offset), and `tests/integration/test_features.py` compares every vector (`docs/_generated/phase4/request-features-vs-offline.json`).
- Feature freshness is bounded below by the lag: an interim bill ingested 0.5 s before the request is not in that request's vector. This is the price of not waiting.
- In a fast replay, wall-clock seconds stand for simulated hours, so features see less history than in live traffic. Tests therefore pace the replay: the Phase 4 tests run 1 wall second per 20 simulated minutes (1,200 times real time), and B4 runs 3,000 times real time (see the measured limit below).
- The wall-clock assumption is the one non-data-driven input. It needs records to be *delivered* within 900 ms of their append whenever their partition looks quiet. A broker failover that delays already-appended records longer than that can produce late visibility exceptions. Each one is logged with its coordinates, and B2 (Phase 12) reports how many.
- **Measured limit: saturation breaks the assumption (Phase 7, B4).** In the first B4 runs, a 2-day fast-profile history was replayed unpaced, about 6,700 times real time. Generator, Kafka, Flink, decision service, Postgres, Valkey, MLflow and the Iceberg sink all shared the 4 cores. Late inputs appeared, and `hospital_requests_24h` differed from the offline reference in 1,587 of 4,266 vectors. The sum over those vectors of their keys' late-input counts was 14,443 before the freshness rule and 23,752 after it. So the freshness rule removed one cause, wall-clock advances during backlog catch-up, but not the main one: a starved CPU delays delivery itself, and the input-activity clock does not pause for that, because there is no backpressure. Paced at 3,000 times real time, the same 2 days gave 0 late inputs and 0 skew (`docs/_generated/b4/b4-online-offline.json` holds the 30-day run). The exceptions are never silent: each is counted in the vector and the metric, and B4 fails on any. The operating envelope is "not CPU-saturated", which Phase 13 (B1) sizes against. The lag-aware source in the alternatives is the fix if production ever needs to run saturated.

## What would change this

Late visibility exceptions in B2 or B4 runs (switch to the lag-aware source), or a requirement for fresher-than-1-second features (shrink the lag and accept waiting).
