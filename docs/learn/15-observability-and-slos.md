# 15. Observability and SLOs

> **In one sentence:** every request carries its trace context through Kafka headers, so one trace shows each hop and how long the request waited at each; metrics feed SLOs written as code, and the alerts fire on how fast the error budget burns, each with a runbook.

## In one picture

```mermaid
flowchart LR
  subgraph Path["decision path (trace context in Kafka headers)"]
    G["hospital.submit<br/>(root span id = trace id[0:16])"] --> TJ["temporal-join span"] --> RF["request-features span"] --> DS["decide span"]
  end
  TJ & RF -->|OTLP/HTTP| T[(Tempo)]
  G & DS -->|OTLP/HTTP| T
  DS -->|/metrics| P[(Prometheus)]
  LAG["pulse observe lag<br/>(seconds behind)"] --> P
  FL["Flink Prometheus reporter<br/>back-pressure, checkpoints,<br/>late visibility exceptions"] --> P
  P --> R["SLO rules generated from<br/>config/slo/*.yaml"]
  R --> A["burn-rate alerts<br/>(each with a runbook)"]
  P & T --> GF[Grafana]
```

## The problem

A hospital complains that a cashless approval took four seconds. Where did the time go? On a log-based architecture most latency is *waiting*: in a Kafka partition behind other records, for a watermark, for a transaction to commit. A profiler inside one service sees none of that. And "p99 latency is 1.2 s right now" is not by itself a reason to wake someone: is it a blip, or is the month's error budget burning?

## How it works

### Concepts first

- **Trace / span**: a trace is one request's journey; a span is one timed step in it, with a parent. **W3C trace context** (`traceparent: 00-<trace id>-<span id>-01`) is the standard way to pass the parent across process boundaries; PULSE puts it in Kafka record headers.
- **SLI / SLO / error budget**: an indicator (the share of decisions under 1 s), an objective for it (99 % over 30 days), and the budget that remains (1 % of decisions may be slow).
- **Burn rate**: how fast the budget is being spent, relative to the rate that would spend exactly all of it in the window. A burn rate of 14.4 for one hour spends 2 % of a 30-day budget.
- **Multi-window alerts**: an alert fires only if both a long window (for significance) and a short window (to show it is still happening) exceed the burn rate. This catches fast burns quickly and slow burns eventually, without flapping.

### How it works here

**Traces** (ADR 0018). Each hop's span starts at its **input record's broker timestamp** and ends when the hop emits. Waiting in Kafka is part of the next hop's span, so the spans tile the request's journey without gaps:

```mermaid
gantt
  title One request's trace (spans tile the journey)
  dateFormat x
  axisFormat %L ms
  section hospital
  hospital.submit (root)        : 0, 1
  section Flink
  temporal-join (from request's broker time)      : 1, 40
  request-features (from validated's broker time) : 40, 140
  section decision service
  decide (from enriched's broker time to commit)  : 140, 230
```

- The **root span id is derived from the trace id** (its first 16 hex digits), so a hop needs nothing but the payload's `trace_id` to name the root. Reviewer and SLA actions use this to join their request's trace.
- Flink jobs build spans with explicit timestamps and shut their exporter down when the job's last operator closes (`flink/common/.../Tracing.java`). Python services use `src/pulse/observability/tracing.py`.

**Metrics** (`pulse_*`): decisions and their latency histogram from request ingest, final decisions by maker and SLA breach, batch time, transaction failures, notification delay, outbox age, review actions. `pulse observe lag` reports consumer lag in records and in **seconds**: the age of the oldest uncommitted record, which is what "behind" means to a user.

**SLOs as code** (`config/slo/decision-path.yaml`):

| SLO | Objective | SLI |
|---|---|---|
| decision-latency | 99 % of automated decisions within 1 s | latency histogram, `le="1"` bucket |
| decision-availability | 99.9 % of consumed requests decided | decisions / requests consumed |
| cashless-sla | 99.5 % of final decisions before the deadline | final decisions with `sla_breached="false"` |
| notification-delivery | 99.9 % of notifications within 60 s | notification delay histogram |

`tools/gen_slo_rules.py` generates the recording rules (5 m to 3 d windows) and the alerts:

```mermaid
flowchart TB
  S["error ratio over a window = 1 - good/total"] --> F{"long AND short window<br/>above burn x budget?"}
  F -->|14.4x over 1 h and 5 m| P1[page]
  F -->|6x over 6 h and 30 m| P2[page]
  F -->|3x over 1 d and 2 h| T1[ticket]
  F -->|1x over 3 d and 6 h| T2[ticket]
  P1 & P2 & T1 & T2 --> RB["runbook_url: docs/runbooks/&lt;slo&gt;.md<br/>(the generator refuses an alert without one)"]
```

Threshold alerts cover what has no user ratio: decision-service lag over 30 s, Flink back-pressure and checkpoint failures, late visibility exceptions, outbox backlog and analytics freshness. Ten runbooks in `docs/runbooks/` say what each alert means, where to look first, and what to do.

## See it run

- `make slo-check` regenerates the rules and dashboards and validates them with `promtool`: **50 rules** (28 recording, 22 alerting).
- `tests/integration/test_tracing.py` replays a day with tracing on and fetches sampled traces from Tempo, asserting the chain `hospital.submit → temporal-join → request-features → decide`, the parent ids and the ordering. Per-hop durations are in `docs/_generated/phase10/trace-span-chain.json` (Chapter 19 uses them for B1).
- `make local-up`, then `process-compose process start tempo prometheus grafana lag-exporter`: the dashboard "PULSE: decision path, SLOs and lag" at http://127.0.0.1:3000.

## Why this way

- **ADR 0018**. *Rejected:* spans covering only in-process time (they hide queueing, the main latency); timestamps alone without tracing (no trace link, no structure); threshold alerts on latency (noisy, blind to slow burns).
- Tier A sends spans straight to Tempo (no collector); Tier B adds the OpenTelemetry Collector. Loki runs at Tier B only; at Tier A, logs are process-compose's files (a recorded cut, PLAN.md §12).

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a hop drops the `traceparent` header | the chain breaks at that hop: later spans start new traces | the tracing test asserts parent ids |
| Tempo is down | spans are dropped after export retries; the decision path is unaffected | Tempo's own metrics; missing traces in B7 links |
| a Flink job's exporter thread leaks | metaspace grows with each submission | the SDK shuts down on operator close |
| no traffic at all | error ratios are 0 (no burn); lag and freshness alerts still fire | `clamp_min` in the SLI; lag alerts |

## Check yourself

1. Why does each hop's span start at the *input's broker timestamp* rather than when the hop began processing?
   <details><summary>Answer</summary>So that time spent waiting in Kafka is counted, and consecutive spans tile the journey; otherwise the queueing delay, often the largest part, would be invisible.</details>
2. How can the temporal-join job name the root span as its parent without ever seeing it?
   <details><summary>Answer</summary>The root span's id is derived from the request's trace id (its first 16 hex digits), which travels in the payload and the header.</details>
3. Why require both a long and a short window for a burn-rate alert?
   <details><summary>Answer</summary>The long window makes it significant (not a blip); the short window makes it current (it stops soon after the problem stops).</details>
4. Why measure consumer lag in seconds rather than records?
   <details><summary>Answer</summary>Records mean different things at different rates; seconds are what a user waits.</details>
