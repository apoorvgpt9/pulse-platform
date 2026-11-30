# 19. Performance and capacity (measured)

> **In one sentence:** every PULSE performance number is measured on this 4-vCPU, 16 GB machine or labelled as a projection: the hop budgets come from micro-benchmarks, B1 holds p99 at 174 ms at 10× the dev peak, the stress ramp finds the knee at 60× (p99 over 1 s), the autoscalers were watched acting, and the national cost is a dated estimate.

## In one picture

```mermaid
flowchart LR
  R[(preauth.requested)] -->|"temporal join<br/>p50 8 / p99 32 ms"| V[(preauth.validated)]
  V -->|"request features<br/>p50 14 / p99 49 ms"| E[(preauth.enriched)]
  E -->|"decide: rules + model + txn<br/>p50 55 / p99 153 ms"| D[(decisions)]
  D --> T["end to end (B1, 10x dev peak)<br/>p50 82 ms, p99 174 ms<br/>budget 1,000 ms"]
```

## The problem

A streaming system has two failure modes that batch does not. If it is a little too slow, it is not "late": it falls behind *forever*, because input keeps arriving faster than it is consumed. And latency is a distribution, not a number: a p50 of 80 ms says nothing about the 1 % of hospitals that wait seconds. Kestrel needs to know how much traffic one cluster carries before either happens, what it costs at national scale, and whether the autoscalers react in time.

## How it works

### Concepts first

- **Throughput** is work per second; **latency** is the time one item takes; **percentiles** (p50, p99) describe the latency distribution. Tail latency (p99, p99.9) is what users at the edges feel.
- **The knee:** as input rises, latency stays flat until some resource saturates; then queues grow and latency climbs steeply. Below the knee a backlog drains; above it, it only grows ([knee](../glossary.md#knee)).
- **Little's law:** items in the system = arrival rate × time in the system. Twice the rate at the same latency needs twice the concurrency (partitions, parallelism, replicas).
- **Backpressure:** a slow stage slows its producers instead of dropping data (Flink's credit-based flow control; Kafka simply accumulates lag).
- **Autoscaling** reacts to load ([autoscaler](../glossary.md#autoscaler)): the Flink operator's autoscaler rescales each job vertex from its measured busy time; KEDA scales the decision service from consumer lag.

```mermaid
flowchart TB
  L[load rises] --> M{measured signal}
  M -->|"Flink: busy time per vertex"| FA["Flink autoscaler:<br/>new parallelism per vertex,<br/>stop with savepoint, resubmit"]
  M -->|"consumer lag > 200 per replica"| KE["KEDA -> HPA:<br/>decision-service replicas 2 to 4"]
  FA --> C[more capacity]
  KE --> C
  C --> L2[lag drains, latency recovers]
  L2 -->|"stabilisation window<br/>(HPA: 5 min)"| D[scale back in]
```

### How it works here

**Budgets from measurements (Phase 0, `docs/_generated/bench/`, ASSUMPTIONS §1).** Before building anything, the platform was measured on this machine:

| Benchmark | Result |
|---|---|
| Kafka producer, Python, acks=all, idempotent, 400-byte messages | 301,722 msg/s (120.7 MB/s) |
| Kafka consumer, Python | 993,911 msg/s |
| Kafka end-to-end latency at 2,000 msg/s | p50 4.5 ms, p99 12.6 ms |
| Flink hop, at-least-once, 500 msg/s | p50 5.6 ms, p99 17.5 ms |
| Flink hop, exactly-once sink, 1 s checkpoints | p50 539 ms, p99 1,044 ms |

The last two rows decided an architecture question (ADR 0008, ADR 0001): an exactly-once Flink sink costs a checkpoint interval of latency on every hop, so the decision path uses at-least-once Flink hops with idempotent consumers, and keeps one transactional hop (the decision service).

**B1 at 10× the dev peak** (`docs/_generated/b1/`). The dev world (2,000 hospitals, 2 million members) at ten times its peak hour, flat, for 10 minutes: 1,162 messages a second; 7,123 requests; p50 82 ms, p99 174 ms, p99.9 270 ms after the first minute; per hop from 300 traces, as in the picture. The budget was 1,000 ms (design target 700 ms).

**Partitions and parallelism.** The decision-path topics have 12 partitions (`config/topics.yaml`), keyed by `member_token` (ADR 0021): enough for the 4 decision-service replicas and Flink parallelism up to 12 without re-partitioning. Tier B runs each Flink job at parallelism 2 and lets the autoscaler raise vertices; during B2 and B5 it raised `request-features` vertices from 2 to 4 and from 2 to 6 (`docs/_generated/kind/flink-autoscaler-events.json`: "Parallelism 2 -> 4 | Processing capacity 198.82 -> 397.63 | Target data rate 213.94").

**KEDA on lag** (`docs/_generated/kind/keda-autoscaling.json`):

![KEDA scales the decision service on consumer lag](../_generated/charts/autoscaling-keda.png)

A 13,267-record backlog was built while autoscaling was paused at 0 replicas. On resume, KEDA restored the minimum (2) in 7 s and the HPA scaled to 4 within 22 s; the backlog drained in 85 s, about 210 decisions a second with 4 replicas; the HPA scaled back in to 2 about 5 minutes later. Every one of the 13,267 requests was decided once.

```mermaid
sequenceDiagram
  autonumber
  participant T as test
  participant K as KEDA / HPA
  participant S as decision-service StatefulSet
  T->>K: pause at 0 replicas (t = 0 s)
  K->>S: replicas 0
  T->>T: replay a day: 13,267 requests enriched while nobody consumes
  T->>K: resume (t = 243 s)
  K->>S: replicas 2 (minimum, t = 250 s)
  K->>S: replicas 4 (lag 13,267 / 200 > 4, t = 265 s)
  S-->>T: backlog drained (t = 328 s)
  K->>S: replicas 2 after 5 min of low lag (t = 627 s)
```

**The stress ramp** (`make stress`, `docs/_generated/stress/stress-knee.json`). B1's world replayed at 1x, 2x, 3x, 4x, 6x and 8x B1's rate for 90 s each (10x to 80x the dev peak), the whole decision path running; latency from each request's broker timestamp to its decision's, the first 15 s of each step excluded:

| Step | Offered msg/s | Achieved msg/s | Requests | p50 ms | p99 ms | Kept up | Within budget |
|---|---|---|---|---|---|---|---|
| 10x dev peak | 1,160 | 1,160 | 1,061 | 88 | 184 | yes | yes |
| 20x dev peak | 2,321 | 2,325 | 2,157 | 104 | 243 | yes | yes |
| 30x dev peak | 3,482 | 3,720 | 3,390 | 152 | 434 | yes | yes |
| 40x dev peak | 4,642 | 4,686 | 4,265 | 195 | 705 | yes | yes |
| 60x dev peak | 6,963 | 7,052 | 6,343 | 382 | 1,236 | yes | **no** |
| 80x dev peak | 9,284 | 9,323 | 8,541 | 1,769 | 4,101 | yes | **no** |

The knee is at **60x the dev peak**: the first step that broke the latency budget; the last good step was 40x. The generator sent 2,543,928 messages. In the top steps it ran up to 3.3 s behind its own schedule (p99), producing in bursts, yet every step's achieved rate met the offered rate; since latency is measured from the broker's timestamp, the generator's own lateness is not counted in it. All of this runs on one 4-vCPU machine: Kafka, Flink, Postgres, Valkey, the registry, the decision service and the generator share the same cores.

![Stress ramp: throughput vs latency](../_generated/charts/stress-throughput-vs-latency.png)


**The national profile (projection, never executed).** 20,000 hospitals, 400,000 pre-auths and 40 million stay events a day. Its *peak* input (40.4 million messages a day × the hourly peak 1.85 × the weekday peak 1.3, about 1,110 messages a second) is about the rate B1 sustained here at p99 174 ms. What grows tenfold is **state**, not rate: 20 million members' policies in the temporal join and features in Valkey (about 10 GB online). The national peak is about a quarter of the last step that held the budget on this one 4-vCPU machine (4,686 messages a second at 40x the dev peak), with every component sharing those cores. The Tier C sizing (`infra/terraform/aws/national.tfvars`) therefore adds memory and headroom rather than many more cores. That is a projection from Tier A measurements, not a measured national run.

![national on AWS: monthly estimate](../_generated/charts/cost-national-estimate.png)

The estimate (`tools/cost_model.py`, `docs/_generated/cost/national-estimate.json`) is **about 2,533 USD a month** at on-demand list prices in ap-south-1, from AWS's public price lists dated 2026-09-11 to 2026-11-29, for one region, without discounts, support or a DR region. Running the four Flink jobs on Managed Service for Apache Flink instead (28 KPUs) would cost about 2,776 USD a month on its own, against 511 USD for the three Flink nodes on EKS.

## See it run

| Measurement | Value | Evidence |
|---|---|---|
| B1 p99 at 10× dev peak | 174 ms (budget 1,000) | `docs/_generated/b1/b1-latency.json` |
| decide hop p99 | 153 ms | B1 traces |
| KEDA scale-out reaction | 22 s from resume to 4 ready replicas | `keda-autoscaling.json` |
| drain rate, 4 replicas | ~210 decisions/s | `keda-autoscaling.json` |
| Flink autoscaler | 2 rescaling decisions under load | `flink-autoscaler-events.json` |
| the knee (Tier A, one machine) | p99 breaks 1,000 ms at 60x the dev peak (7,052 msg/s); 40x (4,686 msg/s) holds at p99 705 ms | `docs/_generated/stress/stress-knee.json` |
| national, monthly | ~2,533 USD (estimate) | `docs/_generated/cost/` |

## Why this way

- **ASSUMPTIONS §1 and rule 18**: budgets from measurements, written before building.
- **ADR 0006 (resource budget)**: Tier A and Tier B never run together; the load tests need the machine to themselves.
- **ADR 0009 (Flink)** and its operator's autoscaler; **ADR 0021** for the partition key and the 12 partitions.
- *Rejected: an exactly-once Flink sink on every hop.* The benchmark shows a checkpoint interval of latency per hop.
- *Rejected: scaling the decision service on CPU.* CPU says nothing about how far behind it is; lag does.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| input exceeds the knee | lag grows without bound; latency climbs | consumer-lag SLO (chapter 15), the stress ramp |
| a hot hospital concentrates load | one Flink subtask saturates while others idle | busy-time skew; salting (ADR 0021) |
| replicas exceed partitions | extra decision pods sit idle | KEDA caps at 4 (12 partitions leave room) |
| an autoscaler rescales during a rollout | a planned restart during an unrelated change | freeze autoscaling for rollouts (B5 at Tier B) |
| Argo CD manages a replica count KEDA owns | scaling is reverted | `ignoreDifferences` on `/spec/replicas` (chapter 16) |

## Check yourself

1. Why does a streaming system fail differently from a batch job when it is too slow?
   <details><summary>Answer</summary>A batch job just finishes later. A stream processor that consumes slower than input arrives falls behind more every second; latency grows without bound until load drops.</details>
2. Why is the national profile's peak rate not the main sizing problem?
   <details><summary>Answer</summary>Its peak input (~1,110 messages a second) is about what B1 sustained on one machine. The tenfold growth is in state: members, policies and online features, which need memory and storage.</details>
3. What does KEDA scale on, and why not CPU?
   <details><summary>Answer</summary>Consumer lag on `preauth.enriched` (200 records per replica). Lag measures how far behind the service is; CPU can be low while it waits on Postgres or Kafka.</details>
4. Why did the B1 design avoid exactly-once Flink sinks on the decision path?
   <details><summary>Answer</summary>Measured: a transactional sink publishes only on checkpoint, so its p99 was about 1 s with 1 s checkpoints, against 17.5 ms at-least-once. Idempotent consumers keep the effect exactly once without that cost.</details>
