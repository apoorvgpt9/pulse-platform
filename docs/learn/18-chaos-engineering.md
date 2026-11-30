# 18. Chaos engineering

> **In one sentence:** instead of hoping the exactly-once design survives failures, PULSE breaks things on purpose under load (a broker, the Flink TaskManager, a decision pod, a broker's network) and then counts every request, decision, lake row and notification against the generator's ground truth.

## In one picture

```mermaid
stateDiagram-v2
  [*] --> Hypothesis: write what should stay true
  Hypothesis --> SteadyState: measure the baseline (lag, latency)
  SteadyState --> Inject: apply the Chaos Mesh resource under load
  Inject --> Observe: sample lag every 2 s
  Observe --> Abort: abort condition met
  Observe --> Recover: fault ends (or is ended)
  Abort --> Recover: remove the experiment at once
  Recover --> Reconcile: drain, then count against ground truth
  Reconcile --> Verdict: lost = 0, duplicated = 0, recovered within the objective?
  Verdict --> [*]: record the result in infra/chaos and STATUS
```

## The problem

Chapter 08 argued that every hop is either transactional or idempotent. Arguments are not evidence. The failure that matters is the one nobody wrote a test for: a broker that dies while a Flink checkpoint is half done, a decision pod killed between its Postgres commit and its Kafka commit, a network that stalls for a minute. Kestrel cannot afford to find out in production whether a hospital gets two answers to one pre-auth, or none.

## How it works

### Concepts first

- **Chaos engineering** is experimentation (a [chaos experiment](../glossary.md#chaos-experiment)): state a **hypothesis** about the system's steady state ("no request gets two decisions; lag recovers within two minutes"), inject a realistic fault, and try to disprove the hypothesis.
- Every experiment has a **blast radius** (what it can affect), an **abort condition** (when to stop early) and a **measured result**. Run it under realistic load: an idle system survives almost anything.
- **Ground truth** turns "it looked fine" into numbers: the generator knows every request it sent, so after the experiment every request must have exactly one decision.
- **Chaos Mesh** expresses faults as Kubernetes resources: `PodChaos` (kill a pod), `NetworkChaos` (delay, loss, partition), and others, selected by labels.

### How it works here

`tests/kind/test_b2_chaos.py` (`make chaos`) runs B2 at Tier B:

1. Generate a day (2,279 requests, 18,485 stay events), load its policies (Debezium streams them), and start a **lag sampler** in its own process (a native-library crash in the first run taught that: the sampler is restarted if it dies).
2. Replay the day at 180× (a day in about 8 minutes) through the TLS node-port listener, and inject the faults on a schedule: `infra/chaos/` holds one file per experiment with its hypothesis, blast radius, abort condition and measured result.
3. Drain until every group's lag is under 50 records for 30 s, then reconcile: decisions in the topic (read_committed) and in Postgres, the Iceberg `decisions` rows against the topic's records with their coordinates, notifications at the hospital side.

```mermaid
gantt
  title B2 at Tier B (seconds since load started)
  dateFormat s
  axisFormat %S
  section Load
  paced replay, 180x          :0, 480
  section Faults
  kill broker 1               :milestone, 60, 0
  kill TaskManager            :milestone, 150, 0
  kill decision-service-1     :milestone, 240, 0
  partition broker 2          :crit, 330, 128
  section Recovery
  broker (17.7 s)             :60, 18
  TaskManager (109.4 s)       :150, 109
  decision pod (19.4 s)       :240, 19
  partition (39.5 s)          :330, 40
```

**The recovery measure.** For each fault: find the lag peak in the fault's window, then the first moment after the peak when every group stays at or below 100 records for 6 s (about 2 s of input; the Iceberg sink's checkpoint-paced commits make the baseline oscillate up to about 70). The objective is 120 s per fault. Both numbers were fixed while analysing this run, which a reader should know: an earlier version counted "the first calm sample after the fault" and declared recovery before lag had even built up.

**What a TaskManager kill really does.** The lag chart shows decision-service lag climbing steadily for about 45 s after the TaskManager came back, then dropping at once:

```mermaid
sequenceDiagram
  autonumber
  participant TM as TaskManager (killed)
  participant K as preauth.enriched
  participant TM2 as TaskManager (new)
  participant DS as decision service (read_committed)
  TM->>K: begin transaction T7, write records
  Note over TM: pod killed: T7 neither committed nor aborted
  TM2->>TM2: restore from the last checkpoint
  TM2->>K: new transactions T8, T9 ... (records after T7)
  DS->>K: fetch
  K-->>DS: nothing past T7's first record (last stable offset)
  Note over DS: lag grows: records exist but are not yet visible
  K->>K: T7 aborted (fenced or timed out)
  K-->>DS: everything up to T9, at once
```

That is the read-committed isolation working as designed ([last stable offset](../glossary.md#lso)): the consumer never sees records that might be rolled back. Correctness holds; the cost is recovery time, and the lever is the transaction timeout (STATUS, Gaps).

**The network fault.** B2 asks for 2 s of network delay on one broker. This machine's kernel has no [`netem`](../glossary.md#netem) qdisc and no `prio` qdisc, so every tc-based Chaos Mesh action fails with "unable to set tcs". The test therefore **partitions** the same broker from every pod (iptables rules on the peers' side): unbounded delay instead of 2 s, a harsher fault, which also covers §8's "partition between a broker and the controller quorum". Two more surprises, both handled in the test:

- Chaos Mesh never ended the partition on its 30 s `duration`, because the selected pod's own record keeps retrying; it was in force for 128 s. The test now ends it itself by pausing the experiment and waiting until every peer's rules are gone.
- Deleting an experiment whose finalizer is held by a record that cannot apply needs the finalizer cleared, *after* the delete (before it, the controller re-adds it).

```mermaid
flowchart LR
  subgraph Run["run in B2 (Tier B)"]
    E1["broker pod kill"] --> R1["17.7 s"]
    E2["TaskManager kill"] --> R2["109.4 s"]
    E3["decision pod kill"] --> R3["19.4 s"]
    E4["broker partition<br/>(instead of 2 s delay)"] --> R4["39.5 s"]
  end
  subgraph Designed["designed, not run"]
    D1["2 s delay: no netem here"]
    D2["broker disk full: unsafe on<br/>local-path volumes"]
    D3["Valkey primary loss"]
    D4["JobManager restart from HA"]
  end
```

## See it run

From `docs/_generated/b2/b2-chaos.json` (chart: `docs/_generated/charts/b2-lag-through-faults.png`):

| Check | Result |
|---|---|
| ground-truth requests | 2,279 |
| decisions lost / duplicated | **0 / 0** |
| decisions in Postgres | 2,279 |
| Iceberg `decisions` rows vs topic records | 4,516 = 4,516, distinct, same (partition, offset) coordinates |
| notifications stored / outbox | 2,279 / 2,279 (each delivered once) |
| recovery (peak lag) | broker 17.7 s (59), TaskManager 109.4 s (497), decision pod 19.4 s (326), partition 39.5 s (124) |

![B2: consumer lag through each fault](../_generated/charts/b2-lag-through-faults.png)

An unplanned experiment happened too. During the KEDA test the session's disk allowance ran out: all three brokers stopped with `No space left on device` while writing the KRaft metadata log. Once space was freed they restarted on their own and the cluster recovered; it is recorded in `infra/chaos/broker-disk-fill.md`.

## Why this way

- **ADR 0030 (load generation and chaos as code)**: faults as reviewed Kubernetes resources, run by a test that also owns the reconciliation, so a chaos run is reproducible and its verdict is not a judgement call.
- *Rejected: killing processes by hand during a demo.* Not reproducible, and "it looked fine" is not a measurement.
- *Rejected: checking only consumer lag.* Lag recovering says nothing about duplicates or losses; only ground truth does.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a transaction is left open by a dead producer | read_committed consumers stall until it is aborted | lag climbs while the topic's end offset grows (seen after the TaskManager kill) |
| an experiment cannot apply on one target | the controller retries forever and ignores `duration` | the experiment's records; the test ends it explicitly |
| the load generator's process crashes | the experiment loses its measurements | the sampler runs in its own supervised process |
| the same seed is reused between runs | old decisions look like duplicates | a fresh seed per run; reconciliation by the run's own request ids |
| chaos runs on an idle system | everything "passes" | B2 always runs under a paced replay |

## Check yourself

1. Why is "consumer lag recovered" not enough to pass B2?
   <details><summary>Answer</summary>Lag only says the consumers caught up. A duplicated or lost decision does not show in lag; it shows only when every request is counted against the generator's ground truth.</details>
2. After a TaskManager kill, the decision service's lag grows although Flink is running again. Why?
   <details><summary>Answer</summary>The killed TaskManager left a Kafka transaction open. A read_committed consumer cannot read past the first record of an undecided transaction (the last stable offset), so new records pile up invisibly until the old transaction is aborted.</details>
3. The 2 s delay could not be injected. Why is a partition an acceptable substitute, and what does it not test?
   <details><summary>Answer</summary>A partition is delay without bound: everything a 2 s delay stresses (timeouts, ISR shrink, leader movement) is stressed harder. It does not test the "slow but alive" regime, where a broker stays leader while slowing every request: that needs netem.</details>
4. Why does the lag sampler run in its own process?
   <details><summary>Answer</summary>The first B2 run died with a segmentation fault in a native client library; in-process, that ended the whole experiment. A supervised subprocess can crash and be restarted while the experiment continues.</details>
5. What would you add first to make the chaos suite stronger?
   <details><summary>Answer</summary>The four designed experiments on a cluster that allows them: the 2 s delay (netem), a broker disk filled on a size-limited volume, the Valkey primary loss, and a JobManager restart from Kubernetes HA metadata.</details>
