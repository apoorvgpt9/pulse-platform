# 21. The seven demos, step by step

> **In one sentence:** B1 to B7 are PULSE's definition of done, each an automated test that drives real traffic through the real platform and checks the outcome against ground truth; this chapter shows how to run each one, what it does, and what it measured.

## In one picture

```mermaid
flowchart LR
  subgraph TierA["Tier A (native processes)"]
    B1["B1 latency under load"]
    B3["B3 windows = batch"]
    B4["B4 online = offline, 30 days"]
    B5A["B5 schema evolution"]
    B7["B7 explain any decision"]
  end
  subgraph TierB["Tier B (kind)"]
    B2["B2 exactly once under chaos"]
    B5B["B5 schema evolution"]
    K["KEDA + Flink autoscaling"]
  end
  B6["B6 two-region failover<br/>(recorded cut: design validated)"]
  GT[("generator ground truth")] --> B1 & B2 & B3 & B4 & B5A & B5B & B7
  B1 & B3 & B4 & B5A & B7 --> EV[("docs/_generated/*")]
  B2 & B5B & K --> EV
```

## How to run them

| Target | Runs | Time | Needs |
|---|---|---|---|
| `make demo-fast` | B3, B4 (2 days), B5, B7 at Tier A | under 15 min | `make local-up` (and `make setup`, which trains the bootstrap model) |
| `make demo` | every stage, resumable (PASS stages at the current commit are skipped) | stages of 90 min or less | Tier A for A stages, kind for B stages |
| `tools/demo.py full --stage b4` | one stage | — | its tier |

`tools/demo.py` runs each stage's test, saves its log, and records PASS or FAIL, minutes and the commit in `docs/_generated/demo/summary.json` and `summary.md`. A stage's own evidence goes to `docs/_generated/demo/<stage>/`; the canonical evidence this book quotes (for example the 30-day B4) is restored afterwards, so a reduced run never overwrites it. Tier A and Tier B never run together: they do not fit in memory at the same time (ADR 0006).

```mermaid
flowchart TB
  S([make demo-fast]) --> H{Tier A healthy?}
  H -->|no| X[stop: make local-up first]
  H -->|yes| R3[B3] --> R4["B4, PULSE_B4_DAYS=2"] --> R5[B5] --> R7[B7]
  R3 & R4 & R5 & R7 --> SNAP["each stage: snapshot docs/_generated,<br/>run pytest, move new evidence to demo/stage,<br/>restore the canonical files"]
  R7 --> SUM[summary.json + summary.md]
```

## B1: fast decisions under load

- **Proves:** p99 latency from a request's broker timestamp to its decision's broker timestamp under 1 second at 10× the dev peak (about 1,170 messages a second), for the automated path.
- **Run:** `make load` (Tier A, about 15 minutes; needs about 5 GiB free).
- **What happens:** the dev world's 2 million members and their policies are seeded through CDC; a live window of 10 minutes is produced in real time, every hop traced to Tempo; the test reads both topics' broker timestamps and 300 sampled traces.
- **Measured** (`docs/_generated/b1/`): 7,123 requests at 1,162 msg/s; p50 **82 ms**, p99 **174 ms**, p99.9 270 ms after the first minute (6,404 requests); per hop (p50 / p99): temporal join 8 / 32 ms, request features 14 / 49 ms, decide 55 / 153 ms. Charts: `b1-latency-histogram.png`, `b1-per-hop.png`, `b1-throughput.png`.

## B2: exactly once under chaos

- **Proves:** zero lost and zero duplicated decisions, Iceberg rows and notifications while a broker, the TaskManager and a decision pod are killed and a broker's network is cut; lag recovers within the stated time.
- **Run:** `make chaos` (Tier B, about 10 minutes).
- **Measured** (`docs/_generated/b2/b2-chaos.json`): 2,279 requests, 0 lost, 0 duplicated; Iceberg = topic exactly (4,516 rows); every fault recovered within 120 s. The full story, including why the network fault is a partition here, is chapter 18.

## B3: windows equal batch

- **Proves:** event-time windows with allowed lateness, side outputs and corrections give exactly what a batch recomputation over all the data gives (S2).
- **Run:** `tools/demo.py full --stage b3` (Tier A).
- **Measured** (`docs/_generated/phase4/b3-windows-vs-batch.json`): after the bounded run, every window of every window feature equals the batch result (for `hospital_requests_1h`: 1,701 windows, 0 missing, 0 extra, 0 wrong values); during the live run, every *published* window was exact, and the windows not yet final were the ones whose watermark had not passed.

## B4: online equals offline, and history replays

- **Proves:** the feature vectors logged at decision time equal a point-in-time recomputation over the lake (S4), the Kappa backfill reproduces them, and logged vectors re-score bit for bit (S7), over 30 simulated days.
- **Run:** `tools/demo.py full --stage b4` (Tier A, about 35 minutes); `make demo-fast` runs 2 days.

```mermaid
sequenceDiagram
  autonumber
  participant G as generator (30 days)
  participant P as live pipeline
  participant L as Iceberg lake
  participant R as offline reference
  participant BF as Kappa backfill
  G->>P: paced replay at 3,000x
  P->>L: every topic, exactly once, with coordinates
  P->>P: log each decision's feature vector
  R->>L: read what was visible at each decision's ingest time
  R-->>P: compare: 61,051 vectors, 0 skew
  BF->>L: run the live feature code over the lake
  BF-->>P: compare: 0 differences
```

- **Measured** (`docs/_generated/b4/b4-online-offline.json`): 61,051 vectors, 21 exact features with 0 skew; backfill 0 differences in 212 s; 54,687 / 54,687 re-scored bit for bit; a challenger trained on the lake passed the gate (ROC AUC 0.835).

## B5: schema evolution with no downtime

- **Proves:** a producer moves a topic from v1 to v2 under load with no consumer restart and no dead-letter growth; a breaking v3 is refused by the registry **and** by the CI gate.
- **Run:** `tools/demo.py full --stage b5` (Tier A) and `make b5-kind` (Tier B).
- **Measured:** Tier A 917 v1 + 1,340 v2 requests; Tier B 937 + 1,367; both: all decided, 0 restarts, 0 DLQ growth, v3 refused (409), gate exit 1. Chapter 05.

## B6: two-region failover (a recorded cut)

- **Would prove:** after killing region A under load, B takes over within the RTO, the RPO is measured, and every request has exactly one final decision across both regions (S8).
- **State:** cut for memory (cut 3 of PLAN.md §12). Kept: the design (ADR 0027), the runbook, and the manifests, validated by the API server: `make dr-validate`. Chapter 20.

## B7: explain any decision

- **Proves:** any decision can be explained from its records alone: its inputs at their offsets, the feature vector with versions, the rules, the model version and hash, the score and SHAP, the review case and the action that won, every hop's latency and a trace link; and the explanation's model score is reproduced bit for bit.
- **Run:** `tools/demo.py full --stage b7` (Tier A, about 5 minutes).

```mermaid
flowchart LR
  Q["pulse explain R-..."] --> D[(Postgres decisions)]
  D --> O["input offsets"] --> K[(Kafka: read the records back)]
  D --> F["feature vector + versions"]
  D --> M["model hash"] --> RS["re-score: bit-identical?"]
  F --> RS
  D --> RV[(review case + actions)]
  D --> T["trace id"] --> TE[(Tempo)]
```

- **Measured** (`docs/_generated/b7/b7-explain.json`): 30 decisions sampled from "yesterday" (2,249 candidates), all fully explained; the 26 with a model score re-scored bit for bit; ClickHouse analytics equal Postgres exactly (4,680 decisions).

## Check yourself

1. Why do the demos compare against the generator's ground truth instead of against the platform's own outputs?
   <details><summary>Answer</summary>A platform that duplicates or loses data would agree with itself. Only an independent record of what was sent, kept by the generator, can show that every request got exactly one decision.</details>
2. Why does `make demo-fast` run B4 for 2 days instead of 30?
   <details><summary>Answer</summary>Time: 30 days take about 35 minutes. Two days exercise every path (late data, corrections, backfill, re-scoring) in a few minutes; the 30-day run is a `make demo` stage.</details>
3. A reduced demo run passes. Why does the book still quote the full run's numbers?
   <details><summary>Answer</summary>The demo runner writes each run's evidence to `docs/_generated/demo/<stage>/` and restores the canonical evidence, so the numbers in the book always come from the full runs they describe.</details>
4. What would make B6 "verified"?
   <details><summary>Answer</summary>Running it on a machine with about 2 GiB more memory, or at Tier C: kill region A under load and measure RTO, RPO and S8.</details>
