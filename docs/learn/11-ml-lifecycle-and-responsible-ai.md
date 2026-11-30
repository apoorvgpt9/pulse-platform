# 11. The ML lifecycle and responsible AI: labels, leakage, fairness, drift, shadow deployment

> **In one sentence:** a model reaches production in PULSE only after it is trained on what was knowable at the time, evaluated where decisions are actually made, checked for fairness at those points, registered with its hash, and then watched in shadow and for drift, with its real performance measured weeks later when the labels finally arrive.

## In one picture

```mermaid
stateDiagram-v2
  [*] --> Trained: governed dataset<br/>(labels known at the cut-off)
  Trained --> Evaluated: out-of-time validation<br/>ROC/PR, lift, calibration, fairness
  Evaluated --> Rejected: gate failed<br/>(tagged, never aliased)
  Evaluated --> Registered: gate passed<br/>(MLflow version + SHA-256)
  Registered --> Challenger: alias "challenger"
  Challenger --> Shadow: scored on live traffic,<br/>never decides
  Shadow --> Champion: promotion (alias "champion")
  Champion --> Retired: replaced
  Champion --> Monitored: PSI drift, delayed-label performance
  Monitored --> Trained: retrain
  Rejected --> [*]
```

## The problem

Kestrel's investigations unit confirms fraud 30 to 90 days after a request (`investigation.outcomes`). A model trained "on all the data" in March would learn from February requests whose verdicts were not known in February. Offline it would look excellent, and live it would underperform: that is **leakage through time**. A model can also look fair at its decision threshold while being unfair where the work really happens. In PULSE that is the review queue, the top 8 % of scores. And a model that was good in March can drift by June as hospitals change behaviour. None of this shows up in a single "accuracy" number.

## How it works

### Concepts first

- **Label delay**: the time between a decision and knowing whether it was right. **Maturity**: the age after which a request's label is final enough to train on (PULSE: 90 days, ADR 0026).
- **Out-of-time validation**: train on older requests, validate on newer ones, as the model will be used.
- **ROC AUC / PR AUC**: ranking quality; PR AUC matters when the positive class is rare (2.8 % here).
- **Lift at capacity**: how much richer in fraud the review queue is than a random sample of the same size. The queue has a fixed capacity, so this is the business number.
- **Calibration** (Brier score, ECE): whether a score of 0.2 means a 20 % fraud rate.
- **Fairness gap**: the difference in false-positive rate between groups (here by synthetic gender and age band) *at an operating point*. A false positive means an honest member's case is sent to review.
- **Shadow deployment**: the challenger scores every live request, and its score is logged next to the champion's, but it never decides.
- **PSI (population stability index)**: how far a feature's live distribution has moved from training. Above 0.25 counts as significant.

### How it works here

- **The label policy** (`src/pulse/ml/labels.py`, ADR 0026): a training row is labelled only if its verdict was known at the cut-off *and* the request is mature (90 days). Of 222,000 generated requests in the governed set, 183,666 were too young to label: that is the price of honesty.
- **Deterministic training** (`src/pulse/ml/train.py`): LightGBM with one thread, `deterministic=true` and a fixed seed. The same data gives the same model bytes, and the SHA-256 is part of every decision (S7).
- **The gate** (`config/models/fraud.yaml`): ROC AUC ≥ 0.75, PR AUC ≥ 0.25, lift at capacity ≥ 4, Brier ≤ 0.05, and an FPR gap ≤ 0.05 at *both* the PEND threshold and the review-capacity cut, with at least 200 negatives per group. The thresholds come from measurement: a 0.20 precision floor at an 8 % queue was near the ceiling (0.35) when fraud is 2.8 %, so the gate uses lift instead.
- **The registry** (`src/pulse/ml/registry.py`, MLflow): every version carries its SHA-256 and gate result as tags; the aliases `champion` and `challenger` are refused for a version that failed the gate.
- **Responsible defaults** (ADR 0028): the model can only send a case to a human (PEND), never reject it.
- **Monitoring**: shadow scores in every scored decision (`challenger_score`, `challenger_version`); PSI per feature against the training baseline (`drift.py`); performance on matured labels as they arrive (`performance.py`).

```mermaid
flowchart LR
  subgraph Time["request timeline"]
    R1["requests Jan-Mar<br/>(mature, verdicts known)"] --> R2["requests Apr<br/>(verdicts partly known)"] --> R3["requests May<br/>(too young)"]
  end
  R1 -->|train| M[model]
  R2 -->|out-of-time validation| M
  R3 -.->|never labelled yet| X[excluded]
  M --> G{gate}
```

```mermaid
flowchart TB
  P[planted unfair model<br/>gender proxy + biased labels] --> E1[FPR gap at PEND threshold 0.5:<br/>0.1 pp: looks fair]
  P --> E2[FPR gap at review capacity:<br/>13.8 pp: unfair]
  E1 --> G{gate checks both}
  E2 --> G
  G -->|fails| B[blocked: no alias]
```

## See it run

From `docs/_generated/ml/` (Phase 6, Tier A, `tests/integration/test_ml_lifecycle.py`):

| Model | ROC AUC | PR AUC | Lift at capacity | Brier | Gate |
|---|---|---|---|---|---|
| champion v1 (`56c8e79c...`) | 0.837 | 0.447 | 6.59 | 0.018 | **pass** |
| planted unfair v2 | 0.749 | 0.400 | — | 0.026 | **fail**: ROC AUC < 0.75; FPR gap by gender 0.138 > 0.05 at review capacity |

- **Reproducibility**: a full recomputation from the same data produced the same SHA-256 (`reproducibility.json`).
- **Shadow** on a Tier A day: 2,024 decisions scored by both; agreement at the PEND threshold 99.85 %, score correlation 0.905.
- **On the Iceberg offline store** (B4, 30 days, Chapter 13): a challenger trained on lake features passed the gate (ROC AUC 0.829), with 99.87 % agreement with the champion over 54,686 decisions.
- **Drift**: on a 1-day run the member-history features show PSI 1.28 ("significant"), because one day has almost no history compared with training. The explanation sits next to the number in the report: a drift alarm needs context, not suppression.
- Charts: `ml-roc.png`, `ml-precision-recall.png`, `ml-calibration.png`, `ml-fairness-fpr.png`, `ml-feature-drift.png`, `ml-delayed-label-coverage.png` in `docs/_generated/charts/`.

## Why this way

- **ADR 0014**: LightGBM, MLflow and SHAP. *Rejected:* deep models (no gain on tabular features, slower exact explanations); a home-grown registry (MLflow's aliases and tags do the job).
- **ADR 0026**: the label-delay and leakage policy. *Rejected:* "train on everything known now" (leaks the future into the past).
- **ADR 0028**: no ML-only rejects.
- *Rejected: fairness at one threshold.* The planted model shows why: it passed at the threshold and failed where the queue is.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| labels from after the cut-off leak into training | offline metrics too good, live performance falls | the label policy is unit-tested; out-of-time validation |
| a biased model is trained | the FPR gap at capacity exceeds 0.05 | the gate; aliases refused |
| training is non-deterministic | the same data gives a different hash; S7 re-scoring cannot be trusted | reproducibility check (same SHA-256 twice) |
| live traffic drifts | PSI above 0.25 on features or the score | drift report; Phase 10 alert |
| the challenger is worse | it never decides; shadow comparison shows it | shadow agreement and delayed-label performance |

## Check yourself

1. Why does PULSE refuse to label a 30-day-old request even if its verdict is known?
   <details><summary>Answer</summary>Maturity is 90 days: training only on early verdicts would bias the labels toward fast investigations (often the obvious frauds). Requests must be old enough that their label distribution is final.</details>
2. Why gate fairness at the review-capacity cut and not only at the 0.5 threshold?
   <details><summary>Answer</summary>Almost no case scores above 0.5, so everyone looks equal there. The review queue takes the top 8 %, and that is where honest members are sent to review; the planted model's gap was 13.8 percentage points there.</details>
3. What makes "same data, same model bytes" possible with gradient boosting?
   <details><summary>Answer</summary>One thread, `deterministic=true`, a fixed seed and a fixed row order: no race between threads in histogram building.</details>
4. What can a shadow challenger not tell you?
   <details><summary>Answer</summary>Whether it is *right*: on decision day no label exists. Shadow shows agreement and stability; correctness comes later from matured labels.</details>
5. A feature's PSI is 1.28 on a one-day run. Is the model broken?
   <details><summary>Answer</summary>Not necessarily: a one-day run has little member history compared with training. The number is real and reported; its explanation goes next to it.</details>
