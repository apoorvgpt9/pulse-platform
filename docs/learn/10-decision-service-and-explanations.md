# 10. The decision service: rules, ML and explanation records

> **In one sentence:** the decision service applies explicit rules, asks a governed model only to *prioritise* human attention, and stores with every decision an explanation record that can be replayed later and re-scored bit for bit.

## In one picture

```mermaid
flowchart TB
  D["decision D-R123-1<br/>APPROVE ₹3,00,000<br/>decided_by SLA_TIMER"] --> V0["decision D-R123-0<br/>PEND (SI_INSUFFICIENT)"]
  V0 --> IN["inputs<br/>preauth.requested p2 @105<br/>preauth.enriched p3 @81"]
  V0 --> FV["feature vector core@1<br/>24 features, each with its version"]
  V0 --> RU["rules fired<br/>R01 ... R07 with details"]
  V0 --> MO["model pulse-fraud v1<br/>sha256 56c8e79c...<br/>score 0.0507"]
  MO --> SH["SHAP top 5<br/>estimate/SI +0.60, estimate +0.48, ..."]
  D --> RC["review case: escalated 10:53:11,<br/>AUTO_APPROVE applied, version 0 to 1"]
  D --> LT["latency per hop<br/>join 148 · features 23 · decide 43 · commit 8 ms"]
  D --> TR["trace link (Tempo / Grafana)"]
  V0 --> RP["reproduction: re-score = 0.0507<br/>bit-identical, model hash matches"]
```

This is the shape of a real B7 explanation (`docs/_generated/b7/explanation-example.json`).

## The problem

A Kestrel auditor asks, a month later: "Why was this admission approved for ₹3 lakh when the estimate exceeded the remaining sum insured?" The honest answer needs what the system knew *then*: the policy state at the request's event time, the features as they were visible at that moment, the rules and the model version used, who acted on the pended case, and when. Recomputing any of it today would answer a different question, because policies, features and models have all moved on since.

## How it works

### Concepts first

- **Rules first, model second**: eligibility rules (cover, network, waiting periods) can *reject*; amount rules can *pend*; the model can only *pend* (ADR 0028).
- **Explanation record**: everything needed to justify and reproduce a decision, written in the same transaction as the decision.
- **SHAP values**: additive contributions of each feature to the score (TreeSHAP, exact for tree models), so "why this score" has a quantitative answer.
- **Reproducibility (S7)**: re-scoring the logged vector with the logged model version gives the same score, bit for bit.

### How it works here

- **Rules** (`src/pulse/decision/rules.py`, `config/rules/core.yaml`): pure functions of the validated request (the temporal join's facts as of event time). For every request without a later correction, the outcome equals the generator's ground truth (unit-tested).
- **Score** (`src/pulse/decision/model.py`): LightGBM with one thread and `pred_contrib` for the SHAP top 5. The champion comes from the MLflow registry (alias `champion`, its SHA-256 verified against the local cache); a shadow challenger is scored and logged but never decides.
- **The decision** (version 0): REJECT (rules only), PEND (amount findings or `ML_HIGH_RISK`), or APPROVE with `min(estimate, SI remaining, sub-limit)`. A PEND opens a review case in the same transaction (Chapter 12); the final decision is version 1.
- **The explanation** (Postgres `decisions.explanation` plus the Avro record as produced): input coordinates, the vector with versions, the rules with details, the model name, version and hash, the scorer version, SHAP top 5, the challenger's score, and the request's late-visibility count.
- **Explain any decision** (`src/pulse/explain/explain.py`; `pulse explain <id>`; `GET /api/explain/{id}`): assembles the record from what was stored, adds the review case and every action (applied or lost), the latency per hop (broker timestamps from ClickHouse `pulse.hops`) and the trace link, then **re-scores** it and checks the model file's hash.

```mermaid
sequenceDiagram
  participant A as Auditor
  participant X as Explain API
  participant PG as Postgres
  participant CH as ClickHouse (hops)
  participant M as Model store
  A->>X: GET /api/explain/R123
  X->>PG: decisions v0/v1 (record bytes + explanation), review case, actions
  X->>CH: broker timestamps per topic for R123
  X->>M: model text for pulse-fraud v1
  X->>X: sha256(model) == logged hash? re-score vector == logged score?
  X-->>A: explanation + reproduction verdict + trace link
```

## See it run

B7 (`tests/acceptance/test_b7_explain.py`): two simulated days through the live pipeline; reviewers decide every third pended case and the SLA timers act on the rest. Then 30 decisions are sampled at random from "yesterday" (the first day), including pended ones. Each explanation must show the input offsets, and the records at those offsets really are this request's. It must also show the feature vector with versions, the rules, the model version and hash, the score, SHAP, the review case and the winning action, every hop and a trace link, and its reproduction must be bit-identical. Results: `docs/_generated/b7/b7-explain.json`; one full example: `explanation-example.json`.

Median hops over the sample in the first B7 run (Tier A): temporal join 124 ms, request features 18 ms, rules and model 49 ms, Kafka commit 18 ms. The join's median came from Flink's default 100 ms network-buffer flush in that job; it now flushes every 5 ms like the features job (Chapter 19 has the B1 numbers after the change).

What one explanation record links together, for the committed B7 example (`docs/_generated/b7/explanation-example.json`):

```mermaid
flowchart TB
  D["request R-426b...b3c0<br/>decision v0: PEND (SI_INSUFFICIENT)"] --> IN["inputs: preauth.requested p2 / offset 105<br/>preauth.enriched p3 / offset 81"]
  D --> FV["feature vector: feature set core@1,<br/>each feature with its version"]
  D --> RU["rules-core@1: R01 member covered,<br/>R02 policy active, R03 in network ..."]
  D --> M["model pulse-fraud v1<br/>sha256 56c8e79c...: score 0.0507"]
  M --> SH["SHAP top: request_estimate_to_si_remaining<br/>+0.602 ..."]
  D --> RC["review case: escalated,<br/>decided by the SLA timer"]
  RC --> V1["decision v1: APPROVE (final)"]
  D --> TR["latency: 4 hops, 112 ms end to end;<br/>trace link"]
  FV --> RE["re-score: 0.05066008549249226,<br/>bit-identical"]
  M --> RE
```

## Why this way

- **ADR 0024**: scoring in a service, not inside Flink. The model, its explanation and the Postgres transaction sit in one place that can be scaled and upgraded on its own. *Rejected:* embedding the model in the features job (a model upgrade would need a Flink savepoint and redeploy; explanation writes would need a second sink).
- **ADR 0028**: no ML-only rejects. **ADR 0014**: LightGBM, MLflow and SHAP.
- *Rejected: explanations recomputed on demand.* They would use today's state and could not be audited.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a model file changes under the same version | its hash no longer matches | the reproduction check in every explanation; the registry stores SHA-256 tags |
| scoring is non-deterministic (threads) | re-scores differ in the last bits | S7 checks in B4 and B7 |
| ClickHouse is down | the explanation still comes back, with only the ingest and decision instants | `latency.source` says so |
| a decision is pended and nobody has acted yet | the review case is shown with no actions | B7 accepts this; the SLA timers act at 55 minutes |

## Check yourself

1. Why does the model only ever cause a PEND?
   <details><summary>Answer</summary>Governance: a rejection of cashless care must have an explicit, explainable rule behind it; the model prioritises human review instead.</details>
2. What does "reproducible" mean for an explanation here, precisely?
   <details><summary>Answer</summary>Re-scoring the logged feature vector with the logged model version gives the logged score bit for bit, the SHAP top 5 are identical, and the model file's SHA-256 matches the logged hash.</details>
3. Why is the final decision (version 1) explained together with version 0?
   <details><summary>Answer</summary>Version 0 holds what the system knew and computed (features, score, rules); version 1 records who resolved the case and how. Together they answer "why".</details>
