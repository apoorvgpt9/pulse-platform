# 0014: LightGBM, MLflow and SHAP, governed by an approval gate

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 5 and 6

## Context

The fraud score must be fast (B1), explainable per decision (B7), reproducible bit for bit (S7), governed (an approval gate with fairness and performance checks), and comparable against a challenger on live traffic before promotion. The model need not be good at real fraud; it must be honestly evaluated, monitored and controlled.

## Decision

- **LightGBM** gradient-boosted trees on the request-time feature vector (`config/models/fraud.yaml` lists the inputs). Training and scoring run single-threaded with `deterministic=true`, so the same data and seed give the same model text (same SHA-256), and the same text and vector give the same score.
- **Exact TreeSHAP** contributions from LightGBM itself (`pred_contrib=True`). They are cheap enough to compute for every decision; the top five are logged.
- **MLflow** (Tier A: Postgres backend store, artifacts on the local disk served by the tracking server; Tier B: S3 on RustFS). Each candidate is a run with its model text, model card, evaluation and drift baseline as artifacts, and is registered as a model version tagged with its SHA-256 and gate result.
- **Lifecycle by aliases** (MLflow 2.9+ deprecated stages): `challenger` is scored in shadow by the decision service and logged next to the champion's score; `champion` decides. The registry refuses either alias for a version whose gate failed.
- **The approval gate** (`config/models/fraud.yaml`) is evaluated on an out-of-time validation set under the label policy (ADR 0026):
  - ROC AUC ≥ 0.75
  - PR AUC ≥ 0.25
  - precision at the review queue's capacity (8 % of requests) ≥ 0.20
  - Brier ≤ 0.05
  - false-positive-rate gap at the PEND threshold ≤ 0.05 across values of age band, gender and city (values with at least 200 true negatives)
- **Monitoring:** PSI per feature and for the score against the training baseline stored with the version, and delayed-label performance as verdicts arrive.

## Alternatives considered

| Option | Why not |
|---|---|
| Deep learning | No need on tabular features; slower, harder to explain and to make bit-reproducible |
| Logistic regression | A fine baseline, but weaker on interactions (rings, peer deviation) |
| SHAP's `TreeExplainer` package | Same values, an extra dependency on the decision path; LightGBM's built-in contributions suffice |
| MLflow model stages | Deprecated; aliases express the same lifecycle |
| A managed registry (SageMaker, Vertex) | Cloud-only; Tier A must run locally |

## Consequences

- `tests/integration/test_ml_lifecycle.py` proves reproducibility (two trainings give identical bytes), that the gate blocks a planted unfair model (a gender proxy plus biased labels) and refuses to promote it, and the shadow comparison.
- The decision service depends on the registry at start-up and caches versions locally, verified by SHA-256. If the registry is unreachable it falls back to the bootstrap model and logs it (`--model-source mlflow` makes that a hard failure).

## What would change this

A model family whose scoring cannot be made bit-reproducible (then S7 compares with a tolerance, and this ADR says so), or a regulator requiring a specific explanation method.
