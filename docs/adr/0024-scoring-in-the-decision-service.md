# 0024: Scoring location: in the decision service, not embedded in Flink

- **Status:** accepted (revisit after Phase 13's latency breakdown)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 5

## Context

The fraud model (LightGBM) can score inside the Flink feature job (exported to ONNX or PMML, or LightGBM's Java API) or in the Python decision service that applies the rules. B1 needs p99 < 1 s from request to decision; B7 and S7 need every score reproducible from the logged vector and model version, with SHAP contributions.

## Decision

Score in the **decision service** (Python, LightGBM 4.7): the booster is loaded from its exact bytes (checked against the recorded SHA-256), predicts with one thread, and computes exact TreeSHAP contributions (`pred_contrib=True`) for the top five features. The model version is the registry's champion. The feature vector arrives complete in `preauth.enriched`, so scoring adds no lookups.

## Alternatives considered

| Option | Why not (yet) |
|---|---|
| Score inside Flink (ONNX / LightGBM Java) | Saves one hop, but splits the model lifecycle across two runtimes: SHAP and governance live in Python, and B4 re-scoring would need bit-identical results from two implementations |
| A separate model-serving service (e.g. a model server behind HTTP) | One more network hop and deployment on the decision path, for one model |

## Consequences

- One runtime holds rules, model and explanation, so S7 compares like with like. `tests/unit/decision/test_rules.py` checks determinism and the SHA-256 guard; the integration test re-scores every logged decision bit for bit.
- The decision service's batch processing (Postgres and Kafka transactions per batch) is on the latency path. Phase 13 measures the per-hop breakdown.

## What would change this

Phase 13 showing the service hop as the B1 bottleneck with no cheaper fix (then: ONNX in Flink, with the parity test extended to both runtimes).
