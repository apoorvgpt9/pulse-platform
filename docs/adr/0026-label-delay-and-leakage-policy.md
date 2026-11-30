# 0026: Label delay and leakage policy

- **Status:** accepted (implemented in Phase 6)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 6 (ADR 0001 C14)

## Context

Fraud verdicts come from investigations that finish 30 to 90 days after the admission (`labels.delay_days` in the rate profiles), most cases are never investigated, and some investigations are inconclusive. A model trained at time *T* on "the truth" for recent requests would learn from verdicts nobody had at *T*. This is label leakage: offline metrics look better than the model will ever be in production, and the model learns patterns from the future. The generator knows the true answer for every request; the training pipeline must pretend it does not.

## Decision

At training cut-off *T* (the end of the training data), each request gets a label by `src/pulse/ml/labels.py`:

| Case | Label |
|---|---|
| request younger than the maturity window (`event_time > T − 90 days`) | **excluded** (immature), even if a verdict already arrived |
| verdict FRAUD_CONFIRMED available by *T* | **1** |
| verdict NOT_FRAUD available by *T* | **0** |
| verdict INCONCLUSIVE | **excluded** |
| mature, no verdict by *T* (never investigated, or verdict later than *T*) | **0** (assumed clean, as insurers do) |

- The maturity window equals the longest label delay (90 days), so every mature request has had its full chance of a verdict.
- Early positives of immature requests are excluded too. Keeping them without their immature negatives would over-represent fraud in recent weeks.
- Validation is **out of time**: the latest 30 % of the mature requests, by event time.
- The same policy drives **delayed-label performance tracking** (`src/pulse/ml/performance.py`). A decision's correctness becomes knowable only as verdicts arrive, so live performance is reported with its label coverage as of each date.
- Fairness attributes (age band, gender, city) are joined for the gate only and are never model inputs.

## Alternatives considered

| Option | Why not |
|---|---|
| Use the generator's ground truth directly | Leakage: the bootstrap model of Phase 5 did this, and it is replaced by the first governed model |
| Treat unlabelled requests as unknown and train only on investigated cases | Investigations are biased toward suspicious cases (selection bias), and 98 % of clean cases would be thrown away |
| A shorter maturity window (for example 30 days) | Fresher data, but negatives would include frauds whose verdicts were still on the way |

## Consequences

- Training data trails the present by 90 days. Recent fraud patterns reach the model late. That is the honest cost, and the drift monitor exists to notice when it matters.
- Uninvestigated frauds are labelled clean, which is realistic label noise. The model card says so.
- `tests/unit/ml/test_governance.py` checks every case of the policy, including a verdict that arrives after *T*.

## What would change this

Faster investigations (shorter delays shrink the maturity window), or a second, interim label source (e.g. hospital audit flags) with its own delay.
