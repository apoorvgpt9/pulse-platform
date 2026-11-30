# 0028: No rejection by the model alone

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 5 (ADR 0001 C8)

## Context

A cashless pre-authorisation decides whether a patient's treatment is funded at the point of care. A fraud model is probabilistic, trained on synthetic labels here (and on delayed, partial labels in reality), and it can be unfair across groups (Phase 6 measures that). PLAN.md §4.2 makes it a governance rule: REJECT is rule-based only, never by ML alone.

## Decision

- **REJECT** only when a hard eligibility rule fails: not covered or policy inactive, hospital out of network, waiting period (`config/rules/core.yaml`). `decided_by = RULES`, and the reason is the rule outcome.
- The model can only move a case to **PEND** (human review) when its score is at or above `model.pend_at_or_above` (0.5). The reason code is `ML_HIGH_RISK`, alongside any amount findings (`SI_INSUFFICIENT`, `ROOM_OVER_CAP`).
- Otherwise **APPROVE**, with the approved amount capped by the sum insured remaining and the procedure's sub-limit.
- Every decision carries its reason codes, every rule result, and (when the model ran) the score, model version and top SHAP contributions.

## Alternatives considered

| Option | Why not |
|---|---|
| Auto-reject above a high score | Denies care on a model's word; violates the governance rule |
| No model on the automated path | Gives up the review-queue prioritisation the model exists for |

## Consequences

- The review queue (Phase 8) receives every high-risk case; its capacity is a Phase 6 metric (precision at the review queue's capacity).
- `tests/unit/decision/test_rules.py` checks that rule outcomes equal the generator's ground truth. The integration test reports how REJECT agrees with the ground-truth rule outcome (`docs/_generated/phase5/decisions-effectively-once.json`).

## What would change this

A regulator or product decision that changes the rule; the code would change only after this ADR does.
