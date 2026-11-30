# 01. The business: cashless pre-auth, fraud and SLAs

> **In one sentence:** when a policyholder is admitted to a network hospital, the hospital asks the insurer to guarantee payment before treatment, and the insurer must answer within an hour, accurately, fairly and without paying for fraud.

Everything in this repository is **synthetic**: *Kestrel Health Insurance Ltd*, its hospitals, members and numbers are invented (PLAN.md §1.2).

## In one picture

```mermaid
sequenceDiagram
  participant M as Member
  participant H as Network hospital
  participant K as Kestrel (PULSE)
  participant R as Reviewer
  M->>H: admitted (planned or emergency)
  H->>K: cashless pre-auth request (diagnosis, procedure, estimate)
  K->>K: rules: cover, network, waiting periods, sum insured, sub-limits
  K->>K: fraud score on streaming features
  alt clean and covered
    K-->>H: APPROVE (amount) within seconds
  else not covered
    K-->>H: REJECT (rule reason, never by the model alone)
  else needs a human
    K->>R: PEND: review queue
    R-->>K: approve / reject within the SLA
    K-->>H: final decision
  end
  H->>K: interim bills, enhancements, discharge request
  K-->>H: final authorisation at discharge (within 3 h)
```

## The problem

Indian health insurance runs on **cashless** claims: the hospital treats now and bills the insurer, provided the insurer authorised it in advance. The regulator sets the clock. The IRDAI *Master Circular on Health Insurance Business* (ref. IRDAI/HLT/CIR/PRO/84/5/2024, 29 May 2024) requires a decision on a cashless request "immediately but not more than one hour" after receipt (¶15(b)), and final authorisation at discharge "within three hours" (¶16(a)). If the insurer is late at discharge, the extra hospital charges come out of its shareholders' funds (¶16(b)). PULSE's synthetic SLAs copy these figures: 60 and 180 minutes (Chapter 12).

Speed fights with two other goals:

- **Fraud and abuse**: inflated estimates, phantom stays, rings of members sharing phone numbers and addresses, upcoding of procedures. An insurer that approves everything instantly pays for all of it.
- **Fairness and governance**: a model that sends honest members to manual review more often because of who they are causes harm, and a model must never be the only reason for a rejection.

## How it works

### Concepts first

- **Pre-authorisation (pre-auth)**: the hospital's request for a payment guarantee: an **initial** request at admission, **enhancements** when costs grow, and a **discharge** request with the final bill.
- **Network hospital**: a hospital with a cashless agreement. Network status can change (suspensions), and the change must apply at the right time.
- **Policy rules**: cover dates, waiting periods (initial 30 days; 24 months for some procedures; 36 months for pre-existing diseases), sum insured remaining, room-rent caps and procedure sub-limits. All values here are synthetic (`config/rules/core.yaml`).
- **TPA**: a third-party administrator that processes claims for insurers; PULSE plays the insurer's own decisioning platform.
- **Delayed labels**: fraud is confirmed by investigators weeks later, so on decision day nobody knows the right answer (Chapter 11).

### How it works here

| Stage | PULSE component | Chapter |
|---|---|---|
| request and stay events arrive | Kafka topics `preauth.requested`, `stay.events` | 03, 04 |
| policy state as of the event time | Debezium CDC + Flink temporal join | 06 |
| streaming features (history, hospital load, rings) | Flink feature jobs, Valkey | 07, 09 |
| rules + fraud score + explanation | decision service, LightGBM, SHAP | 10, 11 |
| review queue and SLA timers | review API, Flink SLA timers | 12 |
| exactly once to the hospital | Kafka transactions, outbox | 08 |
| history, training, backfill | Iceberg lakehouse | 13 |
| operations dashboards | ClickHouse | 14 |

```mermaid
flowchart LR
  A[request] --> B{eligible?<br/>rules}
  B -- no --> REJ[REJECT<br/>reason code]
  B -- yes --> C{amount findings?<br/>SI, room cap}
  C -- yes --> PEND[PEND]
  C -- no --> D{fraud score >= 0.5?}
  D -- yes --> PEND
  D -- no --> APP[APPROVE<br/>amount = min of estimate, SI, sub-limit]
  PEND --> REV[review queue / SLA timers]
```

## See it run

A Tier A day of the `fast` profile (Phase 5, `docs/_generated/phase5/decisions-effectively-once.json`): 2,270 requests gave **1,776 approvals, 247 pends and 247 rejections**, every rejection by rules alone and equal to the generator's ground truth. In Phase 8's day, 40 pended cases were decided by reviewers, 109 were auto-approved by the SLA timer and 5 high-risk cases went to a supervisor (Chapter 12).

Where the day's 2,270 requests went:

```mermaid
pie showData
  title One fast-profile day (Phase 5): 2,270 requests
  "approved automatically" : 1776
  "pended for review" : 247
  "rejected by rules" : 247
```

## Why this way

- **ADR 0001** lists the requirement conflicts this business creates and how each is resolved: speed vs exactly-once, freshness vs reproducibility, auto-approval vs fraud control, and others.
- **ADR 0028**: no ML-only rejects. A model's job is to prioritise human attention, not to deny care.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| decisions take longer than the SLA | a regulatory breach; the patient waits | turnaround analytics, `SLA_BREACHED` flag, SLO burn alerts |
| a model rejects on its own | a governance breach | REJECT only from rules; tested (`reject_agrees_with_ground_truth`) |
| auto-approval at the deadline approves flagged cases | fraud paid by design | the SLA act sends flagged cases to a supervisor (ADR 0023) |
| a policy change is applied at the wrong time | wrong eligibility | the temporal join with corrections (Chapter 06) |

## Check yourself

1. Why does PULSE never reject a request because of the fraud score alone?
   <details><summary>Answer</summary>Governance (ADR 0028): a statistical model can be wrong and biased; a rejection denies cashless care, so only explicit rules may reject, and the model can only send a case to a person.</details>
2. What are the two regulatory clocks, and where do they come from?
   <details><summary>Answer</summary>One hour for a cashless decision and three hours for discharge authorisation, from the IRDAI master circular of 29 May 2024 (¶15(b), ¶16(a)).</details>
3. Why can't the insurer simply wait for fraud verdicts before paying?
   <details><summary>Answer</summary>Verdicts take 30 to 90 days, while the patient is in hospital now; decisions must be made on what is known within the hour.</details>
