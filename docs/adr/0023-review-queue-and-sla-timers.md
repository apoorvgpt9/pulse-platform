# 0023: SLA timers in processing time on recorded deadlines, and "first action wins" for reviews

- **Status:** accepted (implemented in Phase 8)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 8

## Context

A PEND decision sends a case to a human. Two clocks run against it:

- **The regulator's clock.** The IRDAI *Master Circular on Health Insurance Business* (ref. IRDAI/HLT/CIR/PRO/84/5/2024, 29 May 2024) says the insurer "shall decide on the request for cashless authorization immediately but not more than one hour of receipt of request" (¶15(b)). It also says the insurer "shall grant final authorization within three hours of the receipt of discharge authorization request from the hospital" (¶16(a)); beyond three hours, any extra hospital charge is borne by the insurer from shareholders' funds (¶16(b)). [Source PDF on irdai.gov.in](https://irdai.gov.in/documents/37343/365525/%e0%a4%b8%e0%a5%8d%e0%a4%b5%e0%a4%be%e0%a4%b8%e0%a5%8d%e0%a4%a5%e0%a5%8d%e0%a4%af+%e0%a4%ac%e0%a5%80%e0%a4%ae%e0%a4%be+%e0%a4%b5%e0%a5%8d%e0%a4%af%e0%a4%b5%e0%a4%b8%e0%a4%be%e0%a4%af+%e0%a4%aa%e0%a4%b0+%e0%a4%ae%e0%a4%be%e0%a4%b8%e0%a5%8d%e0%a4%9f%e0%a4%b0+%e0%a4%aa%e0%a4%b0%e0%a4%bf%e0%a4%aa%e0%a4%a4%e0%a5%8d%e0%a4%b0+_+Master+Circular++on+Health++Insurance+Business++29052024.pdf/5e707a91-b5de-1ec1-cf18-b66273a6839d?t=1716962621002&version=1.0); text checked on 2026-11-30. PULSE is fictional and its parameters are synthetic, but they are *inspired by* these two figures: 60 minutes for cashless requests (INITIAL, ENHANCEMENT), 180 minutes for DISCHARGE. The 40- and 55-minute points are PULSE's own operating choices, not the circular's.
- **The reviewers' clock.** Several reviewers see the same queue. Two can open the same case and act within a second of each other, and an SLA timer can fire while a reviewer is deciding.

The case needs exactly one final decision (S1), and an automated action must never undo or race a human's.

## Decision

**Timers (Flink `SlaTimerJob`, `SlaFunction`).** The job reads `decisions` and keys by request id. A PEND (decision version 0) registers two timers from the recorded deadline (request ingest time plus 60 or 180 minutes, set by the decision service from `config/rules/core.yaml`):

- *escalate* at deadline − 20 min (40 minutes into a cashless SLA): the case's priority goes up;
- *act* at deadline − 5 min (55 minutes): **auto-approve with the flag `SLA_AUTO_APPROVED`** if the case was pended only for amount findings, or **hand it to a supervisor** if the model flagged it (`ML_HIGH_RISK`, or score ≥ 0.5). The SLA never rejects, and never approves what the model flagged (ADR 0028).

Any final decision cancels both timers. Actions go to `sla.actions` (exactly-once Kafka sink) with deterministic ids `hash(request_id, kind, expected_version)`.

**Processing time, not event time.** An SLA is a promise about the wall clock: the timer must fire when 55 real minutes have passed even if no further event ever arrives for that request (the usual case: a pending request is quiet). Event-time timers fire only when the watermark advances, which needs later events on the same partitions, so a quiet night would stall them. Watermark idleness would not help: an idle partition holds the watermark back instead of advancing it. The price of processing time is reproducibility, and it is paid back by computing the timer instants from *recorded* times (the request's LogAppendTime, carried in the decision). A restart, a failover or a replay of `decisions` therefore schedules the same instants, and timers already overdue fire at once (tested: `SlaFunctionTest`, and the Tier A test replays `decisions` from the start).

**First action wins (optimistic version).** A review case (Postgres `review_cases`, opened in the decision service's PEND transaction) has a version. A reviewer's action names the version it saw and applies in one statement, `UPDATE ... WHERE version = $seen AND status <> 'DECIDED'`; applying it increments the version. Postgres's row lock serialises two simultaneous actions: the second re-checks the row after the first commits, finds the version moved, and the API answers **409 Conflict** naming the winner (`decided_by`, `actor`, `final_action`). A retried HTTP request (same reviewer, version and action) is the same action, by a deterministic action id, and returns the first result instead of a conflict.

SLA actions do not know the case version (the timer job sees only decisions). They apply only while the case is undecided: escalation only while it is not decided, and *act* only while it is `OPEN`. So the timer loses to any reviewer who committed first, and a reviewer who comes later gets a 409 naming `SLA_TIMER`. The 40-minute escalation changes priority only, not the version, so it never invalidates what a reviewer is looking at. A reviewer's own ESCALATE (hand-off to a supervisor) does change the version, and the timer's *act* then leaves the case to the supervisor.

**One final decision.** An applied reviewer action and its `reviewer.actions` record commit in one transaction (an outbox); a relay publishes them at least once. The decision service consumes `reviewer.actions` and `sla.actions` in the same batches and transactions as requests (ADR 0008). It applies SLA actions to the case, and writes the final decision (version 1, `decided_by` REVIEWER or SLA_TIMER, the logged features and score of version 0 kept), its notification and its `decisions` record. It makes a final decision only from the case's winning action, and at most one per request: the primary key and the `decisions_one_final` index enforce that in the database.

## Alternatives considered

| Option | Why not |
|---|---|
| Event-time timers | Fire only when later events advance the watermark; a quiet pending request would never time out |
| Timers in the decision service (a scheduler polling Postgres) | Works, but a second scheduler to operate and fail over; the Flink job gets checkpointed timer state and replay for free |
| Pessimistic locking (a reviewer "claims" a case) | Needs claim expiry and stale-claim handling, and the UI holds a lock while a person reads; optimistic versions cost nothing until two people actually collide |
| Last write wins | Two final decisions, or a silent overwrite of a human's decision (violates S1) |
| Reviewer actions straight to the `decisions` topic | The loser could not be told synchronously; with the check in Postgres the loser gets a 409 at once |

## Consequences

- Tests: `flink/jobs/sla-timers/src/test/.../SlaFunctionTest.java` covers the schedule with a fake clock (the operator test harness controls processing time). It checks escalation at 40 minutes and action at 55, discharge at 160 and 175, high risk sent to a supervisor, cancellation by a final decision, timers that survive a snapshot and restore, overdue timers firing once, and deterministic ids. `tests/integration/test_review_sla.py` (Tier A) covers the two-reviewer race, the timers losing to reviewers, the late reviewer's 409, the supervisor's decision, and S1 in Postgres and in the topic. Evidence: `docs/_generated/phase8/review-sla.json`.
- Auto-approval is a business risk accepted for SLA compliance, so it is flagged on the decision and visible in analytics (Phase 9). Its cap is the rules' approvable amount (minimum of the estimate, the sum insured remaining and the sub-limit).
- A supervisor who does not act within 5 minutes breaches the SLA. The final decision then carries `SLA_BREACHED`, and the breach rate is a Phase 10 SLO.
- The timers need the Flink job up. If it is down longer than the 5-minute act margin, cases breach; its restart fires the overdue timers at once.

## What would change this

A regulator rule that allows no auto-approval (then *act* always hands to a supervisor), or reviewer volumes where conflicts become frequent (then a soft claim hint in the UI, keeping the version check as the guarantee).
