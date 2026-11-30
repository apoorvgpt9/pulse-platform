# Phase 8 notes: human review queue and SLA timers

## What was built
- `flink/jobs/sla-timers`: `SlaTimerJob` (decisions -> keyed by request -> `SlaFunction` -> `sla.actions`,
  exactly-once sink). Processing-time timers at deadline − 20 min (escalate) and deadline − 5 min (act:
  auto-approve with a flag, or hand to a supervisor if the model flagged the case); a final decision cancels
  both; deterministic action ids.
- Postgres `review_cases` (one per PEND, opened in the decision service's transaction; optimistic `version`)
  and `review_actions` (every attempt, applied or not; the `reviewer.actions` outbox).
- `src/pulse/review/`: `store.py` (the "first action wins" rule), `api.py` (FastAPI: queue, case, action with
  409 on conflict; the page), `page.html` (one small page, no external assets), `relay.py`
  (`reviewer.actions`, at least once), `cli.py` (`pulse review serve | relay`).
- Decision service: consumes `reviewer.actions` and `sla.actions` in the same batches as requests; final
  decisions are version 1 (`decided_by` REVIEWER or SLA_TIMER, flags `SLA_AUTO_APPROVED`, `SLA_BREACHED`).
- SLA parameters in `config/rules/core.yaml` (`sla:`), read by the decision service and passed to the job.
- ADR 0023. The 60/180-minute figures were checked against the IRDAI master circular (ref.
  IRDAI/HLT/CIR/PRO/84/5/2024, ¶15(b) and ¶16(a)).

## Lessons worth teaching
- **An SLA is a wall-clock promise** (ch. 07): event-time timers wait for later events, and a pending request
  is usually quiet, so they might never fire. Processing-time timers fire on time; computing their instants
  from *recorded* times makes restarts and replays schedule the same instants (overdue ones fire at once).
- **Optimistic concurrency needs one serialisation point** (ch. 09): `UPDATE ... WHERE version = $seen` in
  one statement; the row lock orders the racers and the loser learns who won. No claim locks, no expiry.
- **Automation must lose to humans** (ch. 09): the timer's action applies only while the case is undecided,
  so a reviewer who acted first always wins, and a late reviewer is told the timer decided.
- **Escalation is not a state change for the reader** (ch. 09): raising priority does not bump the version,
  so the 40-minute escalation never turns a reviewer's click into a conflict.
- **Idempotent retries by deterministic ids** (ch. 06): the same reviewer, version and action is the same
  action id, so a retried HTTP request returns the first answer instead of a confusing 409.

## Numbers
From `docs/_generated/phase8/review-sla.json` (Tier A, 1 simulated day, 2,209 requests, 2026-11-30):
- Race: 40 cases, two reviewers each at the same version: 40 applied, 40 conflicts (409 naming the winner),
  40 final decisions by the winner; an HTTP retry of a winning action returned the first answer.
- Timers (compressed offsets, overdue on start): 114 open cashless cases timed, 109 auto-approved (flagged),
  5 high-risk to a supervisor, 0 fired early, all 25 timer actions on reviewed cases lost (CONFLICT);
  82 discharge cases not yet due (180-minute deadline); a reviewer's own hand-off was kept.
- Late reviewer: 409 naming SLA_TIMER; a supervisor approved at version 1; 150 final v1 decisions in both
  Postgres and the topic; at most one final decision per request.
- JUnit `SlaFunctionTest` 7/7 with the harness's fake clock (40/55, 160/175 for discharge, restore, overdue).
