# 12. Human review and SLA timers

> **In one sentence:** a pended case gets two wall-clock timers computed from its recorded deadline; reviewers race safely because every action names the case version it saw, and an automated action always loses to a human who got there first.

## In one picture

```mermaid
stateDiagram-v2
  [*] --> OPEN: PEND decision (v0)<br/>case opened in the same transaction
  OPEN --> OPEN: SLA escalate at deadline - 20 min<br/>(priority only, version unchanged)
  OPEN --> DECIDED: reviewer APPROVE / REJECT<br/>(version must match)
  OPEN --> SUPERVISOR: reviewer ESCALATE (version + 1)
  OPEN --> DECIDED: SLA act at deadline - 5 min<br/>AUTO_APPROVE, flagged (not high risk)
  OPEN --> SUPERVISOR: SLA act at deadline - 5 min<br/>high risk: never auto-approved
  SUPERVISOR --> DECIDED: supervisor APPROVE / REJECT<br/>(version must match)
  DECIDED --> [*]: final decision v1 on the decisions topic
```

## The problem

A cashless request from a Nashik hospital is pended at 10:00 because the estimate exceeds the remaining sum insured. The IRDAI master circular (ref. IRDAI/HLT/CIR/PRO/84/5/2024, ¶15(b)) requires a cashless decision "immediately but not more than one hour" after the request. Kestrel's synthetic rule copies that: 60 minutes, and 180 for discharge (¶16(a) says three hours). Two reviewers open the case at 10:31. One clicks *Approve* at 10:33:20.4 and the other clicks *Reject* at 10:33:20.6. If nobody acts, the system must do *something* before 11:00, but it must never undo a human's decision or approve what the fraud model flagged.

## How it works

### Concepts first

- **Processing-time timer**: fires when the wall clock reaches an instant, even if no event ever arrives. **Event-time timer**: fires when the *watermark* reaches the instant, which needs later events (Chapter 07). An SLA is a promise about the wall clock, so it needs processing time.
- **Recorded deadline**: the deadline is computed from a recorded time (the request's broker timestamp plus 60 or 180 minutes), not from "now" when the timer is set. A restart or a replay therefore schedules the same instants, and timers already overdue fire at once.
- **Optimistic concurrency**: no locks while people read. Every change carries the version it was based on, and the store applies it only if the version still matches. The loser is told who won.
- **Idempotent retry**: the same reviewer, case version and action always gets the same action id, so a retried HTTP call returns the first answer.

### How it works here

```mermaid
flowchart LR
  D[(decisions)] --> J["Flink SlaTimerJob<br/>keyBy request_id<br/>2 processing-time timers"]
  J -->|ESCALATE / AUTO_APPROVE / SUPERVISOR| S[(sla.actions<br/>exactly once)]
  UI[review page] --> API["review API<br/>UPDATE ... WHERE version = seen"]
  API -->|"200 or 409"| UI
  API --> PG[(review_cases<br/>review_actions = outbox)]
  PG --> RL[relay] --> RA[(reviewer.actions)]
  S --> DS[decision service]
  RA --> DS
  DS -->|final decision v1| D
  DS --> PG
```

- **The timer job** (`flink/jobs/sla-timers/.../SlaFunction.java`): a PEND (decision version 0) registers *escalate* at deadline − 20 min and *act* at deadline − 5 min; any final decision deletes both. *Act* means auto-approve (flag `SLA_AUTO_APPROVED`) or, if the model flagged the case (`ML_HIGH_RISK` or score ≥ 0.5), a hand-off to a supervisor. Parameters live in `config/rules/core.yaml` (`sla:`).
- **The case store** (`src/pulse/review/store.py`): `review_cases` holds status and version. A reviewer action applies in one statement:

  ```sql
  UPDATE review_cases SET version = version + 1, status = 'DECIDED', ...
  WHERE request_id = $1 AND version = $seen AND status <> 'DECIDED'
  ```

  Postgres's row lock orders two simultaneous attempts; the second re-reads the row after the first commits, finds the version changed, and matches nothing. The API answers **409** with the winner (`decided_by`, `actor`, `final_action`).
- **Timer actions lose to people.** They carry no case version, because the timer job only sees decisions. They apply only while the case is undecided: escalation unless decided, *act* only while `OPEN`. The escalation raises priority without changing the version, so a reviewer looking at the case is not interrupted by a conflict.
- **One final decision.** An applied reviewer action and its `reviewer.actions` record commit together (an outbox); the relay publishes them at least once. The decision service consumes `reviewer.actions` and `sla.actions` in its normal batches (Chapter 08) and writes the final decision as version 1, keeping the logged features and score of version 0. The `decisions_one_final` index guarantees at most one.

```mermaid
sequenceDiagram
  participant A as Reviewer A
  participant B as Reviewer B
  participant API as Review API
  participant PG as Postgres
  participant DS as Decision service
  A->>API: APPROVE, expected_version 0
  B->>API: REJECT, expected_version 0
  API->>PG: UPDATE ... WHERE version = 0 (A)
  API->>PG: UPDATE ... WHERE version = 0 (B) waits for A's row lock
  PG-->>API: A: 1 row (version 1, DECIDED)
  PG-->>API: B: 0 rows
  API-->>A: 200 {version: 1}
  API-->>B: 409 {decided_by: REVIEWER, actor: A, final_action: APPROVE}
  PG-->>DS: relay -> reviewer.actions (A's action)
  DS->>DS: final decision v1 (REVIEWER, APPROVE)
```

## See it run

**The schedule with a fake clock** (`SlaFunctionTest`, 7 tests; the operator test harness controls processing time): escalation at minute 40 and action at 55 for cashless, 160 and 175 for discharge; high risk goes to a supervisor; a final decision cancels both timers; timers survive a snapshot and restore; overdue timers fire once; ids are deterministic.

**End to end at Tier A** (`tests/integration/test_review_sla.py`, `docs/_generated/phase8/review-sla.json`; one simulated day, 2,209 requests):

| Check | Result |
|---|---|
| two reviewers at the same version, 40 cases | 40 applied, 40 conflicts (409 naming the winner), 40 final decisions by the winner (22 by A, 18 by B) |
| HTTP retry of a winning action | the first answer again (`replayed: true`) |
| timer job started late (every timer overdue), 114 open cashless cases | 109 auto-approved with the flag, 5 high-risk to a supervisor, 0 fired early |
| timer actions on the 40 reviewed cases | 25 fired, all 25 lost (CONFLICT) |
| a reviewer handed a case to a supervisor before the timers | the timer's act left it with the supervisor |
| discharge cases (180-minute deadline) | 82, correctly not yet due |
| a reviewer acting after the timer | 409 naming `SLA_TIMER` |
| a supervisor at the new version | 200; final decision by REVIEWER |
| final decisions per request (Postgres and topic) | at most 1; 150 v1 decisions in both |

The test compresses the offsets (escalate 30 s and act 60 s after the request) so it runs in minutes. The real 40/55-minute schedule is what the fake-clock tests check.

## Why this way

- **ADR 0023**: processing-time timers on recorded deadlines; first action wins by optimistic version.
- *Rejected: event-time timers.* A pending request is usually quiet; without later events the watermark does not move and the timer never fires.
- *Rejected: claim locks ("I'm reviewing this").* They need expiry, and a person reading holds a lock; versions cost nothing until two people actually collide.
- *Rejected: last write wins.* It silently overwrites a human decision or creates a second final decision.
- **ADR 0028** (no ML-only rejects): the timer may approve, never reject, and never approves a case the model flagged.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| the timer job is down past the 5-minute act margin | cases breach their SLA; on restart the overdue timers fire at once | `SLA_BREACHED` flag on final decisions, breach-rate SLO (Phase 10) |
| the relay is down | reviewer actions wait in `review_actions` (never lost); final decisions are late | unpublished-actions age |
| two reviewers act at once | one 200, one 409 naming the winner | the race test, every run |
| a supervisor does not act | the case stays with the supervisor past the deadline | supervisor-queue age alert |
| the Flink job's threshold differs from the decision service's | a high-risk *AUTO_APPROVE* is turned into a supervisor hand-off by the store | `apply_sla_action` checks `high_risk` itself |

## Check yourself

1. Why can the SLA timers run in processing time without losing reproducibility?
   <details><summary>Answer</summary>The instants are computed from recorded times (request ingest time plus the SLA), not from the moment the timer was set. Any restart or replay schedules the same instants.</details>
2. Why does the 40-minute escalation not bump the case version?
   <details><summary>Answer</summary>It only changes priority. Bumping the version would turn a reviewer's click on an escalated case into a conflict for no reason.</details>
3. Reviewer A approves at the same moment the timer auto-approves. What decides who wins?
   <details><summary>Answer</summary>The row lock in Postgres: whichever UPDATE commits first. The other matches nothing (the case is no longer OPEN, or the version moved): the timer's action is recorded as CONFLICT, or the reviewer gets a 409.</details>
4. Why is a retried HTTP request not a conflict?
   <details><summary>Answer</summary>Its action id is derived from (request, reviewer, version, action), so it is the same action; the API returns the stored result.</details>
5. Why does the final decision keep version 0's features and score?
   <details><summary>Answer</summary>They are what the reviewer (or the timer) acted on. B7 explains the final decision with them, and B4 can still re-score it bit for bit.</details>
