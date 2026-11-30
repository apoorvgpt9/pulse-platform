# 06. CDC and temporal joins: state as of event time

> **In one sentence:** the policy database's changes stream into Kafka through change data capture, and Flink joins each request with the policy *as it was at the request's event time*, publishing a correction if a backdated change later proves the first answer wrong.

## In one picture

```mermaid
flowchart LR
  PG[(policy admin Postgres<br/>insert-only version tables)] -->|WAL| DBZ[Debezium<br/>Kafka Connect]
  DBZ --> PC[(policy.changes<br/>compacted)]
  RQ[(preauth.requested)] --> TJ
  PS[(provider.status)] -->|broadcast| TJ
  PC --> TJ["Flink temporal join<br/>keyed by member_token<br/>policy versions in state"]
  TJ --> VAL[(preauth.validated<br/>revision 0)]
  TJ --> COR[(policy.corrections<br/>revision n, exactly once)]
```

## The problem

On 3 March a member is admitted to a Lucknow hospital for a cholecystectomy, and the request arrives at 09:14. The policy admin system shows the member's 24-month waiting period for that procedure ending on 10 March, so the honest answer at 09:14 is "waiting period not served". At 16:00 the same day, an operator records an endorsement **backdated** to 1 February: the waiting period was waived by a portability transfer. "What was the policy at the request's event time?" now has a different answer than it had at 09:14. A batch job that runs at night can simply use the final data. A streaming decision cannot wait for the night.

## How it works

### Concepts first

- **CDC (change data capture)**: reading a database's change log (Postgres's WAL) and publishing every insert, update and delete as an event, without polling or triggers. **Debezium** does this as a Kafka Connect source; it first takes a consistent *snapshot*, then streams.
- **Bitemporal data**: each policy version has a *valid time* (when it is true in the world: `valid_from`, `valid_to`) and a *transaction time* (when the system learned it). A backdated endorsement has a valid time in the past and a transaction time now.
- **Temporal join**: join each event with the version of the other side that was valid at the event's time ("AS OF"). In SQL, `FOR SYSTEM_TIME AS OF`; in PULSE, a keyed Flink operator that keeps all versions in state.
- **Speculate, then correct**: answer with what is known now; when a later change alters a past answer, publish a new revision. Consumers that care about finality read the latest revision.

### How it works here

- **Insert-only version tables** in the policy admin database (`infra/local/postgres/policy_admin.sql`): every change is a new row with `version_no`, `valid_from`, `valid_to` and the transaction time. Debezium publishes them to `policy.changes` (Debezium JSON, compacted by primary key).
- **The join** (`flink/jobs/temporal-policy`): keyed by `member_token`, it keeps the member's and the policy's versions in state. For each request it picks the versions valid at the request's event time *among those already known*, joins hospital network status (a broadcast stream), and emits `preauth.validated` with `revision 0`.
- **Corrections**: when a new version arrives whose valid time covers an already-joined request, and the join result changes, the job emits `policy.corrections` with the next revision (exactly-once sink). The decision service can then flag the earlier decision (`ADVISORY_POLICY_CHANGED`).
- **Absorb reference data first**: pipelines wait until the Debezium snapshot has been absorbed before replaying traffic; otherwise every early request would be joined against an empty state and "corrected" moments later.

```mermaid
sequenceDiagram
  participant P as Policy admin
  participant K as policy.changes
  participant J as Temporal join
  participant R as preauth.requested
  participant C as policy.corrections
  R->>J: request at event time 3 Mar 09:14
  J->>J: version 4 valid on 3 Mar: waiting period not served
  J-->>R: preauth.validated revision 0
  P->>K: 16:00: version 5, valid from 1 Feb (waiver)
  K->>J: version 5
  J->>J: re-evaluate joined requests whose event time is in [1 Feb, ...)
  J->>C: revision 1: waiting period served
```

```mermaid
timeline
  title Two clocks for one policy version
  1 Feb : valid_from of the waiver (valid time)
  3 Mar 09:14 : request event time : joined with version 4
  3 Mar 16:00 : version 5 recorded (transaction time) : correction published
```

## See it run

`tests/integration/test_temporal_join.py` (`docs/_generated/phase3/temporal-join-vs-reference.json`): one simulated day, Debezium snapshot of 146,883 rows in 4.2 s, then streaming.

| Check | Result |
|---|---|
| requests joined by Flink vs batch reference | 4,487 / 4,487 |
| mismatches of the *final* revision against the batch reference with full knowledge | **0** |
| duplicate validated records | 0 |
| corrections published | 15 (8 policy versions, 2 member versions, 5 network status changes) |
| planted backdated endorsements delivered *after* their requests | 5 of 5 corrected |

## Why this way

- **ADR 0017**: Debezium for CDC, and the temporal join with corrections. *Rejected:* polling the policy tables (misses intermediate versions, loads the source); a lookup per request against Postgres (no "as of event time" for late changes, and the decision path would depend on the policy database's latency).
- *Rejected: wait until "all changes are in".* There is no such moment; backdated endorsements can arrive weeks later. Corrections make the stream converge to the batch answer.
- AS OF in SQL answers "what did the table say at time T" in one clock. Here two clocks matter: valid time (what was true) and ingest time (what was known), which is why the join speculates and corrects (Chapter 22 compares the guarantees).

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| the Debezium connector is renamed | it takes a new snapshot (offsets are keyed by name) | connector name is fixed in `infra/local/connect/` |
| a topic the connector writes to is missing | the connector shows RUNNING with zero errors but stalls (producer warns of an unknown topic) | count what arrives, not status pages: the pipeline waits on `policy.changes` offsets |
| traffic starts before the snapshot is absorbed | a burst of spurious corrections | pipelines wait for the snapshot's consumer lag to reach 0 |
| a correction arrives after the decision is final | the decision stands; an advisory flag is raised for review | `policy.corrections` consumers; analytics |

## Check yourself

1. Why do insert-only version tables make CDC easier to reason about?
   <details><summary>Answer</summary>Every change is a new row with its validity, so the change stream is a complete history; there are no in-place updates that lose the previous state.</details>
2. What is the difference between valid time and transaction time for a backdated endorsement?
   <details><summary>Answer</summary>Valid time is when it is true in the world (1 Feb); transaction time is when the system learned it (3 Mar 16:00).</details>
3. Why does the test compare the *final* revision with the batch reference?
   <details><summary>Answer</summary>Revision 0 is a speculation with what was known then; only after corrections does the stream have the same knowledge as the batch reference.</details>
4. Why is network status broadcast instead of keyed?
   <details><summary>Answer</summary>It is small and every member's request needs any hospital's status; broadcasting it to every parallel instance avoids a second keyed join.</details>
