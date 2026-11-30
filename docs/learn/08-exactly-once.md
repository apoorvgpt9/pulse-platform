# 08. Exactly once, end to end (and why it is really "effectively once")

> **In one sentence:** no single system gives "exactly once" across Kafka, Flink, Postgres and an HTTP call to a hospital; PULSE gets the *effect* of exactly once by making one hop transactional and every other hop idempotent, with a key carried across every boundary.

## In one picture

```mermaid
flowchart LR
  subgraph K1["Kafka (input)"]
    E[(preauth.enriched)]
  end
  subgraph D["Decision service: one batch = one unit of work"]
    P[poll batch<br/>read_committed]
    PG[(Postgres<br/>decisions + outbox<br/>ONE transaction)]
    TX[Kafka transaction:<br/>produce decisions +<br/>commit input offsets]
  end
  subgraph K2["Kafka (output)"]
    O[(decisions)]
  end
  R[outbox relay<br/>at least once] --> H[hospital endpoint<br/>dedupes by Idempotency-Key]
  E --> P --> PG --> TX --> O
  PG -.rows.-> R
  classDef idem fill:#e8f1fd,stroke:#257de0;
  class PG,H idem;
```

Blue boxes are made safe by **keys** ([idempotency](../glossary.md#idempotent)); the Kafka transaction is made safe by **atomicity**. Nothing spans both.

## The problem

At 14:02 a hospital in Pune sends a cashless pre-auth request for an appendectomy. The decision service approves ₹38,000 and must:

1. store the decision (the explanation record, for audits and B7),
2. publish it on `decisions` (analytics, the SLA timer job, the lakehouse),
3. notify the hospital, so the patient can be admitted.

Now pull the power cord after step 1. On restart the service sees the same request again. Approve twice? Then analytics count two approvals and the hospital may get two notifications. Skip it, because "it is in the database"? Then `decisions` never hears about it and the SLA timer never starts. Each answer is wrong in one of the crash windows. *Exactly once* means the outcome is the same as if no crash had happened, whatever the crash point.

## How it works

### Concepts first

- **At-least-once delivery**: retry until acknowledged. Nothing is lost, but anything can be delivered twice.
- **Idempotent operation**: doing it twice has the same effect as doing it once. "Insert decision `D-R123-0` if absent" is idempotent; "insert a decision" is not.
- **Kafka transactions**: a producer can write to several partitions *and* commit a consumer group's offsets atomically. Readers with `isolation.level=read_committed` see all of it or none of it. This covers **Kafka-to-Kafka** work only.
- **Fencing**: a producer has a `transactional.id`. When a restarted instance calls `init_transactions()` with the same id, the broker aborts the dead instance's open transaction and rejects its future writes (a "zombie" cannot commit).
- **Two-phase commit sink (Flink)**: a Flink sink pre-commits data at a checkpoint barrier and commits when the checkpoint completes. Chapter 07 shows the barrier; the sequence is below.

```mermaid
sequenceDiagram
  participant JM as Flink JobManager
  participant Op as Operator (state)
  participant S as Kafka sink
  participant K as Kafka
  JM->>Op: checkpoint barrier n
  Op->>Op: snapshot state
  Op->>S: barrier n
  S->>K: flush records of epoch n (transaction still open)
  S-->>JM: pre-committed (snapshot includes transaction id)
  JM->>JM: all tasks acknowledged: checkpoint n complete
  JM->>S: notifyCheckpointComplete(n)
  S->>K: commit transaction n (records become visible)
  Note over S,K: a failure before commit: restore from checkpoint n-1,<br/>transaction n is aborted, records replayed
```

### How it works here

**Each hop and its guarantee** (ADR 0008):

| Hop | Mechanism | Key |
|---|---|---|
| hospital systems → `preauth.requested` | idempotent producer (`enable.idempotence`) | producer id + sequence |
| Flink jobs (temporal join, features) | checkpoints + deterministic output; exactly-once sinks where it matters | record identity is deterministic: re-processing emits byte-identical records |
| `preauth.enriched` → decision service → `decisions` | **one Postgres transaction + one Kafka transaction per batch** | `(request_id, decision_version)`, input `(topic, partition, offset)` |
| decision → hospital | transactional outbox + relay (at least once) + receiver dedupe | `notification_id` = Idempotency-Key |
| `decisions` → Iceberg | Flink Iceberg sink, data files committed on checkpoint | Kafka coordinates in each row |
| `decisions` → ClickHouse | Kafka engine (at least once) into ReplacingMergeTree | `(request_id, decision_version)` |

**The decision service's batch** (`src/pulse/decision/service.py`, `process`):

```mermaid
sequenceDiagram
  participant K as Kafka (preauth.enriched, reviewer/sla actions)
  participant D as Decision service
  participant P as Postgres (decisions + outbox)
  participant O as Kafka (decisions)
  participant N as Hospital notifier
  K->>D: poll a batch (read_committed)
  D->>P: BEGIN
  loop each record
    D->>P: decision stored for this input offset?
    alt stored, not published
      D->>D: re-emit the stored bytes
    else stored and published
      D->>D: skip (deliberate replay)
    else request already decided at another offset
      D->>D: skip (upstream duplicate)
    else
      D->>D: rules + features + score
      D->>P: INSERT decision, explanation, outbox row (ON CONFLICT DO NOTHING)
    end
  end
  D->>P: COMMIT
  D->>O: begin transaction, produce decisions
  D->>O: send_offsets_to_transaction(input offsets)
  D->>O: commit transaction
  D->>P: mark published
  P-->>N: outbox relay delivers with Idempotency-Key
  N-->>N: store once per key
```

Why each crash window is safe:

| Crash point | What restart sees | Result |
|---|---|---|
| before the Postgres commit | nothing stored, offsets not committed | batch redone from scratch |
| after the Postgres commit, before the Kafka commit | stored decisions, offsets not committed | stored bytes **re-emitted** byte for byte; no second decision |
| after producing, before the Kafka commit | an open transaction | `init_transactions` fences and aborts it; batch re-read; stored bytes re-emitted |
| after the Kafka commit, before `published` | offsets committed; rows unflagged | `reconcile()` flags rows whose input offset is below the committed offset |

Two more pieces make it hold:

- **The database enforces S1.** `CREATE UNIQUE INDEX decisions_one_final ON decisions (request_id) WHERE is_final` (`infra/local/postgres/pulse.sql`). A bug cannot create a second final decision; the insert would fail.
- **Static membership** (`group.instance.id`): a restarted instance takes its partitions back at once instead of waiting for the crashed member's session to time out.

## See it run

`tests/integration/test_decisions.py` kills the service with `kill -9` at each point (`PULSE_CRASH_AT=<point>:<n>`) and restarts it. From `docs/_generated/phase5/kill-mid-batch.json`:

| Crash point | Re-emitted | Reconciled | Decision records | Duplicated | Missing |
|---|---|---|---|---|---|
| after the Postgres commit | 50 | 0 | 2,270 | 0 | 0 |
| after producing | 50 | 0 | 2,270 | 0 | 0 |
| after the Kafka commit | 0 | 50 | 2,270 | 0 | 0 |

The relay was also killed after 25 deliveries without marking them delivered (`docs/_generated/phase5/decisions-effectively-once.json`): the hospital side received **2,295 deliveries but stored 2,270 notifications**, each at most twice, once per key. A deliberate replay (offsets reset to the start) decided nothing new: `replay_skipped: 2270`.

## Why this way

- **ADR 0008**: effectively once, not exactly once, end to end. **ADR 0013**: Postgres decision store with a transactional outbox.
- *Rejected: a distributed transaction (XA) across Kafka and Postgres.* Kafka does not take part in XA; even if it did, a coordinator failure blocks both systems.
- *Rejected: writing decisions to Kafka first and Postgres from a consumer.* The explanation record would lag the decision; the hospital could be notified of a decision that is not yet auditable.
- *Rejected: "check Postgres, then decide" without the input-offset key.* It cannot tell a crash re-processing (must re-emit) from a deliberate replay (must not).

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| two instances share a `transactional.id` | the second fences the first: one stops with `ProducerFencedException` | service logs; the instance id is part of the deployment's identity |
| the transaction timeout (10 s) is shorter than a batch | the broker aborts it mid-batch; the batch is redone | `transaction failed; aborting and rewinding` warnings, lag growth |
| a consumer reads `decisions` with `read_uncommitted` | it sees aborted records | contract tests require `read_committed` in every PULSE consumer |
| the outbox relay dies | notifications pile up in `outbox` (never lost) | outbox age metric (Phase 10 SLO) |
| the receiver ignores the Idempotency-Key | a redelivery becomes a duplicate notification | `hospital_inbox.deliveries` > 1 is expected; two rows for one key are not |

## Check yourself

1. Why must the service re-emit the *stored bytes* instead of deciding again after a crash?
   <details><summary>Answer</summary>Deciding again could give a different result: the model or the features may have changed, and even the timestamp differs. Downstream would then see a decision that does not match the stored explanation. Re-emitting the stored bytes makes the retry byte-identical.</details>
2. A deliberate replay resets the input offsets to zero. Why does nothing get re-published?
   <details><summary>Answer</summary>Every stored decision is flagged `published` once its Kafka transaction committed; the replay finds the input offset stored and published, and skips it (`replay_skipped`).</details>
3. Which invariant does the database itself enforce, and how?
   <details><summary>Answer</summary>S1, at most one final decision per request: a partial unique index on `request_id WHERE is_final`.</details>
4. Why is the hospital notification at least once and not exactly once, and why is that fine?
   <details><summary>Answer</summary>An HTTP call cannot join a transaction: a crash between the POST and marking it delivered must resend. The receiver stores by Idempotency-Key, so the *effect* is once.</details>
5. What does fencing protect against?
   <details><summary>Answer</summary>A "zombie" instance that was presumed dead but is still running: once a new instance with the same `transactional.id` initialises, the broker rejects the old one's writes and aborts its open transaction.</details>
