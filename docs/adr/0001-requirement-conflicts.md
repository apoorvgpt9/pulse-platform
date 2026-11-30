# 0001: Requirement conflicts, and how each is resolved

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 1 (PLAN.md rule 19: "resolve conflicting requirements in writing before you build")

## Context

AS OF's raw-zone retention silently limited its replay promise: two requirements pulled against each other and nobody noticed until late. PLAN.md makes many strong promises at once: decisions within seconds, exactly once, event-time correctness, zero online/offline skew, bit-identical replay, erasure, 30-day backfill, two regions, on a 16 GB machine. This ADR lists every pair that conflicts, states which side wins where, and names the mechanism and the test that proves the resolution holds.

Measured inputs (Phase 0): an exactly-once Flink Kafka sink costs p99 1,044 ms at 1 s checkpoints; an at-least-once hop costs p99 17.5 ms; the B1 budget is p99 < 1,000 ms ([ASSUMPTIONS.md](../ASSUMPTIONS.md)).

## The conflicts

```mermaid
flowchart LR
  L[Decisions within seconds] <-->|C3| EO[Exactly once]
  L <-->|C4| ET[Event-time correctness]
  ET <-->|C5| PIT[Zero online/offline skew]
  PIT <-->|C6| SK[Approximate sketches]
  R[30-day replay and backfill] <-->|C1| KR[Kafka retention]
  ER[Erasure] <-->|C2| LOG[Logged features, immutable history]
  RS[Bit-identical re-scoring] <-->|C9| UP[Library and model upgrades]
  SLA[60-minute SLA auto-action] <-->|C7| ONE[Exactly one final decision]
  SLA <-->|C8| GOV[No ML-only rejects]
  DR[Two regions] <-->|C10| EO
  B5[Producer-first schema rollout] <-->|C11| BT[BACKWARD_TRANSITIVE]
  PRIV[Tokens only] <-->|C12| RING[Ring detection on phones and addresses]
  ORD[Per-member ordering] <-->|C13| HOT[Hot hospitals]
  LBL[Labels arrive 30 to 90 days late] <-->|C14| FRESH[Train on recent data]
  BUD[16 GB machine] <-->|C15| FULL[Full Tier B stack]
  SHAP[SHAP per decision] <-->|C16| L
```

### C1. Kafka retention vs 30-day replay and backfill

*Pull:* B4 backfills 30 days "through the same feature code"; B7 explains "a random decision from yesterday" with input offsets; S5 replays "any range of any topic". Keeping 30 days of `stay.events` in Kafka at `dev` volume is about 48 GB per replica (4 M/day × ~400 B × 30), 144 GB at replication factor 3. That does not fit.

*Resolution:* **Iceberg is the system of record for history; Kafka is the system of record for the recent past.** Every raw event is written to Iceberg exactly once (commits tied to Flink checkpoints) *with its Kafka coordinates (topic, partition, offset) and its `ingest_time`*. Kafka keeps 7 days for decision-path topics and 3 days for `stay.events` at Tier B (size-bounded at Tier A). Backfill reads Iceberg through the same Flink job with an Iceberg source instead of a Kafka source; the timestamps it uses are the *recorded* `ingest_time`, not the replay time. S5 is tested on ranges inside Kafka retention, and the backfill path on ranges outside it.

*Proof:* B4 (backfill parity), S5 (replay without duplicate side effects), B7 (offsets in the explanation record resolve to an Iceberg row even after Kafka retention).

### C2. Right to erasure vs logged feature vectors and immutable history

*Pull:* the DPDP Act 2023 gives a data principal a right to erasure (unverified, from training knowledge; Phase 17 adds the citation). PULSE also promises immutable logs: feature vectors logged at decision time (B4, B7), Iceberg history, Kafka topics, and bit-identical re-scoring.

*Resolution:* **no plaintext personal data ever enters Kafka, Iceberg, feature logs or model inputs.** Producers tokenise at the edge: `member_token` and the contact tokens are HMAC-SHA256 values. Identity lives only in a separate vault table (`pii_vault`) whose rows are encrypted with a per-member data key. Erasure deletes the vault row and destroys that key (crypto-shredding, as AS OF did). The logged features (numbers and tokens) stay, because nothing in them can be linked back to a person without the vault. Contact tokens use one shared HMAC key (ring detection needs equal phones to give equal tokens, see C12); that key never leaves the tokeniser, so a residual token cannot be reversed without both the key and a candidate phone number. Records that insurance regulation requires to be retained are retained in tokenised form (the retention basis is a legal claim, recorded with its period).

*Proof:* a test asserts that no Avro schema field outside the vault has a PII-shaped name or value pattern, and a test erases a member and checks re-scoring still works while the vault lookup fails.

### C3. Exactly once vs decisions within seconds

*Pull:* B2 demands zero lost and zero duplicated decisions under chaos; B1 demands p99 < 1 s. A transactional Flink sink makes output visible only at checkpoint completion (measured p99 1,044 ms at 1 s checkpoints). Two such hops in series cannot meet B1.

*Resolution:* **effectively once.** On the decision path, the two Flink hops use **at-least-once** sinks whose output is a *deterministic* function of their input, so a replay after failure produces byte-identical duplicates. The decision service is the exactly-once boundary: it upserts into Postgres keyed by `(request_id, decision_version)` with the input's Kafka coordinates, then produces decisions and commits its input offsets in **one Kafka transaction** (`send_offsets_to_transaction`). Re-processing an input offset re-emits the *stored* decision (its previous transaction cannot have committed, because the offsets would have committed with it); a duplicate input at a different offset is recognised by `request_id` and emits nothing. Off the decision path (Iceberg, SLA actions, corrections) latency does not matter, so those sinks are exactly-once with checkpoint-tied commits. ADR 0008 has the details.

*Proof:* S1 and S5 under in-process kill-mid-batch tests (Phase 5) and under B2's broker, TaskManager and pod kills (Phase 12).

### C4. Event-time correctness vs decisions within seconds

*Pull:* hospital clocks are skewed by ±5 minutes and outages deliver batches up to 6 hours late. Waiting until every event of a window has arrived (the classic event-time watermark) would hold a decision for minutes or hours.

*Resolution:* **two clocks, as in AS OF, used for different questions.**
- *Event time* (when it happened at the hospital, the producer's possibly-skewed `event_time`) defines **what a window contains**: "admissions in the last 30 days" means event times in `[t − 30 d, t)`.
- *Ingest time* (when Kestrel's log accepted the event, Kafka `LogAppendTime`) defines **what was known when the decision was made**. A decision's features include exactly the events that became visible before the request was ingested: ingested at least a per-topic lag earlier (1 s; 30 s for transactional decisions), ordered by (ingest time + lag, topic rank, partition, offset). The lag means a request almost never waits for its inputs; ADR 0029 has the rule and the watermark mechanism (Phase 4 refinement of the 250 ms bound first written here).
- Windowed *materialised* features (hospital approval rates, B3) use event-time windows with allowed lateness; events later than that go to a side output and produce **correction events**. Corrections fix the feature store; they do **not** rewrite decisions already made (except past-effective policy endorsements on *pending* cases, C7).

*Proof:* B3 (window results after corrections equal batch recomputation) and B4/S4 (logged features equal the offline point-in-time computation using the ingest-time cut). ADR 0029.

### C5. Zero online/offline skew vs timing races

*Pull:* if the decision service read whatever Valkey held at that instant, the online value would depend on how far Flink had got, and no offline computation could reproduce it exactly.

*Resolution:* the decision-time feature vector is computed **inside Flink at a deterministic point in the ingest-time order** (C4) and carried to the decision service in `preauth.enriched`; Valkey serves the same values to other readers (explain API, review UI, Feast). The offline point-in-time join applies the same rule: events with `(ingest_time, topic, partition, offset)` before the request's. Exact features must match exactly; the run reports any "late visibility exceptions" (an input arriving after the watermark passed it), which B4 requires to be zero.

### C6. Zero skew vs approximate sketches

*Pull:* "deviation from peer hospitals" uses t-digest quantiles; sketches are approximate by design.

*Resolution:* exact features must show **zero** skew; sketch features are compared with the exact offline quantile within a **stated tolerance** (absolute rank error ≤ 0.02 at compression 100, documented in the feature definition). Online insertion order is the deterministic ingest order, so the online value itself is reproducible.

### C7. The 55-minute SLA auto-action vs exactly one final decision

*Pull:* a reviewer may approve at 54:59 while the SLA timer acts at 55:00; two reviewers may act on the same case. Each path would emit a "final" decision.

*Resolution:* **one arbiter per case**: the decision store's case row with an optimistic `version`. Reviewer actions, SLA actions and policy corrections all go through the decision service, which applies them with `UPDATE ... WHERE version = expected`. The first wins; the loser is recorded as a conflict (the review API returns HTTP 409). Policy corrections (past-effective endorsements) change only *pending* cases; for already-final decisions they produce an audit advisory, never a second final decision.

*Proof:* S1, the two-reviewers race test and the SLA-vs-reviewer race test (Phase 8).

### C8. SLA auto-approval vs "no ML-only rejects" and human oversight

*Pull:* the plan allows auto-approve at 55 minutes "as a parameter"; governance forbids rejecting on ML alone.

*Resolution:* the ML score can only move a case from APPROVE to PEND. REJECT requires a failed hard rule or a human. At 55 minutes, a pending case with a fraud score *below* the escalation threshold is auto-approved with the flag `SLA_AUTO_APPROVED`; one *above* it escalates to a supervisor queue instead of being auto-approved (default; `config/rules/sla.yaml` switches it). ADR 0028.

### C9. Bit-identical re-scoring vs model and library upgrades

*Pull:* S7 requires re-scoring any past decision bit-identically; models and LightGBM versions change.

*Resolution:* every decision logs the model version **and the SHA-256 of the model bytes** plus the scorer's library versions; scoring uses fixed model bytes and `num_threads=1` (deterministic summation order). Re-scoring loads the logged model bytes from MLflow by hash and runs under the same pinned library versions (`uv.lock`); a library upgrade is a new scorer version recorded in the decision.

### C10. Two regions vs exactly once and idempotency

*Pull:* MirrorMaker 2 does not carry Kafka transactions across clusters, and offsets differ between clusters. After failover, region B might re-decide requests region A already decided.

*Resolution:* **active–passive with a region lease**: only the lease holder emits decisions. Decisions are keyed by `(request_id, decision_version)` in both regions; region B's decision service first loads the replicated decision state, and anything it re-derives for a request that already has a decision is suppressed. RPO is measured in events (requests accepted by A that never reached B). ADR 0027.

*Proof:* S8 and B6 (Phase 14, cut-able).

### C11. Producer-first schema rollout vs BACKWARD_TRANSITIVE

*Pull:* the registry rule is BACKWARD_TRANSITIVE (new readers can read all old data), which protects *consumer-first* upgrades. B5 upgrades the *producer* first, with no consumer restart, so old readers must read new data: that is FORWARD compatibility, which BACKWARD alone does not promise (for example, deleting a field that old readers require without a default is BACKWARD-legal).

*Resolution:* the registry enforces BACKWARD_TRANSITIVE as specified, and the CI contract check additionally requires **FULL_TRANSITIVE** for topics that have live consumers, which in practice means "add or remove only optional fields with defaults". v2 in B5 adds such a field; v3 is a breaking change and fails both checks.

### C12. Tokens only vs ring detection

*Pull:* ring features need to know that two members share a phone or address; tokens hide them.

*Resolution:* deterministic HMAC tokens with a shared key: equal normalised phone numbers give equal tokens, so the ring join works on tokens alone. The key stays in the tokeniser (C2).

### C13. Per-member ordering vs hot hospitals

*Pull:* topics are partitioned by `member_token` (S3: per-member event-time order); hospital-level aggregates then need every partition, and a few very busy hospitals can overload one Flink subtask.

*Resolution:* keep `member_token` as the Kafka key. Hospital aggregates `keyBy` a **salted** hospital key (`hospital_id#salt`, salt count from config, larger for hospitals above a volume threshold) and re-aggregate partial results by `hospital_id`. ADR 0021.

### C14. Labels arrive 30–90 days late vs training on recent data

*Pull:* investigation outcomes arrive weeks after the decision; training on recent requests would treat "no label yet" as "not fraud" (label leakage in reverse: survivorship bias).

*Resolution:* train only on **matured cohorts** (requests older than the label maturity window, 90 days by default) with point-in-time features as of the original decision, and evaluate delayed-label performance separately as labels arrive. Unresolved cases are excluded, not labelled negative. ADR 0026.

### C15. 16 GB vs the full Tier B stack

*Resolution:* explicit limits everywhere and per-stage add-on profiles. ADR 0006.

### C16. SHAP for every decision vs the latency budget

*Pull:* B7 wants the top contributing features for every decision; explanations cost CPU on the latency-critical path.

*Resolution:* LightGBM's native TreeSHAP (`pred_contrib=True`) on a single row of a few hundred small trees is computed synchronously within hop 3's budget (measured in Phase 5). If it exceeds 20 ms p99, the explanation record is completed asynchronously and B7 still reads it from the decision store.

## Decision

Adopt the resolutions above. Where a promise had to give way, it is the one listed second in each heading, and only in the way described.

## Consequences

- The feature job is more complex than "read Valkey at decision time": it orders inputs by ingest time and emits per-request vectors.
- Two kinds of sinks exist (at-least-once with deterministic output, and exactly-once with checkpoint commits); each sink's choice is documented next to it.
- History is only as good as the Iceberg sink: its exactly-once commit and coordinate columns are on the "never cut" path.

## What would change this

A latency budget of several seconds (then exactly-once Flink sinks on the decision path become affordable), a requirement for decisions to be revised by late data (then corrections would flow into decision versions), or a legal opinion that tokenised logs are still erasable personal data (then logs would need per-member encryption, at the cost of the ring features).
