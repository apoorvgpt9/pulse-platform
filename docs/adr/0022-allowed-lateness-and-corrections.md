# 0022: Allowed lateness and the correction policy

- **Status:** accepted (implemented in Phase 4)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 4

## Context

B3: events arrive out of order (±5 min clock skew, 2 % reordered by up to 2 min), late, and later still (a hospital outage delivers its events in one batch up to 6 h late). Every materialised window feature must, after corrections, equal a batch recomputation over the same events, and events beyond the allowed lateness must go to a side output and produce correction events.

Three facts about Flink's window operator shaped the design. Each was found by writing the test first.

1. With allowed lateness, a **sliding** window event whose windows are partly purged is added to the open windows and *silently dropped* from the purged ones. Flink sends an event to the late side output only when *all* its windows are late, so the purged windows would never see it.
2. A **session** window that re-fires after an allowed-late merge emits the merged session but never retracts the sessions it absorbed.
3. A late event can merge a session that Flink has already purged with one it still holds. The new result then lacks the purged session's events, so a later session result is not a superset of an earlier one. The MiniCluster test failed on exactly this before the design below.
4. **Watermarks are not checkpointed.** After a restore the watermark starts again from nothing, so the window operator accepts very late events as on time, and it rebuilds windows it had already purged with only the new events in them. The savepoint → upgrade → restore test found this.
5. A session extended by corrections can touch a session Flink is still growing (a long stay that keeps producing events). The two merge only in the corrector, and only when the growing one finally fires, possibly days later.

## Decision

- **Event-time watermarks** per Kafka partition: bounded out-of-orderness of 7 min (skew plus reorder hold-back), idle after 2 s. All values come from `config/features/core.yaml`.
- **Allowed lateness 15 min** for tumbling and sliding windows: Flink re-fires a window for each event that arrives within it. **Session windows fire exactly once** inside Flink (lateness 0), and the corrector applies every later event itself.
- A **router** (a small custom operator chained in front of each window operator, so it sees the same watermarks) stamps every event with the watermark at arrival. For tumbling and sliding windows it sends events that are too late for one or more of their windows to the late side output, listing exactly those windows (fact 1). Session windows use Flink's own `sideOutputLateData`. The router keeps the highest watermark it has seen in union operator state. After a restore it treats windows purged before the savepoint as still purged, and diverts their events, whole, to the corrector (fact 4). Diversion is always safe, because the corrector's merge is additive.
- A **corrector** per window feature receives both the window results and the too-late events, and publishes the merge of two layers: Flink's results plus the late events. For sessions, the merge re-runs Flink's session merging over the operator's sessions and each late event's `[t, t + gap)`. Every change is published with the next revision. Vanished sessions are **retracted** (count 0). Readers take the latest revision per `(feature_key, window_start, window_end)` and drop count 0.
- Ordering is guaranteed without trusting channel order: a late event is applied only when the corrector's watermark reaches the watermark at which it was found late. By then every result Flink emitted before it has arrived, because results travel ahead of that watermark on their channel.
- `is_correction = true` marks a change caused by an event beyond the allowed lateness. Changes within it are ordinary late updates.
- **Correction horizon 8 h** (longest outage 6 h, plus lateness): late events older than that, relative to their window, are counted (`lateBeyondHorizon`) and dropped. Tumbling and sliding windows are forgotten 8 h after they end. Published sessions are kept 30 days longer (`session_retention`) and only as a whole (fact 5): they are small, and a growing session can merge with them whenever it fires.
- **Idleness only in live mode.** A bounded run (replay, backfill) must not mark partitions idle. A partition the reader has not reached yet would be skipped, the watermark would jump ahead by hours of event time, and its records would become artificial late data (the bounded B3 run showed this before the fix).
- Corrections fix the feature store (`features.updates`, Valkey). They do not rewrite decisions already made (ADR 0001 C4).

## Alternatives considered

| Option | Why not |
|---|---|
| Drop events beyond the lateness | Fails B3 by construction |
| Set the window operator's lateness to the full 8 h horizon | Re-fires on every late event (fine), but keeps 8 h of every sliding window's panes in state, and still has facts 1 to 3 |
| Pane-based sliding windows (tumbling panes + re-aggregation) | Avoids fact 1 too, but multiplies output (24 window updates per pane change) and still needs a corrector for fully late events |
| Hand-written windowing in a process function | Fewer surprises, but loses the teaching value of Flink's assigners, triggers and side outputs, which the plan asks for |

## Consequences

- `WindowPipelineMiniClusterTest` (JUnit, MiniCluster, parallelism 2, three seeds) checks every window kind: after corrections, the latest revision of every window equals a batch recomputation, and the late path is exercised for each kind. `RouterTest` covers the split and the restore diversion. `tests/integration/test_features.py` checks the same at Tier A on the generator's data (`docs/_generated/phase4/b3-windows-vs-batch.json`), and `test_features_upgrade.py` across a savepoint and a new jar.
- After a restore, an event diverted for a sliding window that is still open can make that window appear early with a partial value. The window's final revision is exact.
- Downstream readers must understand revisions and retractions (count 0). The schema doc of `features.updates` says so.
- The corrector holds the latest value of every window for 8 h. That is bounded but not free; Phase 13 measures it.

## What would change this

An outage longer than 6 h in the rate profiles (raise the horizon), or Flink gaining retractions for merging windows.
