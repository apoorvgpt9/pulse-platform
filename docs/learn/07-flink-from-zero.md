# 07. Flink from zero: event time, watermarks, windows, state, checkpoints, savepoints

> **In one sentence:** Flink runs your code continuously over unbounded streams, keeps per-key state that survives crashes through checkpoints, and uses *watermarks* to decide when a time window has seen enough of its data to produce a result.

## In one picture

```mermaid
flowchart LR
  S1[(stay.events)] --> SRC[Kafka source<br/>per-partition watermarks]
  SRC --> KB{keyBy hospital_id<br/>+ salt}
  KB --> R[router<br/>finds late events]
  R --> W[window operator<br/>tumbling / sliding / session<br/>state in RocksDB]
  R -. late .-> C
  W --> C[corrector<br/>publishes corrections]
  C --> OUT[(features.updates<br/>exactly once)]
  C --> VK[(Valkey fw:*)]
  CP[(checkpoints<br/>every 5 s)] -. snapshot .- W
```

## The problem

"How much did Apex Hospital interim-bill in the last hour?" sounds like `SELECT sum(amount) ... WHERE event_time >= now() - 1h`. In a stream there is no "table": events arrive one at a time, out of order (hospital clocks are skewed by ±5 minutes), and some arrive hours late (a hospital's link was down and it sends a 6-hour batch). When is the 14:00–15:00 hour "done"? Wait too long and the feature is stale; close too early and late bills are lost. Flink's answer is the watermark, plus explicit rules for what happens to data that comes after it.

## How it works

### Concepts first

- **Event time** is when something happened (set by the hospital). **Processing time** is when Flink sees it. They differ, and only event time gives reproducible answers.
- **Watermark**: a timestamp *W* flowing with the data that says "no more events with event time ≤ *W* are expected". PULSE uses *bounded out-of-orderness*: *W* = highest event time seen − 7 minutes (the ±5-minute skew plus margin).
- **Window**: a slice of event time. **Tumbling** windows (one per hour) do not overlap; **sliding** windows (24 h long, every hour) do; **session** windows close after a gap of inactivity (a hospital stay).
- **Allowed lateness**: how long after the watermark passes a window's end Flink keeps the window to accept late events (each late event re-fires the window with a corrected result). Later than that, events go to a **side output**.
- **Keyed state**: per-key values (counters, lists) that Flink keeps for you, here in RocksDB on local disk.
- **Checkpoint**: a consistent snapshot of all state and source offsets, taken while the job runs. After a crash, Flink restores the last checkpoint and replays the input from its offsets.
- **Savepoint**: a checkpoint you trigger on purpose (for upgrades). A new version of the job starts from it.
- **Idleness**: a source partition with no data holds the watermark back; marking it *idle* after a timeout lets the others advance.

```mermaid
gantt
  title Watermark timeline, a 14.00-15.00 tumbling window, bound 7 min, allowed lateness 15 min
  dateFormat HH:mm
  axisFormat %H:%M
  section events (by event time)
  on time 14.10                  :milestone, e1, 14:10, 0m
  on time 14.52                  :milestone, e2, 14:52, 0m
  late 14.40 (arrives after W 15.00) :milestone, e3, 14:40, 0m
  very late 14.20 (after W 15.15) :milestone, e4, 14:20, 0m
  section watermark
  W reaches 15.00 (events to 15.07 seen) : w1, 15:00, 1m
  W reaches 15.15 (window purged)        : w2, 15:15, 1m
  section results
  first result at W=15.00                : r1, 15:00, 2m
  re-fire with the late event (correction) : r2, 15:08, 2m
  side output -> corrector (purged)       : r3, 15:20, 2m
```

```mermaid
flowchart LR
  subgraph Tumbling["Tumbling 1 h"]
    t1[14-15] --- t2[15-16] --- t3[16-17]
  end
  subgraph Sliding["Sliding 24 h every 1 h"]
    s1["[13:00 yesterday, 13:00)"]
    s2["[14:00 yesterday, 14:00)"]
    s3["[15:00 yesterday, 15:00)"]
  end
  subgraph Session["Session, gap 6 h"]
    g1["admit 09:12 ... last event 17:40"] -.->|6 h silence| g2[closed 23:40]
  end
```

```mermaid
sequenceDiagram
  participant JM as JobManager
  participant Src as Source (Kafka)
  participant Win as Window operator
  participant Sink as Sink
  JM->>Src: trigger checkpoint 42
  Src->>Src: snapshot offsets
  Src->>Win: barrier 42 (after the records before it)
  Note over Win: aligns barriers from all inputs,<br/>snapshots its state (RocksDB, incremental)
  Win->>Sink: barrier 42
  Sink->>Sink: pre-commit (transactional sink)
  Src-->>JM: ack 42
  Win-->>JM: ack 42
  Sink-->>JM: ack 42
  JM->>Sink: checkpoint 42 complete: commit
```

### How it works here

- **Two jobs** in `flink/jobs/features` read one YAML, `config/features/core.yaml` (ADR 0025):
  - `RequestFeaturesJob` computes the 24 features of each request at request time (Chapter 09). It uses the *ingest-time* clock for visibility (ADR 0029).
  - `WindowFeaturesJob` maintains five materialised windows (tumbling, sliding, salted tumbling, session) for dashboards and the online store.
- **Watermarks** come from the Kafka source, per partition: `bound: 7m`, idleness 2 s *only in live mode*. In bounded replays idleness is off, because a starved partition would otherwise turn its records into artificial late data.
- **Allowed lateness 15 minutes**, then the side output. A **router** in front of each window operator finds the events Flink would drop silently (below), and a **corrector** turns them into correction events on `features.updates` (ADR 0022). Corrections are bounded by an 8-hour horizon.
- **Hot keys are salted**: the busiest hospitals' window keys get a salt (0–3), and a second stage merges the salted partial results (ADR 0021).
- **State** is in RocksDB with incremental checkpoints every 5 s at Tier A; sessions are kept 30 days for corrections.

Three surprises in Flink's window operator, all found by tests written first (Phase 4):

1. A sliding-window event that is late for *some* of its windows is silently dropped from those windows; the late side output only receives events late for *all* of them. The router finds them.
2. Session windows re-fire without retracting the sessions they absorbed, and a late event can merge a purged session with a live one. So sessions fire once inside Flink, and the corrector merges additively, retracting vanished sessions.
3. Stop-with-savepoint `--drain` does not fire the last windows of a source that idleness marked idle (the watermark is dropped while the output is idle; checked in the Flink 2.3 bytecode). B3's completeness check therefore re-runs the job in bounded mode.

And one about savepoints: **watermarks are not in the savepoint**. After a restore the watermark starts from scratch, so very late data looks on time and the window operator would rebuild windows it had already purged. The router keeps the highest watermark in operator state and diverts such events to the corrector.

## See it run

B3 (`tests/integration/test_features.py`, `docs/_generated/phase4/b3-windows-vs-batch.json`): every window Flink publishes, after corrections, against a batch recomputation over the same events:

| Window | Kind | Windows (batch = Flink) | Missing | Wrong | Late updates | Corrections |
|---|---|---|---|---|---|---|
| `hospital_requests_1h` | tumbling | 1,701 | 0 | 0 | 0 | 1 |
| `hospital_avg_estimate_proc_24h` | sliding | 27,420 | 0 | 0 | 0 | 0 |
| `hospital_interim_billed_1h` | tumbling, salted | 1,527 | 0 | 0 | 1,318 | 4 |
| `admission_stay_session` | session | 4,649 | 0 | 0 | 14 | 1 |
| `hospital_approval_rate_24h` | sliding | 3,496 | 0 | 0 | 0 | 0 |

Upgrade (`tests/integration/test_features_upgrade.py`, `savepoint-upgrade-restore.json`): v1 of the job ran over 77,257 stay events, stopped with a savepoint, and v2 (one more window) restored from it and ran over the next 77,257. The carried-over windows equal batch over *all* events (1,425 + 3,730 windows, 0 differences), and the new window equals batch from the savepoint on (1,128 windows).

## Why this way

- **ADR 0009**: Flink for stream processing. *Rejected:* Kafka Streams (no event-time session merging with this control, state tied to Kafka topics, Java-only operations); Spark Structured Streaming (micro-batches add latency; weaker per-key timers).
- **ADR 0022**: allowed lateness 15 minutes plus an 8-hour correction horizon. *Rejected:* "wait for everything" (a 6-hour outage batch would hold every window for 6 hours), and "drop late data" (wrong features for hours).
- **ADR 0025**: one YAML for feature definitions, read by Java and Python, so the batch reference cannot drift from the job.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| one Kafka partition goes quiet (live) | idleness marks it idle after 2 s, others advance | watermark lag metric |
| idleness is on in a bounded replay | records of starved partitions become "late": spurious corrections | B3 bounded run (seen once, thousands of corrections; fixed by live-only idleness) |
| an event is later than lateness and the horizon | it is counted and logged, not applied | `correction_horizon_exceeded` metric |
| the job restarts | state from the last checkpoint, input replayed from its offsets; outputs are deterministic | B2 chaos test (Phase 12) |
| a new job version changes state layout | the savepoint does not restore | operator `uid`s are fixed in code; upgrade test |

## Check yourself

1. Why does a watermark make windows *reproducible* when processing time would not?
   <details><summary>Answer</summary>The result of a window depends only on which events have event times inside it and the watermark rule, not on how fast Flink happened to run. Replaying the same events gives the same results.</details>
2. A window has fired; a late event arrives within allowed lateness. What happens downstream?
   <details><summary>Answer</summary>The window re-fires with the corrected value; PULSE's corrector publishes it as a correction on `features.updates`, and the online store is updated.</details>
3. Why is idleness turned off when PULSE replays history?
   <details><summary>Answer</summary>In a fast replay some partitions are starved for seconds; idleness would let the watermark run ahead of them, and their records would then look late.</details>
4. What is the difference between a checkpoint and a savepoint?
   <details><summary>Answer</summary>Both are consistent snapshots. Checkpoints are automatic and for recovery; savepoints are triggered for upgrades and owned by you, so a new job version can start from them.</details>
5. Why does the router store the watermark in operator state?
   <details><summary>Answer</summary>Watermarks are not part of savepoints; after a restore, very late events would look on time and rebuild purged windows. The stored watermark lets the router divert them to the corrector.</details>
