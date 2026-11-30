# Phase 4 notes: Flink feature jobs

## What was built
- `config/features/core.yaml`: the single source of truth (ADR 0025). 24 request-time features (member,
  request, admission, hospital, hospital x procedure, city x procedure t-digest median, derived ratios, ring
  tokens), 5 materialised windows (tumbling, sliding, salted tumbling, session), per-topic visibility rules,
  watermarks, correction horizon. Bundled into every job jar (`FeatureSet.bundled`).
- `flink/jobs/features`:
  - `RequestFeaturesJob`: three Kafka sources decoded in the source (per-partition watermarks in the
    *visibility* domain, `IngestWatermarks`), dedupe, routing to seven keyed entity operators
    (`EntityFunction`), assembler -> `preauth.enriched` (at-least-once, deterministic) + Valkey `fv:*`.
  - `WindowFeaturesJob`: per window definition: select/key (salted) -> router -> Flink window operator ->
    corrector -> [salt re-aggregation] -> `features.updates` (exactly-once) + Valkey `fw:*`.
- `src/pulse/features/`: `definitions.py` (same YAML), `offline.py` (point-in-time reference, the Python
  twin of `PitFeatures.java`), `windows.py` (batch recomputation of the windows).
- Tests: JUnit 16 (definitions, watermarks, PIT arithmetic and visibility, corrector, MiniCluster S2);
  pytest unit 5; Tier A `tests/integration/test_features.py` (B3/S2 + vectors vs offline) and
  `test_features_upgrade.py` (savepoint -> new jar -> restore).

## Lessons worth teaching
- **Two clocks, two questions** (ch. 05): event time decides what a window contains; ingest time decides
  what was known. A per-topic *visibility lag* turns "wait until every partition has moved past me" into
  "it already has", so exact point-in-time features cost no waiting.
- **Idle is not the same as caught up** (ch. 05): marking a quiet partition idle lets others proceed, but a
  request needs proof that nothing older is coming. The wall-clock advance for caught-up partitions uses
  Flink's *input-activity* clock, which pauses under backpressure (a slow job is not a quiet partition).
- **Transactions and timestamps disagree for a while** (ch. 04): a transactional record carries its append
  time but is readable only at commit; the 30 s lag for decisions covers that window.
- **Three surprises in Flink's window operator** (ch. 07, all found by tests written first):
  1. a sliding-window event that is late for some of its windows is silently dropped from those windows
     (the late side output only receives events late for all of them): a router in front finds them;
  2. merging (session) windows re-fire without retracting absorbed sessions, and a late event can merge
     a purged session with a live one, so a later session result is not a superset: sessions fire once
     inside Flink and the corrector merges additively, retracting vanished sessions (count 0);
  3. stop-with-savepoint `--drain` does not fire the last windows of a source that idleness has marked
     idle: `RecordWriterOutput.emitWatermark` returns while the output is idle, and the final watermark
     goes through it (checked in the Flink 2.3 bytecode). B3's complete check therefore re-runs the job
     in bounded mode, where the final watermark comes from the data.
- **Watermarks are not in the savepoint** (ch. 07, 08): after a restore the watermark restarts, so very
  late data looks on time and the window operator rebuilds windows it had purged. The router keeps the
  highest watermark in operator state and diverts events for windows purged before the savepoint.
- **No idleness in bounded runs** (ch. 05): reading history as fast as possible starves some partitions
  for seconds; idleness then skips them and turns their records into artificial late data (seen as
  thousands of spurious corrections in the first bounded B3 run).
- **Ordering without trusting channels** (ch. 07): the corrector applies a late event only when its own
  watermark reaches the watermark at which the event was found late; results travel ahead of that
  watermark on their channel, so whatever the interleaving, nothing is applied before its window's result.
- **Clean up a merged thing as a whole, and late** (ch. 07): dropping one part of a merged session at its
  own end time truncated a session that was still live (MiniCluster test); and a corrected session can
  touch one Flink is still growing for days (Tier A test), so published sessions are kept 30 days.
- **A busy machine restarts Flink jobs** (ch. 15): a Gradle build alongside Tier A coincided with a
  TaskManager restart; jobs submitted at that moment failed slot allocation six times before recovering.
  Rule 16 again: never run two heavy things at once.
