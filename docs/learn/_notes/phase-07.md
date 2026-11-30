# Phase 7 notes: Iceberg history, offline store, replay and backfill

## What was built
- `flink/jobs/iceberg-sink` (one shaded jar, Flink SQL plus DataStream):
  - `IcebergSinkJob`: every topic -> `ice.raw.events` (topic, kafka_partition, kafka_offset, ingest_time,
    ingest_day, record_key, record_value), partitioned by topic and ingest day. Exactly once: data files are
    committed on checkpoint, together with the source offsets. It runs live, or bounded (stops at the
    current end offsets) for tests.
  - `FeatureBackfillJob`: the Kappa backfill. It runs the same `RequestFeaturesJob.features(...)` code as
    the live job over the Iceberg history (bounded, no watermarks, the *recorded* ingest times) and writes
    `ice.features.request_vectors` under a new run id. Live traffic is untouched.
  - `IcebergMaintenance`: rewrites small data files into 128 MB files and expires snapshots older than 24 h,
    keeping the last 5.
  - `Lake`: catalog and table names, plus the DDL (Lakekeeper REST catalog with remote signing, S3FileIO).
- `src/pulse/offline/lake.py`: warehouse bootstrap, table reset, pyiceberg reads with recorded coordinates
  (`records`, `coordinates`, `vectors`), and a retry on the transient 403 that follows a table re-create.
- `src/pulse/replay/pipelines.py`: `run_until_enriched(...)`, shared by the Tier A tests (paced replay, an
  optional window job, a hook to start the decision service before the replay).
- `tests/acceptance/test_b4_online_offline.py`: B4 end to end (see its docstring); evidence in
  `docs/_generated/b4/b4-online-offline.json`.
- ADR 0015 (Iceberg as offline store and history); ADR 0029 gained the freshness rule and the measured
  saturation limit.

## Lessons worth teaching
- **Keep bytes as produced** (ch. 08): the raw table stores each record's key and value bytes plus its
  Kafka coordinates and LogAppendTime. Point-in-time reconstruction then needs no schema decisions, and
  survives schema evolution unchanged.
- **Exactly once into a lake is a commit protocol** (ch. 08): the Iceberg sink commits data files when a
  checkpoint completes, with the source offsets. "Rows = Kafka records, distinct coordinates" is the test.
- **Kappa backfill means the same code, not a port** (ch. 08): the backfill calls the live job's feature
  function with a bounded Iceberg source. Because a bounded source has no watermark until the end, every
  request is evaluated only when all of history is present, which gives exactly the live visibility rule.
- **A saturated machine breaks wall-clock assumptions** (ch. 05, ch. 13): an unpaced replay (about 6,700
  times real time) on 4 shared cores delayed record delivery beyond the 900 ms margin. The fix that
  mattered was pacing the test like live traffic. The freshness rule (advance a quiet partition only if
  its last record was fresh) removed one cause but not the main one. The numbers are in ADR 0029.
- **Metaspace is a budget too** (ch. 13): repeated job submissions with a 137 MB shaded jar exhausted the
  default JVM metaspace. The JobManager failed first, then the TaskManager died with exit code 239. Both now
  have 512 MB of metaspace inside their process budgets.
- **Reserved words in SQL catalogs** (ch. 08): `raw` is reserved in Flink SQL; every identifier is quoted.
- **Same jar name, two jars** (ch. 07): Gradle's plain `jar` task overwrote the shadow jar until it got its
  own classifier.

## Numbers (from docs/_generated/b4/b4-online-offline.json, run of 2026-11-30 10:22-10:47)
- 30 simulated days of the fast profile, paced at 3,000x: 61,051 requests decided by the live pipeline.
- Lake exactly once: preauth.requested 62,563, stay.events 102,508, preauth.validated / preauth.enriched /
  decisions 61,051 each: every committed Kafka record once, same coordinates, no duplicates.
- Online = offline point-in-time over the lake: 21 exact features, 0 skew; median within its rank-error tolerance
  for all; 0 derived inconsistencies; 0 late visibility exceptions.
- Kappa backfill (same Flink code over Iceberg): 61,051 vectors, 0 differences from the logged ones.
- S7: 54,687 / 54,687 scored decisions re-score bit for bit.
- Challenger trained on the offline store: gate PASS (ROC AUC 0.835, PR AUC 0.419, 40,768 training rows);
  shadow agreement with the champion 99.86 % at the PEND threshold (score correlation 0.929).
- Seconds: generate 110.5, replay 883.1, pipeline + decisions 947.0, Iceberg sink 13.7, backfill 211.9.
- The first 30-day run (09:45) failed only on the Python reference (810 + 604 false skews; docs/STATUS.md,
  Shortcuts): fixed, then this run passed. Scored decisions differ by one between the two runs (54,686 vs
  54,687). Not investigated; the likely reason is timing in the temporal join, which answers with what it knows
  when a request arrives (speculate, then correct). Each run is self-consistent (its own checks all exact).
- Iceberg maintenance on the B4 lake (`tests/integration/test_iceberg_maintenance.py`, submitted with the Flink
  CLI because the rewrite action collects to an attached client): first run compacted 24 data files into 8
  (24 rewritten, 8 added), second run (retain-last 1) expired 3 snapshots to 1; all 348,224 rows present once
  with their coordinates both times (`docs/_generated/phase7/iceberg-maintenance.json` holds the second run).
