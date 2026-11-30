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

## Numbers (from docs/_generated/b4/b4-online-offline.json)
Filled in from the 30-day run below.
