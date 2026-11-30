# 13. Streaming lakehouse, replay and backfill (Kappa vs Lambda)

> **In one sentence:** every record of every topic lands in an Iceberg table exactly once, with its Kafka coordinates and broker timestamp, so history can be replayed through the *same* streaming code that runs live; there is no separate batch implementation to drift from it.

## In one picture

```mermaid
flowchart LR
  subgraph Kafka["Kafka (7 days)"]
    T[(all topics)]
  end
  T --> S["Flink IcebergSinkJob<br/>exactly once (commit on checkpoint)"]
  S --> RAW[("ice.raw.events<br/>topic, partition, offset,<br/>ingest_time, key, value bytes")]
  RAW --> BF["FeatureBackfillJob<br/>= RequestFeaturesJob.features(...)<br/>bounded, recorded ingest times"]
  BF --> VEC[("ice.features.request_vectors<br/>new feature version")]
  RAW --> PY["pyiceberg reader<br/>(offline PIT reference, training)"]
  RAW --> M["IcebergMaintenance<br/>compaction, snapshot expiry"]
```

## The problem

The fraud team wants a new feature, "admissions in the last 30 days at hospitals of the same city". To train on it they need its value for every past request, computed exactly as the live system would have computed it. In a **Lambda** architecture a batch job (Spark over a warehouse) recomputes history while the stream job computes live, so there are two implementations of one definition, and they will disagree on the edges: late events, duplicates, what was "known" at the time. Kafka keeps only 7 days, so history needs another home anyway.

## How it works

### Concepts first

- **Lakehouse table format**: Apache Iceberg stores a table as data files on object storage plus metadata (snapshots, manifests). A commit is an atomic swap of the metadata pointer in the **catalog** (here Lakekeeper, a REST catalog), so readers see a whole commit or none of it.
- **Exactly-once into Iceberg**: the Flink sink writes data files continuously and commits them when a checkpoint completes, together with the Kafka offsets in Flink's state. A failure restarts from the last checkpoint: files from the uncommitted epoch are never referenced, and the records are re-read.
- **Kappa architecture**: one code path. Reprocessing history means replaying the stored log through the streaming job. **Lambda**: a batch path plus a speed path, reconciled.
- **Time travel and maintenance**: every commit is a snapshot you can read; compaction rewrites many small streaming files into large ones; expiry removes old snapshots.

### How it works here

- **One raw table for everything** (`ice.raw.events`, ADR 0015): the record's bytes as produced (Confluent-framed Avro), its topic, partition, offset, broker timestamp and the ingest day (partitioning). Nothing is parsed on the way in, so schema evolution does not touch the lake, and reading a row back gives exactly what a consumer saw.
- **The backfill is the live code** (`flink/jobs/iceberg-sink/.../FeatureBackfillJob.java`): it calls `RequestFeaturesJob.features(validated, stays, decisions, fs, backfill=true)` with an Iceberg source instead of Kafka and the *recorded* ingest times. A bounded source emits no watermark until the end, so every request is evaluated only when all of history is present, which is exactly the visibility rule (Chapter 09) applied with full knowledge. Duplicated requests resolve to the lowest partition and offset, as live.
- **New feature versions go to a new table** (`ice.features.request_vectors`, keyed by feature-set version and run). Live traffic is never touched.
- **Readers**: pyiceberg with string row filters and a retry for the transient 403 that follows a table re-create (`src/pulse/offline/lake.py`); records are decoded with the same registry serde as Kafka consumers.

```mermaid
sequenceDiagram
  participant K as Kafka
  participant F as IcebergSinkJob
  participant FS as S3 (RustFS)
  participant C as Lakekeeper catalog
  K->>F: records (offsets o..o+n)
  F->>FS: write data files (not yet visible)
  Note over F: checkpoint barrier n
  F->>F: snapshot offsets + pending files in state
  F->>C: commit snapshot (atomic metadata swap)
  C-->>F: committed
  Note over F,C: crash before commit: files are orphans, offsets restart at o
```

```mermaid
flowchart TB
  subgraph Lambda
    LB[batch job: Spark SQL] --> L1[(training features)]
    LS[stream job: Flink] --> L2[(online features)]
    L1 -.drift.- L2
  end
  subgraph Kappa["Kappa (PULSE)"]
    K1[same Flink code] -->|live, from Kafka| K2[(online + logged vectors)]
    K1 -->|replay, from Iceberg| K3[(backfilled vectors)]
    K2 ===|"B4: 0 differences"| K3
  end
```

## See it run

B4 (`tests/acceptance/test_b4_online_offline.py`, `docs/_generated/b4/b4-online-offline.json`): 30 simulated days of the `fast` profile through the live pipeline, paced at 3,000× (30 days in about 15 minutes).

| Check | Result |
|---|---|
| lake = Kafka, per topic (rows, distinct coordinates) | `preauth.requested` 62,563; `stay.events` 102,508; `preauth.validated`, `preauth.enriched`, `decisions` 61,051 each; all exact, no duplicates |
| Kappa backfill vs logged vectors | 61,051 vectors, **0 differences** (212 s) |
| offline PIT reference over the lake vs logged | 21 exact features: **0 skew**; median within tolerance; 0 late visibility exceptions |
| S7 re-scoring from logged vectors | 54,687 / 54,687 bit-identical |
| challenger trained on lake features | gate PASS, ROC AUC 0.835; 99.86 % agreement with the champion in shadow |

Two lessons from getting there:

- **An unpaced replay saturates the machine.** Replaying 2 days as fast as possible (about 6,700× real time) on 4 shared cores delayed record delivery enough to break the wall-clock watermark assumption: thousands of late inputs, and `hospital_requests_24h` wrong in 1,587 of 4,266 vectors. Paced like live traffic, the same data gave zero. B4 is about live behaviour, so it paces (ADR 0029 records the numbers).
- **The reference can be the bug.** The first 30-day run reported 810 skewed vectors; the backfill had 0. The Python reference pruned inputs by ingest time, which a compressed replay with future-dated simulated events breaks. It now prunes by event time, with a property test against brute force.

## Why this way

- **ADR 0015**: Iceberg on S3 as the offline store and history; **ADR 0003**: Lakekeeper REST catalog. *Rejected:* long Kafka retention as history (no query engine, about 48 GB per replica for 30 days of stay events); typed columns per topic (better for ad-hoc SQL, but every schema change touches the lake); Delta or Hudi (comparable, smaller REST-catalog ecosystem).
- *Rejected: a Spark backfill (Lambda).* It would re-implement 24 feature definitions and the visibility rule, and B4 would compare two codes instead of proving one.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| the Iceberg sink is down longer than Kafka retention | history has a gap | sink consumer-lag alert (Chapter 15) |
| a commit fails mid-checkpoint | data files are orphaned, offsets not advanced; the next checkpoint retries | Flink checkpoint-failure alert; B4's exactly-once check |
| streaming commits pile up small files | reads slow down | `IcebergMaintenance` compaction (128 MB target), snapshot expiry (24 h, keep 5) |
| a reader lacks the schema registry | `record_value` cannot be decoded | schemas are kept forever (BACKWARD_TRANSITIVE) |

## Check yourself

1. Why does a bounded Iceberg source make the backfill point-in-time correct without watermarks?
   <details><summary>Answer</summary>A bounded source emits its final watermark only at the end of input, so each request is evaluated with all its inputs present; the visibility rule then selects exactly the inputs that were visible to it, using the recorded ingest times.</details>
2. What makes the Iceberg sink exactly once rather than at least once?
   <details><summary>Answer</summary>Data files become part of the table only in a catalog commit tied to a completed checkpoint, which also holds the Kafka offsets. A replay after failure starts from those offsets and the uncommitted files are never referenced.</details>
3. Why store raw bytes instead of typed columns?
   <details><summary>Answer</summary>Exact reconstruction (what a consumer saw), and schema evolution never needs a lake migration; typed views can be derived later.</details>
4. What does Kappa cost?
   <details><summary>Answer</summary>Replays need the streaming engine and enough history in a replayable store, and must be paced or bounded correctly; in exchange there is one implementation of every definition.</details>
