# 0009: Apache Flink (Java DataStream) for stream processing

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 0 to 4

## Context

PULSE needs stateful, event-time stream processing in four jobs: the temporal policy join (Phase 3), the feature jobs (Phase 4), SLA timers (Phase 8) and the Iceberg sink (Phase 7). The work needs per-key state with TTL, timers, watermarks with idleness, side outputs, broadcast state, savepoint-based upgrades, exactly-once sinks where latency does not matter, and per-record latency where it does (B1: p99 < 1 s end to end at 10× dev peak). The versions were fixed in ADR 0004 (Flink 2.3.0, connector 5.1.0-2.3, operator 1.16.1).

Measured on this machine in Phase 0 (`docs/_generated/bench/`): a trivial Kafka → Flink → Kafka job at 500 records/s has end-to-end p50 5.6 ms and p99 17.5 ms with an at-least-once sink, and p50 539 ms and p99 1,044 ms with an exactly-once sink and 1 s checkpoints. The transactional sink's output becomes visible only at checkpoint completion.

## Decision

- **Flink 2.3 DataStream API in Java 21** for all four jobs. One jar per job, the same jar at every tier (`flink/jobs/*`, shared code in `flink/common`).
- On the decision path, Flink sinks are **at-least-once with deterministic output** (preauth.validated, preauth.enriched). Off it (corrections, features.updates, Iceberg) they are **exactly-once** (ADR 0001 C3, ADR 0008).
- RocksDB state backend with incremental checkpoints, a TTL on every keyed state, and operator UIDs on every stateful operator. Upgrades go through savepoints; `tests/integration/test_features_upgrade.py` exercises savepoint → new jar → restore.
- The decision-path jobs set a 5 ms network buffer timeout (Flink's default of 100 ms adds up to 100 ms per shuffle at low rates) and a 50 ms watermark interval.

## Alternatives considered

| Option | Why not |
|---|---|
| Spark Structured Streaming | AS OF used Spark. Micro-batches add their trigger interval to every record; the newer real-time mode narrows that gap, but per-key timers, broadcast state and per-record event-time handling are first-class in Flink and not in Spark's streaming API |
| Kafka Streams | Excellent for Kafka-to-Kafka. But it is tied to one library and one JVM per instance, has no equivalent of savepoint-based state migration across topologies, and Iceberg sinks would need a separate system |
| PyFlink | Weaker DataStream support, and Python UDFs add a serialisation hop per record; the team would still need Java for connectors |
| Flink SQL | Used where it fits later (analytics-style queries), but ingest-time visibility rules, correctors and sketches are clearer and testable as DataStream code |

## Consequences

- Java and Python both exist in the code base: Java for Flink, Python for the decision service, ML and tooling. The feature arithmetic exists in both and is kept equal by tests (ADR 0025).
- Flink's test harnesses and MiniCluster give fast unit and integration tests. Phase 4 has 16 JUnit tests, including a MiniCluster pipeline test.
- Two Flink behaviours were found and designed around in Phase 4 (ADR 0022). Sliding-window events are silently dropped from purged windows. A drained job drops the final watermark of a source that idleness has marked idle.

## What would change this

A measured B1 budget miss attributable to Flink's per-hop latency (then scoring inside Flink, ADR 0024), or a managed-service target that does not run Flink.

## Addendum (Phase 13, measured 2026-11-30)

- **Parallelism.** Tier A runs each job at a fixed parallelism on one 4-vCPU machine. The stress ramp holds p99 under 1 s up to 40x the dev peak (4,686 msg/s, p99 705 ms), and the knee is at 60x (7,052 msg/s, p99 1,236 ms); `docs/_generated/stress/stress-knee.json`. At that point every component shares the same four cores, so the limit is the machine, not Flink's parallelism.
- **The autoscaler at Tier B** raised `request-features` vertices from 2 to 4 and 2 to 6 under B2 and B5 load (`docs/_generated/kind/flink-autoscaler-events.json`). Its rescale is a stop-with-savepoint and resubmit, which is a consumer restart: freeze it during a schema rollout (B5 at Tier B, ASSUMPTIONS A-15).
