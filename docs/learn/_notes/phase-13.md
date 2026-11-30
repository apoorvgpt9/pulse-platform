# Phase 13 notes: performance and capacity

## What was built
- `tests/acceptance/test_b1_load.py`: B1 at Tier A. The `dev` world (2,000,000 members, 942,437 policy
  versions + 1,999,965 member versions, seeded in 29 s and snapshotted by Debezium), a live generator window at
  10x the busiest hour held flat for 10 minutes, the whole decision path (temporal join, request features, window
  features, decision service) with tracing to Tempo. Latency = broker timestamp of the request on
  `preauth.requested` to broker timestamp of its decision on `decisions`; the first 60 s are a reported ramp.
- `src/pulse/replay/live.py`: live windows for load tests, with the policy seed of that exact world streamed to
  Parquet and Postgres in batches (2.9 million rows do not fit as dicts).

## Numbers (docs/_generated/b1/b1-latency.json; charts b1-*.png)
- Load: 1,161.5 msg/s over 600 s (690,070 stay events, 7,303 request messages incl. retries), generator behind
  schedule p99 33 ms; 7,123 requests, all decided.
- Latency after the ramp (6,404 requests): p50 82 ms, p90 122, p95 136, **p99 174 ms**, p99.9 270, max 412.
  Budget p99 < 1,000 ms (ASSUMPTIONS.md): PASS with 5.7x headroom.
- Per hop from 300 traces (p50 / p95 / p99 ms): temporal join 8.2 / 14.0 / 32.2; request features 14.3 / 21.4 /
  48.8; decide (incl. Postgres + Kafka transaction) 55.0 / 115.4 / 152.6.

## Lessons worth teaching
- **Flink's 100 ms buffer timeout is a latency floor** (ch. 19): the join hop's median was 110-139 ms until the
  job flushed network buffers every 5 ms (now 8 ms at 10x peak).
- **Measure start-up separately** (ch. 19): requests sent while the decision service was loading its model and
  joining its group took 14 s; tests now wait for the group to be ready, and B1 also reports a ramp.
- **The decision hop dominates** (ch. 19): one Postgres transaction plus one Kafka transaction per batch is the
  price of effectively-once (ADR 0008); it is still 55 ms at the median.
