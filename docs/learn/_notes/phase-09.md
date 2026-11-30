# Phase 9 notes: real-time analytics and the explain API

## What was built
- ClickHouse 26.8 LTS at Tier A: `infra/local/clickhouse/{config,users}.xml`, `tools/local/clickhouse.sh`,
  process-compose `clickhouse` (on demand; 1.2 GiB cap).
- `src/pulse/analytics/clickhouse.sql`: Kafka engine tables (AvroConfluent via the registry's ccompat API,
  read_committed) -> materialised views -> ReplacingMergeTree tables `pulse.decisions`, `pulse.stay_events`,
  `pulse.hops` (LogAppendTime of each request on each decision-path topic); undecodable messages to
  `pulse.kafka_errors`.
- `src/pulse/analytics/store.py`: turnaround vs SLA by request type, daily rates (approve, pend, reject, fraud
  flag, SLA auto-approvals), hospital scorecards; `charts.py`: decision-path latency, who decides, scorecards.
- `src/pulse/explain/`: `explain(request_id)` assembles the B7 record from what was recorded (decision bytes,
  explanation, review case and actions, hops, trace link) and re-scores it (S7) with a model hash check;
  `pulse explain <id>`; `GET /api/explain/{id}` on the operations API.
- `tests/acceptance/test_b7_explain.py`: B7 plus analytics exactness.
- ADR 0016.

## Lessons worth teaching
- **Let the analytics store consume the log itself** (ch. 14): no connector, its own consumer group and pace;
  at-least-once delivery collapses in ReplacingMergeTree keyed by record identity, so exact counts read FINAL.
- **Keep errors as data** (ch. 14): `kafka_handle_error_mode='stream'` routes bad messages to a table with
  their coordinates instead of stalling the consumer or dropping them.
- **An explanation is a join of recorded facts** (ch. 10): nothing is recomputed from current state except
  the reproduction check, which must agree bit for bit.

## Numbers (docs/_generated/b7/, Tier A, 2 simulated days, 4,362 requests)
- B7: 30 random decisions from day 0, all complete; 26/26 model-scored ones re-score bit for bit; 8 pended (5 with
  review actions, 3 discharge cases still open: their 180-minute SLA was not due).
- Analytics exact: ClickHouse 4,680 decisions = Postgres 4,680; 6,705 stay events = Kafka 6,705; 0 errors.
- Automated path (request ingest to decision): p50 78 ms, p95 125 ms, p99 183 ms. The first run showed p99 12.6 s:
  the decision service was still loading its model and joining its group while the first requests arrived
  (hooks now wait for the group to be ready), and the temporal-policy job flushed network buffers on Flink's
  100 ms default (now 5 ms: the join hop's median fell from 124 ms to 11 ms).
