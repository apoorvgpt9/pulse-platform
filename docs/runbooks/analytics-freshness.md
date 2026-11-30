# Runbook: analytics-freshness (ClickHouse more than 60 s behind on decisions)

## What it means
Dashboards (turnaround, rates, scorecards) show stale numbers. The decision path is not affected.

## Actions
1. `SELECT count() FROM pulse.kafka_errors` in ClickHouse: undecodable messages (schema registry reachable?).
2. ClickHouse server log: Kafka engine consumer errors; `system.kafka_consumers`.
3. Memory: ClickHouse is capped at 1.2 GiB at Tier A; merges can stall under pressure.
4. The Kafka engine resumes from its consumer group; restarting ClickHouse is safe (ReplacingMergeTree absorbs
   redelivered rows, ADR 0016).
