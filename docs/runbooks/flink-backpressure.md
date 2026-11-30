# Runbook: flink-backpressure (a decision-path task back-pressured > 50 % of the time)

## What it means
A downstream operator (or sink) cannot keep up, so upstream tasks wait. The input-activity clock pauses under
back-pressure, so watermarks do not run ahead (ADR 0029), but latency grows.

## Actions
1. Flink UI -> job -> back pressure tab: find the first *non*-back-pressured task downstream: that is the
   bottleneck.
2. Hot key? Check per-subtask record counts; salt the window key (ADR 0021).
3. Sink slow? Kafka broker latency, Valkey latency.
4. Scale: raise parallelism (Tier B: the Flink autoscaler does this within its bounds).
