# Runbook: decision-latency (SLO: 99 % of automated decisions within 1 s)

**Alert:** `SLOBurn-decision-latency-<window>`. **Severity:** page (1 h / 6 h burns), ticket (1 d / 3 d).

## What it means
The share of automated decisions (decision version 0) made more than 1 s after their request reached Kafka is
eating the 1 % error budget faster than the objective allows. Hospitals wait longer for cashless approvals.

## Look first
- Grafana "PULSE decision path": p50/p99 latency, per-hop breakdown (temporal join, features, decide).
- One slow request's trace: `pulse explain <request_id>` gives `trace_link` and per-hop instants.
- `pulse_consumer_lag_seconds` for `flink-temporal-*`, `flink-rf-*` and `decision-service*` groups.

## Likely causes, and what to do
| Cause | Signal | Action |
|---|---|---|
| CPU saturation (Tier A: anything heavy alongside, ADR 0029) | load average above cores, every hop slower | stop the extra workload; at Tier B check node pressure, scale the TaskManager |
| Flink back-pressure on the features job | `flink-backpressure` alert, hop "request features" dominates | look for a hot key (salting, ADR 0021); raise parallelism |
| decision service behind | its lag grows; hop "rules + model" dominates | KEDA scales on lag (Tier B); check Postgres latency and `transaction failed` warnings |
| broker or network delay | all hops slower, broker request latency high | check broker health; B2 chaos results show expected recovery |

## Afterwards
Record the incident in the B1 / capacity notes if the cause was load; the knee is in `docs/learn/19-performance-and-capacity.md`.
