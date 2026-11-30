# Runbook: consumer-lag-decision-service (decision service more than 30 s behind)

## What it means
Records on `preauth.enriched` (or `reviewer.actions`, `sla.actions`) wait more than 30 s before the decision
service reads them. Latency SLOs will burn next.

## Actions
1. Check the instances are alive and assigned partitions (static membership: a restarted instance takes its
   partitions back at once).
2. Tier B: KEDA scales the deployment on this lag; check the ScaledObject and the HPA events.
3. Look for slow batches: Postgres latency, model scoring time (spans `decide` in Tempo).
4. Never "skip ahead" by resetting offsets: that would leave requests undecided. Scale or fix instead.
