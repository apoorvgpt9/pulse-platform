# Runbook: decision-availability (SLO: 99.9 % of consumed requests decided)

**Alert:** `SLOBurn-decision-availability-<window>`.

## What it means
The decision service consumes requests from `preauth.enriched` but produces fewer decisions than requests: it is
failing batches, dropping malformed records, or stuck.

## Look first
- Decision service logs: `transaction failed; aborting and rewinding`, deserialisation errors.
- `preauth.enriched.dlq` growth (records the features job could not build).
- `pulse_decisions_total` vs `pulse_requests_consumed_total` per instance.

## Actions
| Cause | Action |
|---|---|
| repeated transaction aborts (timeouts) | reduce `--max-batch`; check Postgres and broker latency |
| a poison record | it is in the DLQ with a reason header; fix the producer or the contract, then replay |
| a model cannot be loaded | the service falls back to the bootstrap model only in `auto` mode; check MLflow and the model store |
| fencing (two instances with one `transactional.id`) | each replica needs its own `--instance` |

Effectively once (ADR 0008) means a restart never duplicates decisions: restarting a stuck instance is safe.
