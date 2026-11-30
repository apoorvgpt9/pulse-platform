# Phase 5 notes: the decision service, effectively once

## What was built
- `config/rules/core.yaml`: synthetic hard rules (coverage, network, three waiting periods, sum insured,
  room cap, sub-limits) and the product catalog, mirrored from the generator (contract-tested), so rule
  outcomes equal the generator's ground truth for every request (`tests/unit/decision/test_rules.py`).
- `src/pulse/ml/bootstrap.py` + `config/models/fraud.yaml`: a deterministic LightGBM bootstrap model trained
  on offline point-in-time features of a generated 14-day dataset (holdout ROC AUC 0.84, PR AUC 0.52 at a
  3.5 % fraud rate); retraining gives the same bytes (same SHA-256). File-based model store until Phase 6.
- `src/pulse/decision/`: rules, scorer (one thread, exact TreeSHAP top 5), Postgres store
  (`infra/local/postgres/pulse.sql`), and the service: one Postgres transaction + one Kafka transaction per
  batch, re-emission of stored decisions, duplicate skipping, the `published` flag and its reconciliation.
- `src/pulse/outbox/`: the relay (FOR UPDATE SKIP LOCKED, Idempotency-Key) and the hospital notifier simulator.
- `pulse decide init-db|run`, `pulse outbox relay|notifier`, `pulse ml bootstrap`.

## Lessons worth teaching
- **Where "exactly once" really lives** (ch. 08): Kafka transactions make produce-and-commit atomic, but
  Postgres and HTTP cannot join them. The design makes every other hop idempotent and lets one place (the
  decision service) be transactional; the crash tests show each window: after the Postgres commit (stored
  decisions re-emitted byte for byte), after producing (the open transaction is fenced and aborted), after
  the Kafka commit (only a flag to repair).
- **Re-processing vs replaying** (ch. 08): re-reading an uncommitted batch must re-emit; re-reading a
  committed one on purpose must not. The difference is recorded in the database (`published`), and a crash
  between the Kafka commit and that flag is repaired from the committed offsets on start-up.
- **Let the database enforce the invariant** (ch. 08): a partial unique index allows one final decision per
  request; code bugs cannot violate S1 silently.
- **Fencing a dead producer** (ch. 04): a new producer with the same `transactional.id` aborts the dead one's
  open transaction in `init_transactions`; without it, read_committed readers would stall until the
  transaction timed out (10 s).
- **Static membership for fast restarts** (ch. 04): a killed consumer stays in its group until the session
  times out, so a restarted instance first sat idle; `group.instance.id` lets it take over its partitions
  immediately.
- **A garbage-collected AdminClient never answers** (ch. 15): `_admin().delete_consumer_groups(...)` on a
  temporary client hung the test; keep a reference while waiting on the futures.
- **Determinism is a property you test** (ch. 10): same training data + seed + one thread -> same model
  bytes; same bytes + same vector -> same score, bit for bit (S7).
