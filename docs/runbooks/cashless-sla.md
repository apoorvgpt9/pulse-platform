# Runbook: cashless-sla (SLO: 99.5 % of final decisions before the SLA deadline)

**Alert:** `SLOBurn-cashless-sla-<window>`. Regulatory: IRDAI circular ¶15(b) (1 h cashless) and ¶16(a) (3 h discharge).

## What it means
Final decisions carry `SLA_BREACHED`: pending cases are not being decided in time by reviewers, supervisors or
the SLA timer.

## Look first
- Review queue: `GET /api/cases` (escalated first). How many are `SUPERVISOR`? How old?
- Is the SLA timer job running (`pulse-sla-timers` in the Flink UI) and producing to `sla.actions`?
- Is the reviewer relay publishing (`review_actions` rows with `published_at IS NULL`)?

## Actions
| Cause | Action |
|---|---|
| SLA timer job down | restart it from its last checkpoint; overdue timers fire at once (ADR 0023) |
| supervisor queue backlog (high-risk cases are never auto-approved) | add supervisors; this is by design, not a bug |
| relay down | restart `pulse review serve` (or `pulse review relay`); actions wait safely in Postgres |
| decision service behind on `reviewer.actions` / `sla.actions` | see `consumer-lag-decision-service` |
