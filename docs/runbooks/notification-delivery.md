# Runbook: notification-delivery (SLO: 99.9 % of hospital notifications within 60 s)

**Alert:** `SLOBurn-notification-delivery-<window>`.

## What it means
Decisions are made but hospitals hear about them late. Patients wait at the admission desk.

## Look first
- `pulse_outbox_oldest_pending_seconds`, outbox rows with `delivered_at IS NULL`.
- Relay logs: HTTP errors from the hospital endpoint.

## Actions
| Cause | Action |
|---|---|
| relay process down | restart it; rows wait in the outbox, nothing is lost (ADR 0013) |
| hospital endpoint slow or failing | the relay retries; redeliveries are absorbed by the Idempotency-Key |
| Postgres contention | several relays may run (`FOR UPDATE SKIP LOCKED`) |
