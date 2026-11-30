# Runbook: outbox-backlog (oldest undelivered notification older than 2 min)

See `notification-delivery.md`. This alert fires earlier and on a single stuck row: check the relay is running,
then the hospital endpoint for that `hospital_id`. Rows are never lost; deliveries are idempotent.
