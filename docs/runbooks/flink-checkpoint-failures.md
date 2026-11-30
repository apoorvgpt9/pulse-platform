# Runbook: flink-checkpoint-failures (more than 2 failed checkpoints in 10 min)

## What it means
Exactly-once sinks (window features, policy corrections, SLA actions, Iceberg) commit only on completed
checkpoints. While checkpoints fail, those outputs stop advancing, and recovery would replay more input.

## Actions
1. Flink UI -> checkpoints: failure reason (timeout, declined, I/O).
2. Timeouts under back-pressure: see `flink-backpressure`; consider unaligned checkpoints.
3. Storage errors (checkpoint directory full or unreachable): free space / fix the store.
4. Kafka transaction errors (`transaction.timeout.ms` exceeded): the sink's transactions must outlive the
   checkpoint interval plus recovery; check broker `transaction.max.timeout.ms`.
