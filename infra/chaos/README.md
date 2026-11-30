# Chaos experiments (PLAN.md §8; chapter 18)

One file per experiment, each with its **hypothesis**, **blast radius**, **abort condition** and **measured
result**. B2 (`tests/kind/test_b2_chaos.py`, `make chaos`) applies the first four under load and reconciles
against the generator's ground truth; the others are designed and not run (see `docs/STATUS.md`, Gaps).

| File | Fault | Status |
|---|---|---|
| `broker-kill.yaml` | kill one Kafka broker pod | run in B2: recovered 17.7 s |
| `taskmanager-kill.yaml` | kill the Flink TaskManager pod | run in B2: recovered 109.4 s |
| `decision-pod-kill.yaml` | kill one decision-service pod | run in B2: recovered 19.4 s |
| `broker-partition.yaml` | cut one broker off from every pod | run in B2 (replaces the 2 s delay): recovered 39.5 s |
| `broker-network-delay.yaml` | 2 s delay into one broker | **cannot run here** (no netem in this kernel) |
| `valkey-primary-loss.yaml` | kill the online store | designed only |
| `jobmanager-restart.yaml` | kill the JobManager | designed only |
| `broker-disk-fill.md` | fill a broker's disk | designed only (unsafe on local-path volumes) |
