# Two-region failover (B6): validated design, not executed

B6 is a recorded cut at this machine's size (`docs/STATUS.md`, cut #3 of PLAN.md §12): a second Kafka cluster
plus MirrorMaker 2 need about 2 GiB more than Tier B's budget (ADR 0006). What is kept, as PLAN.md asks:

- the design: ADR 0027 (active–passive with a fenced regional lease, MirrorMaker 2 with offset translation,
  idempotency keys across regions);
- the runbook: `docs/runbooks/regional-failover.md`;
- these manifests, **validated** by the Kubernetes API server against the installed Strimzi 1.3.1 CRDs
  (`kubectl apply --dry-run=server`, output in `docs/_generated/dr/validate.txt`): region B's Kafka
  (namespace `pulse-b`), its node pool, the MirrorMaker 2 (A → B, source + checkpoint connectors, identity
  replication policy so that topic names stay the same in B), and the lease table.

```bash
tools/kind/dr-validate.sh
```
