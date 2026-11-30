# Runbook: regional failover and failback (ADR 0027)

**Status: design-level runbook.** B6 (two regions) is a recorded cut at this machine's size (`docs/STATUS.md`); these steps are the procedure the design implies, checked against the manifests, not executed.

## When

Region A is unavailable (brokers unreachable, decision service down) for longer than the lease TTL (20 s), or a planned move of traffic to region B.

## Failover (A → B), unplanned

1. **Confirm** A is really gone, not partitioned from you only: check the lease row. If A still renews it, *do not* fail over (A is alive and deciding).
2. **Wait for the lease to expire** (20 s TTL). Never delete it by hand: the fencing epoch is what stops a recovering A from committing.
3. **Start B's decision service** (scale the StatefulSet from 0 to 2). It acquires the lease with epoch + 1 and resumes from the offsets translated by MirrorMaker 2's checkpoint connector.
4. **Point the hospital gateway at B** (DNS or gateway configuration).
5. **Measure**: RTO = A's last decision → B's first decision; RPO = requests ingested in A but missing in B's `preauth.requested` (the MirrorMaker lag at the failure, in events). Record both.
6. **Re-submission**: requests lost in the RPO window are re-sent by hospitals (their gateways retry unanswered requests); duplicates are absorbed by the `(request_id, decision_version)` key.

## Failback (B → A), planned

1. Bring A's Kafka back; reverse MirrorMaker 2 (B → A) and let A catch up (lag 0 on all decision-path topics).
2. Stop B's decision service at a clean point: scale to 0; its last transaction commits or aborts.
3. Reconcile by key: for every request with final decisions in both regions, the earlier final decision stands and the later is recorded as a duplicate attempt (never published). The database index allows only one.
4. Start A's decision service: it takes the lease (epoch + 1) from the translated offsets.
5. Move the gateway back to A; restore A → B replication.

## Never

- Run both regions' decision services with valid leases at once.
- Reset consumer offsets to "latest" to speed up a failover: requests in between would never be decided.
