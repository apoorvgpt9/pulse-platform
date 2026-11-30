# 0006: Resource budget: explicit limits everywhere, and per-stage Tier B profiles

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 0 (PLAN.md rule 16)

## Context

Memory, not CPU, is the binding constraint: 15.7 GiB, no swap, and the previous build was killed for running two JVMs at once. Phase 0 measured idle RSS for every Tier A process and the kind node overhead. Adding up everything PLAN.md §3 lists for Tier B gives about 18 GiB of limits, which cannot fit.

## Decision

1. Every process (Tier A) and pod (Tier B) has an explicit memory request and limit, from the table in [ASSUMPTIONS.md](../ASSUMPTIONS.md#2-the-resource-budget-rule-16).
2. Tier A and Tier B never run at the same time; builds never run during load tests; load targets refuse to start with less than 3 GiB available.
3. Tier B has a **core** (Kafka, Flink, registry, Valkey, Postgres, Lakekeeper, RustFS, PULSE services, Argo CD, Gitea, cert-manager, KEDA, Prometheus, Grafana) and **add-ons** (`chaos`, `analytics`, `ml`, `tracing`, `cdc`, `dr`) that each demo stage turns on through Argo CD values.

## Alternatives considered

| Option | Why not |
|---|---|
| Run everything at once with small limits | Too-small JVM heaps fail under load (GC death spirals), which would make B1/B2 results meaningless |
| Fewer Kafka brokers | B2 kills a broker; with fewer than 3, `min.insync.replicas=2` cannot hold |
| Skip Tier B | Loses B1/B2/B5 at Tier B and the "genuinely distributed" goal |

## Consequences

- Demo stages declare which add-ons they need; `make demo` switches profiles between stages.
- Some cross-cutting views (e.g. traces during the chaos stage) need the `tracing` add-on on top of `chaos`; the stage profiles in Phase 16 must fit the measured budget.

## What would change this

More RAM (then a single all-in profile), or measurements in Phase 11 showing the core is smaller than budgeted.

## Addendum (Phases 11 to 13, measured 2026-11-30)

- **Tier B as run:** about 11.4 GiB of the machine's 16 GiB used with the core platform plus Chaos Mesh and the KEDA experiment (`free -m` during B2). Tier A and Tier B were never run together.
- **Kafka Connect: 768 MiB, not 512 MiB.** It was OOM-killed at 512 MiB while Debezium streamed a 147k-row policy seed (ASSUMPTIONS A-20).
- **Disk is a budget too.** The session's disk allowance ran out twice: Docker build cache and unused images (about 10 GB) the first time, and the second time `policy.changes` holding about 3.3 GB per broker. That topic is compacted forever, and each test run loads a fresh seed with new keys. Measures: prune build caches after image builds, and rebuild the test cluster between long test sessions (`make cluster-down cluster-up`).
- **B6 stays cut:** a second Kafka cluster plus MirrorMaker 2 does not fit next to the measured 11.4 GiB (STATUS, Cuts).
