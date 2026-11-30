# Phase 0 notes: scaffold, probes, compatibility matrix, budgets

Raw material for the learning chapters (Phase 17). Everything here happened in this build.

## What was done
- Probed the machine (`tools/probe_env.sh`): 4 vCPU, 15.7 GiB, no swap, cgroup v1, `CAP_SYS_RESOURCE` dropped, Docker not running, TLS-intercepting proxy.
- Built the compatibility matrix from registries and release metadata: Flink 2.3.0 / connector 5.1.0-2.3 / Iceberg 1.12.0 / operator 1.16.1 / Strimzi 1.3.1 / Kafka 4.3.2.
- Pinned every binary by SHA-256 (`tools.lock.json`), verified against upstream checksums where published.
- Ran 7 spikes (all pass) and 4 micro-benchmarks; checked 34 images exist.
- Wrote the B1 budget and the resource budget before building (rules 16, 18).

## Lessons worth teaching (chapter cross-references)
- **Exactly-once has a latency price** (ch. 08, 19): a transactional Flink sink makes output visible only at checkpoints, p99 1,044 ms with 1 s checkpoints vs 17.5 ms at-least-once.
- **Measure the measurement** (ch. 19): the first latency benchmark reported 105 ms p50; the consumer loop's batching (`consume(1000, timeout=0.2)`) caused it.
- **Classloading** (ch. 07): Flink loads `org.apache.hadoop.*` parent-first, so the Hadoop client must live in `lib/`.
- **Config overrides replace, they do not merge** (ch. 07): overriding `env.java.opts.all` dropped Flink's JDK module opens and broke Kryo serialisation of Iceberg commit messages; the job looped through 250 failed checkpoints without a clear top-level error.
- **Port 9000 is everyone's default** (ch. 16): Quarkus management, Lakekeeper metrics and S3 all wanted it.
- **Ambient credentials leak** (ch. 17): Polaris picked up placeholder `AWS_*` variables and tried real AWS.
- **Containers inside sandboxes** (ch. 16): kind needed `failCgroupV1: false` and `restrict_oom_score_adj` on this host.
- **API semantics differ between "compatible" products** (ch. 05): Apicurio's `/versions/latest` checks one version, Karapace's checks all; Karapace lacks `/versions`.

## Decisions (ADRs)
0002 Apicurio · 0003 Lakekeeper · 0004 version matrix · 0005 Tier B image supply + kind on cgroup v1 · 0006 resource budget.
