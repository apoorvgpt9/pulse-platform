# Phase 10 notes: observability and SLOs

## What was built
- Trace context in Kafka headers end to end; one span per hop starting at the input's broker timestamp:
  `hospital.submit` (replayer/generator; root span id = trace id's first half) -> `temporal-join` (Flink) ->
  `request-features` (Flink) -> `decide` (decision service), plus `decide.review` / `decide.sla`.
- `flink/common/.../Tracing.java` (OTel Java SDK, JDK HTTP sender, SDK shut down with the job's last
  operator), `src/pulse/observability/tracing.py` (deterministic root ids via a custom IdGenerator).
- Metrics: decision service, outbox relay, review API (`/metrics`), `pulse observe lag` (lag in seconds),
  Flink Prometheus reporter.
- `config/slo/*.yaml` -> `tools/gen_slo_rules.py` -> `infra/local/prometheus/rules/slo.yaml` (50 rules,
  promtool-checked; `make slo-check`); 10 runbooks; `tools/gen_dashboards.py` -> Grafana dashboard.
- Tier A Tempo 2.10.10, Prometheus 3.16.0, Grafana 13.3.2 (pinned with upstream checksums in tools.lock.json),
  process-compose entries (on demand). ADR 0018.

## Lessons worth teaching
- **On a log-based path, latency is mostly waiting** (ch. 15): spans that start at the input's broker
  timestamp make queueing visible and tile the journey.
- **Deterministic root span ids** (ch. 15): deriving the root span id from the payload's trace id lets any
  hop (and late actions like reviewer decisions) attach to the request's trace without having seen the root.
- **Exporters are threads; threads pin class loaders** (ch. 07, 15): a per-job SDK must shut down when the
  job's operators close, or repeated job submissions leak metaspace (the Phase 7 OutOfMemoryError).
- **SLOs as code with mandatory runbooks** (ch. 15): the generator refuses an alert without a runbook.

## Numbers
- `tests/integration/test_tracing.py`: 12/12 sampled traces complete, across 4 services; median hops (before the
  join's buffer-timeout fix): temporal-join 139 ms, request-features 14 ms, decide 68 ms.
- `make slo-check`: 50 Prometheus rules (28 recording, 22 alerting), `promtool check rules` SUCCESS.
- JobManager metaspace: 512 MiB exhausted after about 60 job submissions (exit 239); now 1 GiB (known issue).
