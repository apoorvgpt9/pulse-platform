package io.pulse.flink.policy;

import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RawRecord;
import io.pulse.flink.common.RegistryClient;
import io.pulse.flink.common.Tracing;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Phase 3: de-duplicate pre-auth requests and join each with the policy, member and network state
 * as of its event time. Output: preauth.validated (at-least-once, deterministic: the decision path,
 * ADR 0001 C3) and policy.corrections (exactly-once: off the latency path).
 */
public final class TemporalPolicyJob {
  private TemporalPolicyJob() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    // the decision path: flush network buffers quickly instead of Flink's default 100 ms (measured
    // in
    // Phase 9: the join hop's median was 110 ms with the default, the features job's 17 ms with 5
    // ms)
    env.setBufferTimeout(s.getLong("buffer-timeout-ms", 5));
    build(env, s);
    env.execute("pulse-temporal-policy");
  }

  public static void build(StreamExecutionEnvironment env, JobSettings s) {
    RegistryClient registry = s.registry();
    String group = s.get("group", "flink-temporal");
    Duration horizon = Duration.ofDays(s.getLong("correction-horizon-days", 30));
    Duration wait = Duration.ofSeconds(s.getLong("policy-wait-seconds", 30));

    SingleOutputStreamOperator<PreauthRequest> requests =
        env.fromSource(
                Kafka.rawSource(s, group, "preauth.requested"),
                WatermarkStrategy.<RawRecord>noWatermarks(),
                "preauth.requested")
            .uid("src-preauth-requested")
            .process(new Decoders.Requests(registry))
            .uid("decode-requests")
            .name("decode preauth.requested");
    SingleOutputStreamOperator<PolicyEvent> versions =
        env.fromSource(
                Kafka.rawSource(s, group, "policy.changes"),
                WatermarkStrategy.<RawRecord>noWatermarks(),
                "policy.changes")
            .uid("src-policy-changes")
            .process(new Decoders.Debezium())
            .uid("decode-policy-changes")
            .name("decode Debezium envelope");
    SingleOutputStreamOperator<ProviderStatus> providers =
        env.fromSource(
                Kafka.rawSource(s, group, "provider.status"),
                WatermarkStrategy.<RawRecord>noWatermarks(),
                "provider.status")
            .uid("src-provider-status")
            .process(new Decoders.Providers(registry))
            .uid("decode-provider-status");

    requests
        .getSideOutput(Decoders.DLQ)
        .sinkTo(Kafka.dlqSink(s, "preauth.requested.dlq"))
        .uid("dlq-preauth-requested");

    DataStream<PolicyEvent> keyedInput =
        requests
            .keyBy(r -> r.requestId)
            .process(new Dedupe(Duration.ofDays(7)))
            .uid("dedupe-requests")
            .name("dedupe retry storms")
            .map(PolicyEvent::of)
            .uid("wrap-requests")
            .union(versions);

    BroadcastStream<ProviderStatus> network = providers.broadcast(TemporalPolicyFunction.PROVIDERS);

    SingleOutputStreamOperator<Validated> validated =
        keyedInput
            .keyBy(PolicyEvent::policyId)
            .connect(network)
            .process(
                new TemporalPolicyFunction(
                    horizon, wait, Tracing.Config.from(s, "pulse-temporal-policy")))
            .uid("temporal-join")
            .name("temporal join (as of event time)");

    validated
        .sinkTo(
            Kafka.sink(
                s,
                "preauth.validated",
                new Encoders.ValidatedEncoder(registry),
                DeliveryGuarantee.AT_LEAST_ONCE,
                null))
        .uid("sink-preauth-validated");
    validated
        .getSideOutput(TemporalPolicyFunction.CORRECTIONS)
        .sinkTo(
            Kafka.sink(
                s,
                "policy.corrections",
                new Encoders.CorrectionEncoder(registry),
                DeliveryGuarantee.EXACTLY_ONCE,
                s.get("tx-prefix", "flink-temporal-corrections")))
        .uid("sink-policy-corrections");
  }
}
