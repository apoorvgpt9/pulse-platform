package io.pulse.flink.sla;

import io.pulse.flink.common.AvroCodec;
import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RawRecord;
import io.pulse.flink.common.RegistryClient;
import java.time.Duration;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Phase 8: SLA timers for pending cases (ADR 0023). decisions -> {@link SlaFunction} -> sla.actions
 * (exactly once: off the latency path). The decision service applies each action only if the case
 * is still undecided, so a reviewer who acts first always wins.
 */
public final class SlaTimerJob {
  private SlaTimerJob() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    RegistryClient registry = s.registry();
    SingleOutputStreamOperator<DecisionEvent> decisions =
        env.fromSource(
                Kafka.rawSource(s, s.get("group", "flink-sla-timers"), "decisions"),
                WatermarkStrategy.<RawRecord>noWatermarks(),
                "decisions")
            .uid("sla-src-decisions")
            .process(new Decode(registry))
            .uid("sla-decode")
            .name("decode decisions");
    SingleOutputStreamOperator<SlaAction> actions =
        decisions
            .keyBy(d -> d.requestId)
            .process(
                new SlaFunction(
                    Duration.ofSeconds(s.getLong("escalate-before-seconds", 20 * 60)),
                    Duration.ofSeconds(s.getLong("act-before-seconds", 5 * 60)),
                    Double.parseDouble(s.get("auto-approve-max-score", "0.5"))))
            .uid("sla-timers")
            .name("SLA timers");
    actions
        .sinkTo(
            Kafka.sink(
                s,
                "sla.actions",
                new Encode(registry),
                DeliveryGuarantee.EXACTLY_ONCE,
                s.get("tx-prefix", "flink-sla-timers")))
        .uid("sla-sink-actions");
    env.execute("pulse-sla-timers");
  }

  /**
   * Decodes decisions. The topic is written only by the decision service under the registry's
   * compatibility rules, so it has no DLQ: an undecodable record is counted, logged and skipped.
   */
  static final class Decode extends ProcessFunction<RawRecord, DecisionEvent> {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(Decode.class);
    private final AvroCodec codec;
    private transient Counter undecodable;

    Decode(RegistryClient registry) {
      this.codec = new AvroCodec("decisions", AvroCodec.bundled("decisions", 1), registry);
    }

    @Override
    public void open(OpenContext ctx) {
      undecodable = getRuntimeContext().getMetricGroup().counter("undecodableDecisions");
    }

    @Override
    public void processElement(RawRecord raw, Context ctx, Collector<DecisionEvent> out) {
      GenericRecord g;
      try {
        g = codec.decode(raw.value);
      } catch (RuntimeException e) {
        undecodable.inc();
        LOG.warn(
            "undecodable decision at {}-{}@{}: {}",
            raw.topic,
            raw.partition,
            raw.offset,
            e.toString());
        return;
      }
      DecisionEvent d = new DecisionEvent();
      d.requestId = String.valueOf(g.get("request_id"));
      d.memberToken = String.valueOf(g.get("member_token"));
      d.decisionVersion = (Integer) g.get("decision_version");
      d.isFinal = (Boolean) g.get("is_final");
      d.outcome = String.valueOf(g.get("outcome"));
      Object codes = g.get("reason_codes");
      if (codes instanceof Iterable<?> it) {
        for (Object o : it) {
          d.reasonCodes.add(String.valueOf(o));
        }
      }
      Object score = g.get("fraud_score");
      d.fraudScore = score == null ? null : ((Number) score).doubleValue();
      Object deadline = g.get("sla_deadline");
      d.slaDeadline = deadline == null ? null : ((Number) deadline).longValue();
      d.traceId = String.valueOf(g.get("trace_id"));
      out.collect(d);
    }
  }

  static final class Encode implements Kafka.Encoder<SlaAction> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    Encode(RegistryClient registry) {
      this.codec = new AvroCodec("sla.actions", AvroCodec.bundled("sla.actions", 1), registry);
    }

    @Override
    public byte[] key(SlaAction a) {
      return Kafka.utf8(a.memberToken);
    }

    /** The action joins its request's trace: the root span's id is the trace id's first half. */
    @Override
    public String traceparent(SlaAction a) {
      return a.traceId != null && a.traceId.length() == 32
          ? "00-" + a.traceId + "-" + a.traceId.substring(0, 16) + "-01"
          : null;
    }

    @Override
    public byte[] value(SlaAction a) {
      GenericRecord g = new GenericData.Record(codec.schema());
      g.put("action_id", a.actionId);
      g.put("request_id", a.requestId);
      g.put("member_token", a.memberToken);
      g.put("kind", new GenericData.EnumSymbol(codec.schema().getField("kind").schema(), a.kind));
      g.put("expected_version", a.expectedVersion);
      g.put("deadline", a.deadline);
      g.put("fired_at", a.firedAt);
      g.put("trace_id", a.traceId);
      return codec.encode(g);
    }
  }
}
