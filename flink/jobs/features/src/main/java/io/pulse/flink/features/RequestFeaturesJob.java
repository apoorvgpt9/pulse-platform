package io.pulse.flink.features;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RegistryClient;
import io.pulse.flink.common.Tracing;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Phase 4: point-in-time features for every pre-auth request (ADR 0029), the vector the decision
 * service scores and logs. preauth.validated, stay.events and decisions are read in the ingest-time
 * ("visibility") domain; each keyed entity operator evaluates its features over the inputs visible
 * to the request; the assembler joins the parts in definition order. Output: preauth.enriched
 * (at-least-once and deterministic: the decision path, ADR 0001 C3) and Valkey {@code fv:*}.
 *
 * <p>{@code --bounded true} reads the topics up to their current end and stops (replays and
 * backfills: no wall-clock watermark advance).
 */
public final class RequestFeaturesJob {
  private RequestFeaturesJob() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    // the decision path: flush network buffers quickly instead of every 100 ms
    env.setBufferTimeout(s.getLong("buffer-timeout-ms", 5));
    env.getConfig().setAutoWatermarkInterval(s.getLong("watermark-interval-ms", 50));
    build(env, s, FeatureSet.from(s));
    env.execute("pulse-request-features");
  }

  public static void build(StreamExecutionEnvironment env, JobSettings s, FeatureSet fs) {
    RegistryClient registry = s.registry();
    String group = s.get("group", "flink-request-features");
    boolean bounded = Boolean.parseBoolean(s.get("bounded", "false"));
    boolean live = !bounded;

    SingleOutputStreamOperator<In> validated =
        Inputs.read(
            env,
            s,
            group,
            new Inputs.Deserializer("preauth.validated", registry, fs, true),
            Inputs.ingestTime(fs, "preauth.validated", live),
            bounded,
            "rf-validated-");
    SingleOutputStreamOperator<In> stays =
        Inputs.read(
            env,
            s,
            group,
            new Inputs.Deserializer("stay.events", registry, fs, false),
            Inputs.ingestTime(fs, "stay.events", live),
            bounded,
            "rf-stay-");
    SingleOutputStreamOperator<In> decisions =
        Inputs.read(
            env,
            s,
            group,
            new Inputs.Deserializer("decisions", registry, fs, false),
            Inputs.ingestTime(fs, "decisions", live),
            bounded,
            "rf-decisions-");
    // undecodable inputs: dead-lettered with their source coordinates in headers
    validated
        .getSideOutput(Inputs.DLQ)
        .sinkTo(Kafka.dlqSink(s, "preauth.enriched.dlq"))
        .uid("rf-dlq-validated");
    stays.getSideOutput(Inputs.DLQ).sinkTo(Kafka.dlqSink(s, "stay.events.dlq")).uid("rf-dlq-stay");
    decisions
        .getSideOutput(Inputs.DLQ)
        .sinkTo(Kafka.dlqSink(s, "preauth.enriched.dlq"))
        .uid("rf-dlq-decisions");

    SingleOutputStreamOperator<Enriched> enriched =
        features(
            validated,
            stays,
            decisions,
            fs,
            false,
            Tracing.Config.from(s, "pulse-request-features"));

    enriched
        .sinkTo(
            Kafka.sink(
                s,
                "preauth.enriched",
                new Encoders.EnrichedEncoder(registry),
                DeliveryGuarantee.AT_LEAST_ONCE,
                null))
        .uid("rf-sink-preauth-enriched");
    String valkey = s.get("valkey", "redis://localhost:6379");
    if (!"none".equals(valkey)) {
      enriched
          .sinkTo(new ValkeySink<>(valkey, new ValkeySink.VectorWriter(), 200))
          .uid("rf-sink-valkey");
    }
  }

  /**
   * The feature pipeline itself, independent of where its inputs come from: Kafka (live, this job)
   * or the Iceberg history (the Kappa-style backfill, FeatureBackfillJob). Same classes, same
   * operator UIDs, same results (B4).
   */
  public static SingleOutputStreamOperator<Enriched> features(
      DataStream<In> validated, DataStream<In> stays, DataStream<In> decisions, FeatureSet fs) {
    return features(validated, stays, decisions, fs, false, Tracing.Config.off());
  }

  /**
   * The feature pipeline, live or backfill.
   *
   * @param backfill inputs come from the Iceberg history in no particular order: duplicates are
   *     resolved inside the pipeline (lowest partition/offset wins) instead of first-come upstream
   */
  public static SingleOutputStreamOperator<Enriched> features(
      DataStream<In> validated,
      DataStream<In> stays,
      DataStream<In> decisions,
      FeatureSet fs,
      boolean backfill) {
    return features(validated, stays, decisions, fs, backfill, Tracing.Config.off());
  }

  /** The feature pipeline with a span per request ({@code tracing} off for backfills). */
  public static SingleOutputStreamOperator<Enriched> features(
      DataStream<In> validated,
      DataStream<In> stays,
      DataStream<In> decisions,
      FeatureSet fs,
      boolean backfill,
      Tracing.Config tracing) {
    DataStream<In> requests =
        backfill
            ? validated
            : validated
                .keyBy(e -> e.requestId)
                .process(new Routing.Dedupe(Duration.ofDays(7)))
                .uid("rf-dedupe")
                .name("dedupe requests");

    List<DataStream<Part>> parts = new ArrayList<>();
    parts.add(requests.map(Part::request).uid("rf-request-part").name("request part"));
    for (String entity : Assembler.entities(fs)) {
      DataStream<In> in =
          requests.flatMap(new Routing.ToEntity(fs, entity)).uid("rf-route-req-" + entity);
      in =
          in.union(
              stays.flatMap(new Routing.ToEntity(fs, entity)).uid("rf-route-stay-" + entity),
              decisions.flatMap(new Routing.ToEntity(fs, entity)).uid("rf-route-dec-" + entity));
      parts.add(
          in.keyBy(e -> e.key)
              .process(new EntityFunction(fs, entity, backfill))
              .uid("rf-entity-" + entity)
              .name("features: " + entity));
    }
    DataStream<Part> all = parts.get(0);
    for (int i = 1; i < parts.size(); i++) {
      all = all.union(parts.get(i));
    }
    // one vector per request copy (live: one copy per request after the de-duplication above)
    return all.keyBy(p -> p.requestId + "|" + p.copy)
        .process(new Assembler(fs, tracing))
        .uid("rf-assemble")
        .name("assemble");
  }
}
