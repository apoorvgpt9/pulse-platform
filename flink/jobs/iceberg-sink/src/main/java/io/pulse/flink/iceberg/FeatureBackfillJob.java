package io.pulse.flink.iceberg;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.RegistryClient;
import io.pulse.flink.features.Enriched;
import io.pulse.flink.features.In;
import io.pulse.flink.features.Inputs;
import io.pulse.flink.features.RequestFeaturesJob;
import java.time.Instant;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

/**
 * Phase 7, Kappa-style backfill (B4): the same request-feature pipeline as {@link
 * RequestFeaturesJob}, fed from the Iceberg history instead of Kafka, into {@code
 * ice.features.request_vectors}. Live traffic is untouched (no Kafka reads, its own output).
 *
 * <p>The history is bounded and read without watermarks, so every request waits for the end of the
 * input, when all of its inputs are present; visibility is then decided by the recorded ingest
 * times and coordinates exactly as live (ADR 0029). Duplicated requests are resolved in the
 * pipeline (lowest partition/offset wins, as live). A changed {@code --features-file} computes a
 * new feature-set version over the same history.
 */
public final class FeatureBackfillJob {
  private FeatureBackfillJob() {}

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    FeatureSet fs = FeatureSet.from(s);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
    Lake.register(tEnv, s);
    RegistryClient registry = s.registry();
    String run = s.get("run", "backfill");

    String where = "";
    if (!s.get("from", "").isEmpty()) {
      where = " AND ingest_time >= TO_TIMESTAMP_LTZ(" + Long.parseLong(s.get("from", "0")) + ", 3)";
    }
    Table history =
        tEnv.sqlQuery(
            "SELECT topic, kafka_partition, kafka_offset, ingest_time, record_key, record_value FROM "
                + Lake.RAW
                + " WHERE topic IN ('preauth.validated', 'stay.events', 'decisions')"
                + where);
    DataStream<Row> rows = tEnv.toDataStream(history);
    DataStream<In> validated =
        rows.flatMap(new Decode("preauth.validated", registry, fs, true))
            .returns(TypeInformation.of(In.class))
            .uid("bf-validated");
    DataStream<In> stays =
        rows.flatMap(new Decode("stay.events", registry, fs, false))
            .returns(TypeInformation.of(In.class))
            .uid("bf-stay");
    DataStream<In> decisions =
        rows.flatMap(new Decode("decisions", registry, fs, false))
            .returns(TypeInformation.of(In.class))
            .uid("bf-decisions");

    DataStream<Enriched> vectors =
        RequestFeaturesJob.features(validated, stays, decisions, fs, true)
            .keyBy(e -> e.requestId)
            .process(new FirstCopy())
            .uid("bf-first-copy")
            .name("lowest-offset copy per request");
    DataStream<Row> out =
        vectors
            .map(new ToRow(fs.id(), run))
            .returns(ToRow.TYPE)
            .uid("bf-to-row")
            .name("vector row");
    tEnv.fromDataStream(out).executeInsert(Lake.VECTORS);
  }

  /** One topic's rows of the history, decoded with their recorded coordinates. */
  static final class Decode implements FlatMapFunction<Row, In> {
    private static final long serialVersionUID = 1L;
    private final String topic;
    private final Inputs.Deserializer d;

    Decode(String topic, RegistryClient registry, FeatureSet fs, boolean keepRaw) {
      this.topic = topic;
      this.d = new Inputs.Deserializer(topic, registry, fs, keepRaw);
    }

    @Override
    public void flatMap(Row r, Collector<In> out) {
      if (!topic.equals(r.getFieldAs("topic"))) {
        return;
      }
      String key = r.getFieldAs("record_key");
      Instant ingest = r.getFieldAs("ingest_time");
      In e =
          d.decode(
              key == null ? null : key.getBytes(java.nio.charset.StandardCharsets.UTF_8),
              r.getFieldAs("record_value"),
              (Integer) r.getFieldAs("kafka_partition"),
              (Long) r.getFieldAs("kafka_offset"),
              ingest.toEpochMilli());
      if (e.error == null) {
        out.collect(e);
      }
    }
  }

  /** Keeps the vector of each request's lowest (partition, offset) copy; emits at end of input. */
  static final class FirstCopy extends KeyedProcessFunction<String, Enriched, Enriched> {
    private static final long serialVersionUID = 1L;
    private transient ValueState<Enriched> best;

    @Override
    public void open(OpenContext ctx) {
      best =
          getRuntimeContext()
              .getState(new ValueStateDescriptor<>("best", TypeInformation.of(Enriched.class)));
    }

    @Override
    public void processElement(Enriched e, Context ctx, Collector<Enriched> out) throws Exception {
      Enriched b = best.value();
      if (b == null) {
        // the input is bounded and read without watermarks: this timer fires at its end
        ctx.timerService().registerEventTimeTimer(Long.MAX_VALUE - 1);
      }
      if (b == null
          || e.partition < b.partition
          || (e.partition == b.partition && e.offset < b.offset)) {
        best.update(e);
      }
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Enriched> out) throws Exception {
      Enriched b = best.value();
      if (b != null) {
        out.collect(b);
        best.clear();
      }
    }
  }

  static final class ToRow implements MapFunction<Enriched, Row> {
    private static final long serialVersionUID = 1L;
    static final TypeInformation<Row> TYPE =
        Types.ROW_NAMED(
            new String[] {
              "feature_set",
              "backfill_run",
              "request_id",
              "member_token",
              "hospital_id",
              "event_time",
              "ingest_time",
              "source_partition",
              "source_offset",
              "names",
              "feature_values",
              "late_visibility_exceptions"
            },
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.STRING,
            Types.INSTANT,
            Types.INSTANT,
            Types.INT,
            Types.LONG,
            Types.OBJECT_ARRAY(Types.STRING),
            Types.OBJECT_ARRAY(Types.DOUBLE),
            Types.INT);
    private final String featureSet;
    private final String run;

    ToRow(String featureSet, String run) {
      this.featureSet = featureSet;
      this.run = run;
    }

    @Override
    public Row map(Enriched e) {
      return Row.of(
          featureSet,
          run,
          e.requestId,
          e.memberToken,
          e.hospitalId,
          Instant.ofEpochMilli(e.eventTime),
          Instant.ofEpochMilli(e.ingestTime),
          e.partition,
          e.offset,
          e.names.toArray(new String[0]),
          e.values.toArray(new Double[0]),
          e.lateVisibilityExceptions);
    }
  }
}
