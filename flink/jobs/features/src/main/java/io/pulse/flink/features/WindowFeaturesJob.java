package io.pulse.flink.features;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.WindowDef;
import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RegistryClient;
import io.pulse.flink.features.windows.Corrector;
import io.pulse.flink.features.windows.FeatureUpdate;
import io.pulse.flink.features.windows.Router;
import io.pulse.flink.features.windows.SaltMerge;
import io.pulse.flink.features.windows.WinIn;
import io.pulse.flink.features.windows.WindowFunctions;
import io.pulse.flink.features.windows.WindowMath;
import io.pulse.flink.features.windows.WindowResult;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamUtils;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.WindowedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Phase 4: materialised event-time window features with allowed lateness, late-data side output and
 * correction events (B3), published to features.updates (exactly once, off the decision path) and
 * Valkey {@code fw:*}.
 *
 * <p>Per window definition: filter and key (salted for hot keys) → router (stamps the watermark,
 * finds purged windows) → Flink window operator (tumbling, sliding or session, allowed lateness) →
 * corrector (results plus too-late events) → [salt re-aggregation] → sinks. Operator UIDs carry the
 * window's name and version, so a savepoint restores each window's state into an upgraded job.
 * {@code --windows a,b} runs a subset.
 */
public final class WindowFeaturesJob {
  private WindowFeaturesJob() {}

  static final OutputTag<WinIn> SESSION_LATE =
      new OutputTag<>("session-late", TypeInformation.of(WinIn.class));

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    build(env, s, FeatureSet.from(s));
    env.execute("pulse-window-features");
  }

  public static void build(StreamExecutionEnvironment env, JobSettings s, FeatureSet fs) {
    RegistryClient registry = s.registry();
    String group = s.get("group", "flink-window-features");
    boolean bounded = Boolean.parseBoolean(s.get("bounded", "false"));
    String only = s.get("windows", "");

    List<WindowDef> defs = new ArrayList<>();
    for (WindowDef w : fs.windows) {
      if (only.isEmpty() || List.of(only.split(",")).contains(w.name)) {
        defs.add(w);
      }
    }
    Map<String, DataStream<In>> sources = new HashMap<>();
    for (WindowDef w : defs) {
      sources.computeIfAbsent(
          w.source,
          topic -> {
            // undecodable records are dead-lettered once, by the request-features job
            DataStream<In> in =
                Inputs.read(
                    env,
                    s,
                    group,
                    new Inputs.Deserializer(topic, registry, fs, false),
                    Inputs.eventTime(fs, !bounded),
                    bounded,
                    "wf-" + topic + "-");
            if ("preauth.validated".equals(topic)) {
              // the decision path's sink is at-least-once: count each request once
              in =
                  in.keyBy(e -> e.requestId)
                      .process(new Routing.Dedupe(java.time.Duration.ofDays(7)))
                      .uid("wf-dedupe-validated")
                      .name("dedupe requests");
            }
            return in;
          });
    }

    DataStream<FeatureUpdate> updates = null;
    for (WindowDef w : defs) {
      DataStream<FeatureUpdate> u = window(sources.get(w.source), w, fs);
      updates = updates == null ? u : updates.union(u);
    }
    if (updates == null) {
      throw new IllegalArgumentException("no window features selected");
    }
    updates
        .sinkTo(
            Kafka.sink(
                s,
                "features.updates",
                new Encoders.UpdateEncoder(registry),
                DeliveryGuarantee.EXACTLY_ONCE,
                s.get("tx-prefix", "flink-window-features")))
        .uid("wf-sink-features-updates");
    String valkey = s.get("valkey", "redis://localhost:6379");
    if (!"none".equals(valkey)) {
      updates
          .sinkTo(new ValkeySink<>(valkey, new ValkeySink.WindowWriter(), 500))
          .uid("wf-sink-valkey");
    }
  }

  /** The operator chain of one window definition. */
  static DataStream<FeatureUpdate> window(DataStream<In> in, WindowDef w, FeatureSet fs) {
    String uid = "wf-" + w.name + "-v" + w.version + "-";
    boolean merging = "session".equals(w.kind);
    SingleOutputStreamOperator<WinIn> events =
        in.flatMap(new ToWindow(w)).uid(uid + "select").name(w.name + ": select");
    KeyedStream<WinIn, String> keyed = events.keyBy(e -> e.key);
    SingleOutputStreamOperator<WinIn> routed =
        keyed
            .transform(
                w.name + ": router",
                TypeInformation.of(WinIn.class),
                new Router(w, fs.timezoneOffsetMs))
            .uid(uid + "router");
    // same keys, same partitioning: the window operator chains to the router (same watermark)
    WindowedStream<WinIn, String, TimeWindow> windowed =
        DataStreamUtils.reinterpretAsKeyedStream(routed, e -> e.key)
            .window(WindowMath.assigner(w, fs.timezoneOffsetMs))
            // sessions fire once in Flink; their late events are applied by the corrector
            .allowedLateness(java.time.Duration.ofMillis(merging ? 0 : w.allowedLatenessMs));
    if (merging) {
      windowed = windowed.sideOutputLateData(SESSION_LATE);
    }
    SingleOutputStreamOperator<WindowResult> results =
        windowed
            .aggregate(
                new WindowFunctions.Agg("ratio".equals(w.value)), new WindowFunctions.Emit(merging))
            .uid(uid + "window")
            .name(w.name + ": " + w.kind + " window");
    // too-late events: the router's (tumbling/sliding, and anything diverted after a restore) plus,
    // for sessions, the window operator's own late side output
    DataStream<WinIn> late = routed.getSideOutput(Router.LATE);
    if (merging) {
      late = late.union(results.getSideOutput(SESSION_LATE));
    }
    DataStream<FeatureUpdate> out =
        results
            .keyBy(r -> r.key)
            .connect(late.keyBy(e -> e.key))
            .process(new Corrector(w, fs.correctionHorizonMs, fs.sessionRetentionMs))
            .uid(uid + "corrector")
            .name(w.name + ": publish + corrections");
    if (w.salt > 0) {
      out =
          out.keyBy(u -> u.featureKey + "|" + u.start)
              .process(new SaltMerge(w, fs.correctionHorizonMs))
              .uid(uid + "salt-merge")
              .name(w.name + ": re-aggregate salts");
    }
    return out;
  }

  /** Filters a source for one window definition and computes its (possibly salted) key. */
  static final class ToWindow implements FlatMapFunction<In, WinIn> {
    private static final long serialVersionUID = 1L;
    private final WindowDef w;

    ToWindow(WindowDef w) {
      this.w = w;
    }

    @Override
    public void flatMap(In e, Collector<WinIn> out) {
      if (!Inputs.matches(w.where, e)) {
        return;
      }
      WinIn x = new WinIn();
      x.entity = e.field(w.key.get(0));
      x.sub = w.key.size() > 1 ? e.field(w.key.get(1)) : null;
      if (x.entity == null || (w.key.size() > 1 && x.sub == null)) {
        return;
      }
      String k = x.sub == null ? x.entity : x.entity + "|" + x.sub;
      if (w.salt > 0) {
        // salt by a stable hash of the event's own id: spreads one hospital over `salt` keys
        int salt = Math.floorMod((e.requestId == null ? "" : e.requestId).hashCode(), w.salt);
        k = k + "#" + salt;
      }
      x.key = k;
      x.ts = e.eventTime;
      x.amount = w.field == null ? 0 : e.longField(w.field);
      x.numer = Inputs.matches(w.numerator, e) ? 1 : 0;
      out.collect(x);
    }
  }
}
