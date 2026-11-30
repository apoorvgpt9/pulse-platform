package io.pulse.flink.features;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.Feature;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * The point-in-time features of one entity (member, admission, hospital, ...), keyed by its id.
 *
 * <p>Inputs are kept as they arrive; a request is evaluated over the inputs <em>visible</em> to it
 * (ADR 0029), so arrival order does not matter, only completeness: the request waits until the
 * watermark (in the visibility domain) reaches its ingest time, i.e. until every input that became
 * visible before it has arrived. With per-topic visibility lags the watermark is normally already
 * there, so requests are evaluated on arrival. An input that arrives after the watermark has passed
 * its visibility time may have been missed by a request evaluated earlier: that is a "late
 * visibility exception", counted (metric and per-key state, logged in the request's vector) and
 * expected to be zero.
 */
public class EntityFunction extends KeyedProcessFunction<String, In, Part> {
  private static final long serialVersionUID = 1L;
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(EntityFunction.class);

  private final String entity;
  private final List<Feature> defs;
  private final long retentionMs; // longest window + slack (0 = keep for the TTL)
  private final Duration ttl;
  private final boolean dedupeInputs;

  private transient ListState<In> inputs;
  private transient MapState<Long, List<In>> waiting;
  private transient ValueState<Integer> lateSeen;
  private transient Counter lateCounter;

  public EntityFunction(FeatureSet fs, String entity) {
    this(fs, entity, false);
  }

  /**
   * @param dedupeInputs collapse duplicate copies of a validated request among the visible inputs,
   *     keeping the lowest (partition, offset): what the live job's upstream de-duplication keeps,
   *     made order-independent for the backfill, which reads history in no particular order
   */
  public EntityFunction(FeatureSet fs, String entity, boolean dedupeInputs) {
    this.dedupeInputs = dedupeInputs;
    this.entity = entity;
    this.defs = fs.featuresOf(entity);
    long longest = 0;
    boolean unbounded = false;
    for (Feature f : defs) {
      longest = Math.max(longest, f.windowMs);
      unbounded |= f.windowMs == 0;
    }
    this.retentionMs = unbounded ? 0 : longest + fs.lookbackSlackMs;
    // processing-time TTL is the safety net; event-time pruning below keeps state to the windows
    this.ttl = Duration.ofMillis((unbounded ? 60L * 86_400_000L : longest) + 86_400_000L);
  }

  @Override
  public void open(OpenContext ctx) {
    StateTtlConfig cfg =
        StateTtlConfig.newBuilder(ttl)
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .cleanupInRocksdbCompactFilter(1000)
            .build();
    ListStateDescriptor<In> inDesc = new ListStateDescriptor<>("inputs", In.class);
    inDesc.enableTimeToLive(cfg);
    inputs = getRuntimeContext().getListState(inDesc);
    MapStateDescriptor<Long, List<In>> wDesc =
        new MapStateDescriptor<>("waiting", Types.LONG, Types.LIST(TypeInformation.of(In.class)));
    waiting = getRuntimeContext().getMapState(wDesc);
    ValueStateDescriptor<Integer> lDesc = new ValueStateDescriptor<>("late-seen", Types.INT);
    lDesc.enableTimeToLive(cfg);
    lateSeen = getRuntimeContext().getState(lDesc);
    lateCounter = getRuntimeContext().getMetricGroup().counter("lateVisibilityExceptions");
  }

  @Override
  public void processElement(In e, Context ctx, Collector<Part> out) throws Exception {
    long wm = ctx.timerService().currentWatermark();
    if (e.observe) {
      if (e.visibleAt <= wm) {
        LOG.warn(
            "late visibility exception: {} {}-{}@{} visible at {} <= watermark {} (entity {})",
            e.topic(),
            e.topic(),
            e.partition,
            e.offset,
            e.visibleAt,
            wm,
            entity);
        lateCounter.inc();
        Integer n = lateSeen.value();
        lateSeen.update(n == null ? 1 : n + 1);
      }
      In keep = e.lite();
      keep.query = false;
      inputs.add(keep);
    }
    if (e.query) {
      if (e.ingest <= wm) {
        out.collect(evaluate(e));
      } else {
        List<In> w = waiting.get(e.ingest);
        w = w == null ? new ArrayList<>() : new ArrayList<>(w);
        w.add(e.lite());
        waiting.put(e.ingest, w);
        ctx.timerService().registerEventTimeTimer(e.ingest);
      }
    }
  }

  @Override
  public void onTimer(long ts, OnTimerContext ctx, Collector<Part> out) throws Exception {
    List<In> w = waiting.get(ts);
    if (w == null) {
      return;
    }
    waiting.remove(ts);
    for (In q : w) {
      out.collect(evaluate(q));
    }
  }

  Part evaluate(In q) throws Exception {
    List<In> visible = new ArrayList<>();
    int expired = 0;
    int total = 0;
    long horizon = retentionMs == 0 ? Long.MIN_VALUE : q.eventTime - retentionMs;
    for (In x : inputs.get()) {
      total++;
      if (x.eventTime < horizon) {
        expired++;
      } else if (x.visibleTo(q)) {
        visible.add(x);
      }
    }
    if (expired > 0 && expired * 4 >= total) {
      // event-time pruning (amortised): requests evaluated later can be at most `slack` older
      List<In> keep = new ArrayList<>();
      for (In x : inputs.get()) {
        if (x.eventTime >= horizon) {
          keep.add(x);
        }
      }
      inputs.update(keep);
    }
    if (dedupeInputs) {
      visible = firstCopies(visible);
    }
    Double[] values = new Double[defs.size()];
    for (int i = 0; i < defs.size(); i++) {
      values[i] = PitFeatures.eval(defs.get(i), q, visible);
    }
    Integer late = lateSeen.value();
    return Part.of(q, entity, values, late == null ? 0 : late);
  }

  static List<In> firstCopies(List<In> visible) {
    java.util.Map<String, In> first = new java.util.HashMap<>();
    List<In> out = new ArrayList<>();
    for (In x : visible) {
      if (x.src != In.VALIDATED) {
        out.add(x);
        continue;
      }
      In prev = first.get(x.requestId);
      if (prev == null
          || x.partition < prev.partition
          || (x.partition == prev.partition && x.offset < prev.offset)) {
        first.put(x.requestId, x);
      }
    }
    out.addAll(first.values());
    return out;
  }
}
