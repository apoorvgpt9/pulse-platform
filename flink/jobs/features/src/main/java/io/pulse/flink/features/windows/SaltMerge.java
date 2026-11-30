package io.pulse.flink.features.windows;

import io.pulse.flink.common.FeatureSet.WindowDef;
import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Re-aggregates a salted window feature (ADR 0021): the partials of hospital#0..#n-1 for one window
 * are summed into the hospital's value. Keyed by (feature key, window start); each partial's latest
 * revision replaces its previous one, so the published sum is always the sum of the latest
 * partials.
 */
public class SaltMerge extends KeyedProcessFunction<String, FeatureUpdate, FeatureUpdate> {
  private static final long serialVersionUID = 1L;
  private final WindowDef def;
  private final long ttlMs;
  private transient MapState<String, long[]> partials; // partial key -> {count, sum}
  private transient ValueState<Integer> revision;

  public SaltMerge(WindowDef def, long horizonMs) {
    this.def = def;
    this.ttlMs = def.sizeMs + horizonMs + 86_400_000L;
  }

  @Override
  public void open(OpenContext ctx) {
    StateTtlConfig ttl =
        StateTtlConfig.newBuilder(Duration.ofMillis(ttlMs))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .build();
    MapStateDescriptor<String, long[]> p =
        new MapStateDescriptor<>("partials", Types.STRING, TypeInformation.of(long[].class));
    p.enableTimeToLive(ttl);
    partials = getRuntimeContext().getMapState(p);
    ValueStateDescriptor<Integer> r = new ValueStateDescriptor<>("revision", Types.INT);
    r.enableTimeToLive(ttl);
    revision = getRuntimeContext().getState(r);
  }

  @Override
  public void processElement(FeatureUpdate u, Context ctx, Collector<FeatureUpdate> out)
      throws Exception {
    partials.put(u.partialKey, new long[] {u.count, u.sum});
    long count = 0;
    long sum = 0;
    for (long[] p : partials.values()) {
      count += p[0];
      sum += p[1];
    }
    Integer prev = revision.value();
    int rev = prev == null ? 0 : prev + 1;
    revision.update(rev);
    FeatureUpdate m = new FeatureUpdate();
    m.featureKey = u.featureKey;
    m.feature = u.feature;
    m.featureVersion = u.featureVersion;
    m.entity = u.entity;
    m.sub = u.sub;
    m.windowKind = u.windowKind;
    m.start = u.start;
    m.end = u.end;
    m.count = count;
    m.sum = sum;
    m.value = Corrector.value(def, count, sum);
    m.revision = rev;
    m.isCorrection = u.isCorrection;
    m.emittedAt = u.emittedAt;
    m.partialKey = null;
    out.collect(m);
  }
}
