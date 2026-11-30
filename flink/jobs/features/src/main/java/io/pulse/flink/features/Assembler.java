package io.pulse.flink.features;

import io.opentelemetry.api.trace.Tracer;
import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.Feature;
import io.pulse.flink.common.Tracing;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Collects a request's parts (one per entity, plus the request itself), computes the request and
 * derived features, and emits the vector in definition order. Keyed by request_id; deterministic
 * (the parts are deterministic and the order is fixed by the YAML).
 */
public class Assembler extends KeyedProcessFunction<String, Part, Enriched> {
  private static final long serialVersionUID = 1L;
  private final FeatureSet fs;
  private final int expected;
  private transient MapState<String, Part> parts;

  private final Tracing.Config tracing;
  private transient Tracer tracer;

  public Assembler(FeatureSet fs) {
    this(fs, Tracing.Config.off());
  }

  public Assembler(FeatureSet fs, Tracing.Config tracing) {
    this.fs = fs;
    this.expected = entities(fs).size() + 1;
    this.tracing = tracing;
  }

  /** The keyed entities the definitions use (excluding the request itself and derived features). */
  public static Set<String> entities(FeatureSet fs) {
    Set<String> out = new LinkedHashSet<>();
    for (Feature f : fs.features) {
      if (!"request".equals(f.entity) && !"derived".equals(f.entity)) {
        out.add(f.entity);
      }
    }
    return out;
  }

  @Override
  public void open(OpenContext ctx) {
    MapStateDescriptor<String, Part> d =
        new MapStateDescriptor<>("parts", Types.STRING, TypeInformation.of(Part.class));
    d.enableTimeToLive(
        StateTtlConfig.newBuilder(Duration.ofHours(1))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .build());
    parts = getRuntimeContext().getMapState(d);
    tracer = Tracing.acquire(tracing);
  }

  @Override
  public void close() {
    Tracing.release(tracing);
  }

  @Override
  public void processElement(Part p, Context ctx, Collector<Enriched> out) throws Exception {
    parts.put(p.entity, p);
    int n = 0;
    for (String ignored : parts.keys()) {
      n++;
    }
    if (n < expected) {
      return;
    }
    Map<String, Part> all = new HashMap<>();
    for (Map.Entry<String, Part> e : parts.entries()) {
      all.put(e.getKey(), e.getValue());
    }
    parts.clear();
    Enriched e = assemble(fs, all);
    In r = all.get("request").request;
    // one span from the validated record's broker time to the vector's emission (a no-op when off)
    e.traceparent =
        Tracing.hop(
            tracer,
            "request-features",
            r.traceparent,
            r.ingest,
            Map.of(
                "pulse.request_id", e.requestId,
                "pulse.feature_set", e.featureSet,
                "pulse.late_visibility_exceptions", "" + e.lateVisibilityExceptions));
    out.collect(e);
  }

  static Enriched assemble(FeatureSet fs, Map<String, Part> all) {
    In r = all.get("request").request;
    Map<String, Double> byName = new HashMap<>();
    int late = 0;
    for (Part p : all.values()) {
      late += p.late;
    }
    // entity features, in each entity's definition order
    Map<String, Integer> next = new HashMap<>();
    for (Feature f : fs.features) {
      Part p = all.get(f.entity);
      if (p != null && !"request".equals(f.entity)) {
        int i = next.merge(f.entity, 1, Integer::sum) - 1;
        byName.put(f.name, p.values[i]);
      }
    }
    for (Feature f : fs.features) {
      if ("request".equals(f.entity)) {
        byName.put(f.name, PitFeatures.request(f, r));
      }
    }
    for (Feature f : fs.features) {
      if ("derived".equals(f.entity)) {
        byName.put(f.name, PitFeatures.derived(f, byName));
      }
    }
    Enriched e = new Enriched();
    e.requestId = r.requestId;
    e.revision = 0;
    e.validated = r.raw;
    e.memberToken = r.memberToken;
    e.hospitalId = r.hospitalId;
    e.eventTime = r.eventTime;
    e.ingestTime = r.ingest;
    e.featureSet = fs.id();
    e.names = new ArrayList<>();
    e.versions = new ArrayList<>();
    e.values = new ArrayList<>();
    e.exact = new ArrayList<>();
    for (Feature f : fs.features) {
      e.names.add(f.name);
      e.versions.add(f.version);
      e.values.add(byName.get(f.name));
      e.exact.add(f.exact);
    }
    e.lateVisibilityExceptions = late;
    e.traceId = r.traceId;
    e.partition = r.partition;
    e.offset = r.offset;
    return e;
  }
}
