package io.pulse.flink.features;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.Feature;
import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/** Routing of inputs to the keyed feature operators, and de-duplication of requests. */
public final class Routing {
  private Routing() {}

  /** The entity key of an input, or null when it has none (e.g. no contact token). */
  static String key(String entity, In e) {
    return switch (entity) {
      case "member" -> e.memberToken;
      case "admission" -> e.admissionId;
      case "hospital" -> e.hospitalId;
      case "hospital_procedure" ->
          e.hospitalId == null || e.procedureCode == null
              ? null
              : e.hospitalId + "|" + e.procedureCode;
      case "city_procedure" ->
          e.city == null || e.procedureCode == null ? null : e.city + "|" + e.procedureCode;
      case "phone_token" -> e.phoneToken;
      case "address_token" -> e.addressToken;
      default -> throw new IllegalArgumentException("unknown entity " + entity);
    };
  }

  /**
   * Copies each input to one entity's operator: requests always as queries, inputs only when one of
   * the entity's features uses them (keeps state small: e.g. only interim bills reach the admission
   * state, not the 4 M daily vitals).
   */
  public static final class ToEntity implements FlatMapFunction<In, In> {
    private static final long serialVersionUID = 1L;
    private final String entity;
    private final List<Feature> defs;

    public ToEntity(FeatureSet fs, String entity) {
      this.entity = entity;
      this.defs = fs.featuresOf(entity);
    }

    @Override
    public void flatMap(In e, Collector<In> out) {
      String k = key(entity, e);
      boolean query = e.src == In.VALIDATED;
      boolean observe = false;
      for (Feature f : defs) {
        if (f.source != null && PitFeatures.src(f.source) == e.src && Inputs.matches(f.where, e)) {
          observe = true;
          break;
        }
      }
      if (!query && !observe) {
        return;
      }
      if (k == null) {
        if (query) {
          // no key (missing token): the request still needs this entity's part, with nothing
          // visible
          In c = e.lite();
          c.key = "\u0000none:" + e.requestId;
          c.query = true;
          c.observe = false;
          out.collect(c);
        }
        return;
      }
      In c = e.lite();
      c.key = k;
      c.query = query;
      c.observe = observe;
      out.collect(c);
    }
  }

  /** Requests are de-duplicated by request_id (at-least-once upstream); the first copy wins. */
  public static final class Dedupe extends KeyedProcessFunction<String, In, In> {
    private static final long serialVersionUID = 1L;
    private final Duration ttl;
    private transient ValueState<Boolean> seen;

    public Dedupe(Duration ttl) {
      this.ttl = ttl;
    }

    @Override
    public void open(OpenContext ctx) {
      ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
      d.enableTimeToLive(
          StateTtlConfig.newBuilder(ttl)
              .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
              .build());
      seen = getRuntimeContext().getState(d);
    }

    @Override
    public void processElement(In e, Context ctx, Collector<In> out) throws Exception {
      if (seen.value() == null) {
        seen.update(true);
        out.collect(e);
      }
    }
  }
}
