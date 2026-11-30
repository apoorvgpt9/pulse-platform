package io.pulse.flink.features.windows;

import io.pulse.flink.common.FeatureSet.WindowDef;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Publishes a window feature and corrects it for events later than the allowed lateness (B3).
 *
 * <p>Two layers per key: what Flink's window operator emitted (its latest result per window) and
 * the events it could not take any more (from the side output). The published value of a window is
 * the merge of both: for tumbling and sliding windows, operator result plus late events; for
 * session windows, the sessions obtained by merging the operator's sessions with the late events'
 * own [t, t + gap) intervals, exactly as Flink merges sessions. Whenever the merge changes, the
 * changed windows are published with the next revision and vanished sessions are retracted (count
 * 0). Late events are applied only once this operator's watermark reaches the watermark at which
 * they were found late: by then every result the window operator produced before them has arrived
 * (results travel ahead of that watermark on the same channel), whatever the channel order. Events
 * older than the correction horizon are counted and dropped.
 *
 * <p>Session windows fire exactly once inside Flink (allowed lateness 0, see WindowFeaturesJob):
 * with a positive lateness Flink re-fires a merged session without retracting the sessions it
 * absorbed, and a late event can merge a session Flink has already purged with one it still holds,
 * so a later result is not a superset of an earlier one. Firing once makes every operator result
 * final and disjoint; the corrector applies all later events additively and labels them a late
 * update (within the configured allowed lateness) or a correction (beyond it). Flink's session
 * results are therefore disjoint from each other and from the late events, so the merge is additive
 * and exact; a published session is kept for the session retention so that a session Flink is still
 * growing can merge with it whenever it fires.
 */
public class Corrector extends KeyedCoProcessFunction<String, WindowResult, WinIn, FeatureUpdate> {
  private static final long serialVersionUID = 1L;

  private final WindowDef def;
  private final long horizonMs;
  private final long sessionRetentionMs;
  private final boolean merging;
  private final boolean ratio;

  private transient MapState<String, long[]> op; // id -> {start, end, count, sum}
  private transient MapState<String, long[]> late; // non-merging: id -> {start, end, count, sum}
  private transient MapState<Long, List<long[]>> lateEvents; // sessions: ts -> [{ts, value}]
  private transient MapState<String, long[]> published; // id -> {start, end, count, sum, rev}
  private transient MapState<Long, List<WinIn>> pending; // apply-at watermark -> late events
  private transient ValueState<String[]> ids; // {entity, sub}
  private transient Counter corrections;
  private transient Counter beyondHorizon;

  /**
   * @param horizonMs late events older than this (after their window) are dropped
   * @param sessionRetentionMs how long a published session is kept beyond the horizon: a session
   *     extended by corrections can touch a session Flink is still growing (a long hospital stay),
   *     and the two merge only here, whenever that one fires
   */
  public Corrector(WindowDef def, long horizonMs, long sessionRetentionMs) {
    this.def = def;
    this.horizonMs = horizonMs;
    this.sessionRetentionMs = sessionRetentionMs;
    this.merging = "session".equals(def.kind);
    this.ratio = "ratio".equals(def.value);
  }

  @Override
  public void open(OpenContext ctx) {
    TypeInformation<long[]> la = TypeInformation.of(long[].class);
    op = getRuntimeContext().getMapState(new MapStateDescriptor<>("op", Types.STRING, la));
    late = getRuntimeContext().getMapState(new MapStateDescriptor<>("late", Types.STRING, la));
    lateEvents =
        getRuntimeContext()
            .getMapState(new MapStateDescriptor<>("late-events", Types.LONG, Types.LIST(la)));
    published =
        getRuntimeContext().getMapState(new MapStateDescriptor<>("published", Types.STRING, la));
    pending =
        getRuntimeContext()
            .getMapState(
                new MapStateDescriptor<>(
                    "pending", Types.LONG, Types.LIST(TypeInformation.of(WinIn.class))));
    ids =
        getRuntimeContext()
            .getState(new ValueStateDescriptor<>("ids", TypeInformation.of(String[].class)));
    corrections = getRuntimeContext().getMetricGroup().counter("corrections");
    beyondHorizon = getRuntimeContext().getMetricGroup().counter("lateBeyondHorizon");
  }

  static String id(long start, long end) {
    return start + "|" + end;
  }

  // ------------------------------------------------------------------ input 1: window results
  @Override
  public void processElement1(WindowResult r, Context ctx, Collector<FeatureUpdate> out)
      throws Exception {
    rememberIds(r.entity, r.sub);
    op.put(id(r.start, r.end), new long[] {r.start, r.end, r.count, r.sum});
    ctx.timerService()
        .registerEventTimeTimer(r.end - 1 + horizonMs + (merging ? sessionRetentionMs : 0));
    publish(ctx, out, false);
  }

  // ------------------------------------------------------------------ input 2: too-late events
  @Override
  public void processElement2(WinIn e, Context ctx, Collector<FeatureUpdate> out) throws Exception {
    rememberIds(e.entity, e.sub);
    long applyAt = e.wmAtArrival;
    if (applyAt <= ctx.timerService().currentWatermark()) {
      publish(ctx, out, apply(e, ctx));
      return;
    }
    List<WinIn> w = pending.get(applyAt);
    w = w == null ? new ArrayList<>() : new ArrayList<>(w);
    w.add(e);
    pending.put(applyAt, w);
    ctx.timerService().registerEventTimeTimer(applyAt);
  }

  /** Applies a too-late event; true if it is beyond the allowed lateness (a correction). */
  private boolean apply(WinIn e, Context ctx) throws Exception {
    long value = ratio ? e.numer : e.amount;
    if (merging) {
      long maxTs = e.ts + def.gapMs - 1;
      if (maxTs + horizonMs <= e.wmAtArrival) {
        beyondHorizon.inc();
        return false;
      }
      List<long[]> l = lateEvents.get(e.ts);
      l = l == null ? new ArrayList<>() : new ArrayList<>(l);
      l.add(new long[] {e.ts, value});
      lateEvents.put(e.ts, l);
      ctx.timerService().registerEventTimeTimer(maxTs + horizonMs + sessionRetentionMs);
      boolean beyond = maxTs + def.allowedLatenessMs <= e.wmAtArrival;
      if (beyond) {
        corrections.inc();
      }
      return beyond;
    }
    for (long start : e.deadStarts) {
      long end = start + def.sizeMs;
      if (end - 1 + horizonMs <= e.wmAtArrival) {
        beyondHorizon.inc();
        continue;
      }
      String k = id(start, end);
      long[] l = late.get(k);
      l = l == null ? new long[] {start, end, 0, 0} : l.clone();
      l[2] += 1;
      l[3] += value;
      late.put(k, l);
      corrections.inc();
      ctx.timerService().registerEventTimeTimer(end - 1 + horizonMs);
    }
    return true; // the router only sends events whose windows are past the allowed lateness
  }

  // ------------------------------------------------------------------ the merged view
  private Map<String, long[]> view() throws Exception {
    Map<String, long[]> v = new HashMap<>();
    if (!merging) {
      for (Map.Entry<String, long[]> e : op.entries()) {
        v.put(e.getKey(), e.getValue().clone());
      }
      for (Map.Entry<String, long[]> e : late.entries()) {
        long[] l = e.getValue();
        long[] cur = v.get(e.getKey());
        if (cur == null) {
          v.put(e.getKey(), l.clone());
        } else {
          cur[2] += l[2];
          cur[3] += l[3];
        }
      }
      return v;
    }
    // sessions: merge operator sessions with each late event's [t, t + gap), as Flink would
    List<long[]> intervals = new ArrayList<>();
    for (long[] w : op.values()) {
      intervals.add(w.clone());
    }
    for (List<long[]> evs : lateEvents.values()) {
      for (long[] ev : evs) {
        intervals.add(new long[] {ev[0], ev[0] + def.gapMs, 1, ev[1]});
      }
    }
    intervals.sort(Comparator.comparingLong((long[] w) -> w[0]).thenComparingLong(w -> w[1]));
    long[] cur = null;
    for (long[] w : intervals) {
      if (cur != null && WindowMath.intersects(cur[0], cur[1], w[0], w[1])) {
        cur[1] = Math.max(cur[1], w[1]);
        cur[2] += w[2];
        cur[3] += w[3];
      } else {
        if (cur != null) {
          v.put(id(cur[0], cur[1]), cur);
        }
        cur = w.clone();
      }
    }
    if (cur != null) {
      v.put(id(cur[0], cur[1]), cur);
    }
    return v;
  }

  private void publish(Context ctx, Collector<FeatureUpdate> out, boolean correction)
      throws Exception {
    Map<String, long[]> v = view();
    for (Map.Entry<String, long[]> e : v.entrySet()) {
      long[] now = e.getValue();
      long[] prev = published.get(e.getKey());
      if (prev != null && prev[2] == now[2] && prev[3] == now[3]) {
        continue;
      }
      int rev = prev == null ? 0 : (int) prev[4] + 1;
      published.put(e.getKey(), new long[] {now[0], now[1], now[2], now[3], rev});
      out.collect(update(ctx.getCurrentKey(), now[0], now[1], now[2], now[3], rev, correction));
    }
    if (merging) {
      List<String> gone = new ArrayList<>();
      for (Map.Entry<String, long[]> e : published.entries()) {
        if (e.getValue()[2] > 0 && !v.containsKey(e.getKey())) {
          gone.add(e.getKey());
        }
      }
      for (String k : gone) {
        long[] p = published.get(k);
        int rev = (int) p[4] + 1;
        published.put(k, new long[] {p[0], p[1], 0, 0, rev});
        out.collect(update(ctx.getCurrentKey(), p[0], p[1], 0, 0, rev, correction));
      }
    }
  }

  private FeatureUpdate update(
      String key, long start, long end, long count, long sum, int rev, boolean correction)
      throws Exception {
    String[] id = ids.value();
    FeatureUpdate u = new FeatureUpdate();
    u.feature = def.name;
    u.featureVersion = def.version;
    u.entity = id[0];
    u.sub = id[1];
    u.featureKey = def.name + "|" + id[0] + (id[1] == null ? "" : "|" + id[1]);
    u.partialKey = key;
    u.windowKind = WindowMath.kind(def);
    u.start = start;
    u.end = end;
    u.count = count;
    u.sum = sum;
    u.value = value(def, count, sum);
    u.revision = rev;
    u.isCorrection = correction;
    u.emittedAt = System.currentTimeMillis();
    return u;
  }

  /** The published value: count, sum, mean (sum / count) or ratio (matches / count). */
  public static Double value(WindowDef def, long count, long sum) {
    if (count == 0) {
      return null;
    }
    return switch (def.value) {
      case "count" -> (double) count;
      case "sum" -> (double) sum;
      default -> (double) sum / count; // mean, ratio
    };
  }

  private void rememberIds(String entity, String sub) throws Exception {
    if (ids.value() == null) {
      ids.update(new String[] {entity, sub});
    }
  }

  // ------------------------------------------------------------------ timers
  @Override
  public void onTimer(long ts, OnTimerContext ctx, Collector<FeatureUpdate> out) throws Exception {
    List<WinIn> due = pending.get(ts);
    if (due != null) {
      pending.remove(ts);
      boolean correction = false;
      for (WinIn e : due) {
        correction |= apply(e, ctx);
      }
      publish(ctx, out, correction);
    }
    // forget windows past the correction horizon (sessions: plus their retention)
    long limit = ts - horizonMs + 1; // windows with end <= limit are done
    if (merging) {
      limit -= sessionRetentionMs;
      // a merged session is forgotten as a whole: dropping one of its parts early would
      // change (truncate) a session that is still within the horizon
      for (long[] w : view().values()) {
        if (w[1] <= limit) {
          removeWithin(op, w[0], w[1]);
          List<Long> evs = new ArrayList<>();
          for (Long t : lateEvents.keys()) {
            if (t >= w[0] && t < w[1]) {
              evs.add(t);
            }
          }
          for (Long t : evs) {
            lateEvents.remove(t);
          }
        }
      }
    } else {
      removeOlder(op, limit);
      removeOlder(late, limit);
    }
    removeOlder(published, limit);
  }

  private static void removeWithin(MapState<String, long[]> m, long start, long end)
      throws Exception {
    List<String> old = new ArrayList<>();
    for (Map.Entry<String, long[]> e : m.entries()) {
      if (e.getValue()[0] >= start && e.getValue()[1] <= end) {
        old.add(e.getKey());
      }
    }
    for (String k : old) {
      m.remove(k);
    }
  }

  private static void removeOlder(MapState<String, long[]> m, long limit) throws Exception {
    List<String> old = new ArrayList<>();
    for (Map.Entry<String, long[]> e : m.entries()) {
      if (e.getValue()[1] <= limit) {
        old.add(e.getKey());
      }
    }
    for (String k : old) {
      m.remove(k);
    }
  }
}
