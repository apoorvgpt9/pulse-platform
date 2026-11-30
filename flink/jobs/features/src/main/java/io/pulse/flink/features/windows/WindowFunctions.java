package io.pulse.flink.features.windows;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Incremental aggregation (exact integers) and the window result with its firing number. */
public final class WindowFunctions {
  private WindowFunctions() {}

  /** Accumulator: count, integer sum (paise, or numerator matches), and the entity ids. */
  public static class Acc {
    public long count;
    public long sum;
    public String entity;
    public String sub;

    public Acc() {}
  }

  /** count / sum / mean / ratio all reduce to (count, sum). */
  public static final class Agg implements AggregateFunction<WinIn, Acc, Acc> {
    private static final long serialVersionUID = 1L;
    private final boolean ratio;

    public Agg(boolean ratio) {
      this.ratio = ratio;
    }

    @Override
    public Acc createAccumulator() {
      return new Acc();
    }

    @Override
    public Acc add(WinIn e, Acc a) {
      a.count++;
      a.sum += ratio ? e.numer : e.amount;
      a.entity = e.entity;
      a.sub = e.sub;
      return a;
    }

    @Override
    public Acc getResult(Acc a) {
      return a;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
      Acc m = new Acc();
      m.count = a.count + b.count;
      m.sum = a.sum + b.sum;
      m.entity = a.entity != null ? a.entity : b.entity;
      m.sub = a.sub != null ? a.sub : b.sub;
      return m;
    }
  }

  /**
   * Emits each firing of a window; firing 0 is on time, later ones are allowed-late updates. Flink
   * forbids per-window state for merging (session) windows, so their firing is -1 (unknown); the
   * corrector numbers revisions for every kind.
   */
  public static final class Emit
      extends ProcessWindowFunction<Acc, WindowResult, String, TimeWindow> {
    private static final long serialVersionUID = 1L;
    private static final ValueStateDescriptor<Integer> FIRINGS =
        new ValueStateDescriptor<>("firings", Types.INT);
    private final boolean merging;

    public Emit(boolean merging) {
      this.merging = merging;
    }

    @Override
    public void process(String key, Context ctx, Iterable<Acc> accs, Collector<WindowResult> out)
        throws Exception {
      Acc a = accs.iterator().next();
      int firing = -1;
      if (!merging) {
        ValueState<Integer> firings = ctx.windowState().getState(FIRINGS);
        Integer n = firings.value();
        firing = n == null ? 0 : n + 1;
        firings.update(firing);
      }
      WindowResult r = new WindowResult();
      r.key = key;
      r.entity = a.entity;
      r.sub = a.sub;
      r.start = ctx.window().getStart();
      r.end = ctx.window().getEnd();
      r.count = a.count;
      r.sum = a.sum;
      r.firing = firing;
      out.collect(r);
    }

    @Override
    public void clear(Context ctx) throws Exception {
      if (!merging) {
        ctx.windowState().getState(FIRINGS).clear();
      }
    }
  }
}
