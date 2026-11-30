package io.pulse.flink.features.windows;

import io.pulse.flink.common.FeatureSet.WindowDef;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.WindowAssigner;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

/** Window assignment exactly as Flink's event-time assigners do it (with the IST offset). */
public final class WindowMath {
  private WindowMath() {}

  public static WindowAssigner<Object, TimeWindow> assigner(WindowDef w, long tzOffsetMs) {
    long off = w.offsetMs(tzOffsetMs);
    return switch (w.kind) {
      case "tumbling" ->
          TumblingEventTimeWindows.of(
              java.time.Duration.ofMillis(w.sizeMs), java.time.Duration.ofMillis(off));
      case "sliding" ->
          SlidingEventTimeWindows.of(
              java.time.Duration.ofMillis(w.sizeMs),
              java.time.Duration.ofMillis(w.slideMs),
              java.time.Duration.ofMillis(off));
      case "session" -> EventTimeSessionWindows.withGap(java.time.Duration.ofMillis(w.gapMs));
      default -> throw new IllegalArgumentException("unknown window kind " + w.kind);
    };
  }

  /** The starts of the (non-merging) windows an event at {@code ts} belongs to. */
  public static List<Long> starts(WindowDef w, long tzOffsetMs, long ts) {
    long off = w.offsetMs(tzOffsetMs);
    List<Long> out = new ArrayList<>();
    if ("tumbling".equals(w.kind)) {
      out.add(TimeWindow.getWindowStartWithOffset(ts, off, w.sizeMs));
    } else if ("sliding".equals(w.kind)) {
      long last = TimeWindow.getWindowStartWithOffset(ts, off, w.slideMs);
      for (long start = last; start > ts - w.sizeMs; start -= w.slideMs) {
        out.add(start);
      }
    } else {
      throw new IllegalArgumentException("sessions merge; they have no fixed starts");
    }
    return out;
  }

  /** Flink's TimeWindow.intersects: touching windows merge. */
  public static boolean intersects(long s1, long e1, long s2, long e2) {
    return s1 <= e2 && e1 >= s2;
  }

  public static String kind(WindowDef w) {
    return w.kind.toUpperCase(java.util.Locale.ROOT);
  }
}
