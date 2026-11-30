package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulse.flink.common.IngestWatermarks;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.util.clock.ManualClock;
import org.junit.jupiter.api.Test;

class IngestWatermarksTest {
  static final class Out implements WatermarkOutput {
    final List<Long> marks = new ArrayList<>();

    @Override
    public void emitWatermark(Watermark w) {
      marks.add(w.getTimestamp());
    }

    @Override
    public void markIdle() {}

    @Override
    public void markActive() {}

    long last() {
      return marks.isEmpty() ? Long.MIN_VALUE : marks.get(marks.size() - 1);
    }
  }

  final ManualClock activity = new ManualClock();
  final long[] wall = {1_000_000L};

  IngestWatermarks<String> gen(boolean live) {
    // lag 1 s, wall-clock lag 250 ms, idle after 500 ms
    return new IngestWatermarks<>(1000, 250, 500, live, activity, () -> wall[0]);
  }

  @Test
  void busyPartitionFollowsItsRecords() {
    IngestWatermarks<String> g = gen(true);
    Out out = new Out();
    g.onEvent("a", 1_000_500L, out);
    g.onPeriodicEmit(out);
    assertThat(out.last()).isEqualTo(1_000_499L);
  }

  @Test
  void caughtUpPartitionAdvancesWithTheWallClock() {
    IngestWatermarks<String> g = gen(true);
    Out out = new Out();
    g.onEvent("a", wall[0] - 100 + 1000, out); // ingested 100 ms ago (+1 s lag): fresh, caught up
    activity.advanceTime(java.time.Duration.ofMillis(600));
    wall[0] += 600;
    g.onPeriodicEmit(out);
    // complete up to now - 250 ms, in the visibility domain (+ lag)
    assertThat(out.last()).isEqualTo(wall[0] - 250 + 1000 - 1);
  }

  @Test
  void aPartitionWorkingThroughABacklogIsNotAdvanced() {
    IngestWatermarks<String> g = gen(true);
    Out out = new Out();
    g.onEvent("a", 990_000L, out); // ingested 11 s before it was read: a backlog
    activity.advanceTime(java.time.Duration.ofMillis(600));
    wall[0] += 600;
    g.onPeriodicEmit(out);
    assertThat(out.last()).as("waits for its own records").isEqualTo(989_999L);
  }

  @Test
  void anEmptyPartitionAdvancesAfterALongerSilence() {
    IngestWatermarks<String> g = gen(true);
    Out out = new Out();
    activity.advanceTime(java.time.Duration.ofMillis(600));
    g.onPeriodicEmit(out);
    assertThat(out.marks).isEmpty();
    activity.advanceTime(java.time.Duration.ofMillis(IngestWatermarks.NEVER_SEEN_IDLE_MS));
    g.onPeriodicEmit(out);
    assertThat(out.last()).isEqualTo(wall[0] - 250 + 1000 - 1);
  }

  @Test
  void backpressureIsNotSilence() {
    IngestWatermarks<String> g = gen(true);
    Out out = new Out();
    g.onEvent("a", 990_000L, out);
    wall[0] += 60_000; // a minute of wall time, but the input was blocked (activity clock paused)
    g.onPeriodicEmit(out);
    assertThat(out.last()).isEqualTo(989_999L);
  }

  @Test
  void boundedReplayNeverUsesTheWallClock() {
    IngestWatermarks<String> g = gen(false);
    Out out = new Out();
    g.onEvent("a", 990_000L, out);
    activity.advanceTime(java.time.Duration.ofSeconds(10));
    g.onPeriodicEmit(out);
    assertThat(out.last()).isEqualTo(989_999L);
  }
}
