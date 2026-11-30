package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.WindowDef;
import io.pulse.flink.features.windows.Router;
import io.pulse.flink.features.windows.WinIn;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class RouterTest {
  static final long H = 3_600_000L;
  static final long T0 = 1_793_557_800_000L; // an IST midnight: hourly windows start here
  final FeatureSet fs = FeatureSet.bundled("core.yaml");

  KeyedOneInputStreamOperatorTestHarness<String, WinIn, WinIn> harness(WindowDef w)
      throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<>(
        new Router(w, fs.timezoneOffsetMs), e -> e.key, Types.STRING);
  }

  static WinIn event(long ts) {
    WinIn e = new WinIn();
    e.key = "H1";
    e.entity = "H1";
    e.ts = ts;
    return e;
  }

  static List<WinIn> late(KeyedOneInputStreamOperatorTestHarness<String, WinIn, WinIn> h) {
    List<WinIn> out = new ArrayList<>();
    var q = h.getSideOutput(Router.LATE);
    if (q != null) {
      q.forEach(r -> out.add(r.getValue()));
    }
    return out;
  }

  @Test
  void tumblingEventPastTheLatenessGoesOnlyToTheCorrector() throws Exception {
    WindowDef w = fs.window("hospital_requests_1h");
    var h = harness(w);
    h.open();
    h.processWatermark(new Watermark(T0 + H - 1 + w.allowedLatenessMs)); // [T0, T0+1h) is purged
    h.processElement(new StreamRecord<>(event(T0 + 10), T0 + 10));
    assertThat(h.extractOutputValues()).isEmpty();
    assertThat(late(h))
        .singleElement()
        .satisfies(e -> assertThat(e.deadStarts).containsExactly(T0));
    h.close();
  }

  @Test
  void slidingEventLateForSomeWindowsIsSplit() throws Exception {
    WindowDef w = fs.window("hospital_avg_estimate_proc_24h");
    var h = harness(w);
    h.open();
    h.processWatermark(
        new Watermark(T0 + H - 1 + w.allowedLatenessMs)); // only the oldest is purged
    h.processElement(new StreamRecord<>(event(T0 + 10), T0 + 10));
    assertThat(h.extractOutputValues()).as("the open windows still take it").hasSize(1);
    assertThat(late(h))
        .singleElement()
        .satisfies(e -> assertThat(e.deadStarts).containsExactly(T0 + H - 24 * H));
    h.close();
  }

  @Test
  void afterARestoreWindowsPurgedBeforeTheSavepointStayPurged() throws Exception {
    WindowDef w = fs.window("hospital_requests_1h");
    var h1 = harness(w);
    h1.open();
    h1.processWatermark(new Watermark(T0 + 3 * H));
    OperatorSubtaskState snapshot = h1.snapshot(1L, 1L);
    h1.close();

    var h2 = harness(w); // the upgraded job: its watermark starts again from nothing
    h2.initializeState(snapshot);
    h2.open();
    h2.processElement(new StreamRecord<>(event(T0 + 10), T0 + 10)); // [T0, T0+1h) purged before
    h2.processElement(new StreamRecord<>(event(T0 + 3 * H + 10), T0 + 3 * H + 10)); // still open
    assertThat(h2.extractOutputValues()).extracting(e -> e.ts).containsExactly(T0 + 3 * H + 10);
    assertThat(late(h2)).singleElement().satisfies(e -> assertThat(e.ts).isEqualTo(T0 + 10));
    h2.close();
  }

  @Test
  void afterARestoreALateSessionEventIsDiverted() throws Exception {
    WindowDef w = fs.window("admission_stay_session");
    var h1 = harness(w);
    h1.open();
    h1.processWatermark(new Watermark(T0 + 10 * H));
    OperatorSubtaskState snapshot = h1.snapshot(1L, 1L);
    h1.close();
    var h2 = harness(w);
    h2.initializeState(snapshot);
    h2.open();
    h2.processElement(new StreamRecord<>(event(T0 + H), T0 + H)); // its [t, t + 4h) ended before
    h2.processElement(new StreamRecord<>(event(T0 + 9 * H), T0 + 9 * H)); // its session is open
    assertThat(h2.extractOutputValues()).extracting(e -> e.ts).containsExactly(T0 + 9 * H);
    assertThat(late(h2)).extracting(e -> e.ts).containsExactly(T0 + H);
    h2.close();
  }
}
