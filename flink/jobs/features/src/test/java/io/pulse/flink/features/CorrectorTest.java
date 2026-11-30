package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.WindowDef;
import io.pulse.flink.features.windows.Corrector;
import io.pulse.flink.features.windows.FeatureUpdate;
import io.pulse.flink.features.windows.WinIn;
import io.pulse.flink.features.windows.WindowResult;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

class CorrectorTest {
  static final long H = 3_600_000L;
  final FeatureSet fs = FeatureSet.bundled("core.yaml");

  KeyedTwoInputStreamOperatorTestHarness<String, WindowResult, WinIn, FeatureUpdate> harness(
      WindowDef w) throws Exception {
    var h =
        ProcessFunctionTestHarnesses.forKeyedCoProcessFunction(
            new Corrector(w, fs.correctionHorizonMs, fs.sessionRetentionMs),
            r -> r.key,
            e -> e.key,
            TypeInformation.of(String.class));
    return h;
  }

  static WindowResult result(String key, long start, long end, long count, long sum) {
    WindowResult r = new WindowResult();
    r.key = key;
    r.entity = key;
    r.start = start;
    r.end = end;
    r.count = count;
    r.sum = sum;
    return r;
  }

  static WinIn late(String key, long ts, long amount, long wmAtArrival, long... deadStarts) {
    WinIn e = new WinIn();
    e.key = key;
    e.entity = key;
    e.ts = ts;
    e.amount = amount;
    e.wmAtArrival = wmAtArrival;
    e.deadStarts = deadStarts.length == 0 ? null : deadStarts;
    return e;
  }

  /** Latest revision per window (count > 0), as a consumer of the compacted topic sees it. */
  static Map<String, FeatureUpdate> latest(List<FeatureUpdate> us) {
    Map<String, FeatureUpdate> m = new HashMap<>();
    for (FeatureUpdate u : us) {
      String k = u.featureKey + "|" + u.start + "|" + u.end;
      if (!m.containsKey(k) || m.get(k).revision < u.revision) {
        m.put(k, u);
      }
    }
    m.values().removeIf(u -> u.count == 0);
    return m;
  }

  @Test
  void lateEventCorrectsTheWindowEvenIfItOvertakesTheResult() throws Exception {
    WindowDef w = fs.window("hospital_interim_billed_1h");
    var h = harness(w);
    long start = 1800_000L; // IST-aligned hour
    long end = start + H;
    long wmLate = end - 1 + w.allowedLatenessMs + 10;
    // the late event arrives first (another channel was faster) ...
    h.processElement2(new StreamRecord<>(late("H1#0", start + 5, 700, wmLate, start), start + 5));
    assertThat(h.extractOutputValues()).isEmpty();
    // ... the window's result arrives, then the watermark that the late event was found at
    h.processElement1(new StreamRecord<>(result("H1#0", start, end, 3, 3000), end - 1));
    h.processBothWatermarks(new Watermark(wmLate));
    Map<String, FeatureUpdate> m = latest(h.extractOutputValues());
    assertThat(m).hasSize(1);
    FeatureUpdate u = m.values().iterator().next();
    assertThat(u.count).isEqualTo(4);
    assertThat(u.sum).isEqualTo(3700);
    assertThat(u.revision).isEqualTo(1);
    assertThat(u.isCorrection).isTrue();
    h.close();
  }

  @Test
  void lateEventMergesSessionsAndRetractsTheOldOnes() throws Exception {
    WindowDef w = fs.window("admission_stay_session");
    long gap = w.gapMs;
    var h = harness(w);
    // two sessions [0, gap) and [gap+H, 2gap+H): a late event at gap - 10 min bridges them
    h.processElement1(new StreamRecord<>(result("A1", 0, gap, 2, 0), gap - 1));
    h.processElement1(
        new StreamRecord<>(result("A1", gap + H, 2 * gap + H, 3, 0), 2 * gap + H - 1));
    long wm = 2 * gap + H + w.allowedLatenessMs;
    h.processBothWatermarks(new Watermark(wm));
    h.processElement2(new StreamRecord<>(late("A1", gap - 600_000L, 0, wm), gap - 600_000L));
    Map<String, FeatureUpdate> m = latest(h.extractOutputValues());
    assertThat(m).hasSize(1);
    FeatureUpdate merged = m.values().iterator().next();
    assertThat(merged.start).isZero();
    assertThat(merged.end).isEqualTo(2 * gap + H);
    assertThat(merged.count).isEqualTo(6);
    assertThat(merged.isCorrection).isTrue();
    h.close();
  }

  @Test
  void lateSessionEventWithinTheLatenessIsAnUpdateNotACorrection() throws Exception {
    WindowDef w = fs.window("admission_stay_session");
    long gap = w.gapMs;
    var h = harness(w);
    h.processElement1(new StreamRecord<>(result("A1", 0, gap, 1, 0), gap - 1));
    long wm = gap + 5 * 60_000L; // 5 minutes after the session closed (allowed lateness: 15)
    h.processBothWatermarks(new Watermark(wm));
    h.processElement2(new StreamRecord<>(late("A1", gap - 60_000L, 0, wm), gap - 60_000L));
    Map<String, FeatureUpdate> m = latest(h.extractOutputValues());
    assertThat(m).hasSize(1);
    FeatureUpdate u = m.values().iterator().next();
    assertThat(u.end).isEqualTo(2 * gap - 60_000L);
    assertThat(u.count).isEqualTo(2);
    assertThat(u.isCorrection).isFalse();
    h.close();
  }
}
