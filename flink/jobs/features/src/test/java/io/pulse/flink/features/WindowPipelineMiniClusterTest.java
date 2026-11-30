package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.FeatureSet.WindowDef;
import io.pulse.flink.features.windows.Corrector;
import io.pulse.flink.features.windows.FeatureUpdate;
import io.pulse.flink.features.windows.WindowMath;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * S2 on a Flink MiniCluster: every window feature, after corrections, equals a batch recomputation
 * over the same events, although the events arrive out of order, late within the allowed lateness,
 * and later still (outage batches hours late, beyond the lateness: corrections).
 */
class WindowPipelineMiniClusterTest {
  @RegisterExtension
  static final MiniClusterExtension CLUSTER =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(2)
              .build());

  static final long MIN = 60_000L;
  static final long H = 60 * MIN;
  static final long T0 = 1_793_557_800_000L; // an IST midnight
  final FeatureSet fs = FeatureSet.bundled("core.yaml");

  /** Punctuated bounded-out-of-orderness watermarks: lateness is decided by arrival order. */
  static WatermarkStrategy<In> punctuated(long boundMs) {
    return WatermarkStrategy.<In>forGenerator(ctx ->
            new WatermarkGenerator<In>() {
              long max = Long.MIN_VALUE + boundMs + 1;

              @Override
              public void onEvent(In e, long ts, WatermarkOutput out) {
                max = Math.max(max, ts);
                out.emitWatermark(new Watermark(max - boundMs - 1));
              }

              @Override
              public void onPeriodicEmit(WatermarkOutput out) {}
            })
        .withTimestampAssigner((e, ts) -> e.eventTime);
  }

  /** Events of one source in delivery order: jitter, reorder, and a few outage batches. */
  static List<In> events(byte src, int n, long seed) {
    Random r = new Random(seed);
    List<In> evs = new ArrayList<>();
    List<Long> deliver = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      In e = new In();
      e.src = src;
      e.requestId = "E" + src + "-" + i;
      e.hospitalId = "H" + r.nextInt(4);
      e.admissionId = "A" + r.nextInt(600); // sparse enough that sessions (4 h gap) close
      e.procedureCode = "PROC-" + r.nextInt(2);
      e.eventType = r.nextInt(3) == 0 ? "VITALS" : "INTERIM_BILL";
      e.requestType = r.nextInt(4) == 0 ? "ENHANCEMENT" : "INITIAL";
      e.isFinal = r.nextInt(5) != 0;
      e.outcome = r.nextInt(3) == 0 ? "PEND" : "APPROVE";
      e.amount = 1000L + r.nextInt(100_000);
      e.eventTime = T0 + (long) (r.nextDouble() * 48 * H);
      long d = e.eventTime + r.nextInt(3 * (int) MIN);
      double p = r.nextDouble();
      if (p < 0.05) {
        d += 10 * MIN + r.nextInt(10 * (int) MIN); // late, mostly within the allowed lateness
      } else if (p < 0.08) {
        d += 2 * H + r.nextInt(4 * (int) H); // outage batch: beyond the allowed lateness
      }
      evs.add(e);
      deliver.add(d);
    }
    List<Integer> order = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      order.add(i);
    }
    order.sort(Comparator.comparingLong(deliver::get));
    List<In> out = new ArrayList<>();
    for (int i : order) {
      out.add(evs.get(i));
    }
    return out;
  }

  // ------------------------------------------------------------------ batch recomputation
  static Map<String, long[]> batch(WindowDef w, FeatureSet fs, List<In> all) {
    Map<String, long[]> out = new TreeMap<>();
    Map<String, List<In>> byKey = new HashMap<>();
    for (In e : all) {
      if (!Inputs.matches(w.where, e)) {
        continue;
      }
      String entity = e.field(w.key.get(0));
      String sub = w.key.size() > 1 ? e.field(w.key.get(1)) : null;
      String fk = w.name + "|" + entity + (sub == null ? "" : "|" + sub);
      byKey.computeIfAbsent(fk, k -> new ArrayList<>()).add(e);
    }
    for (Map.Entry<String, List<In>> kv : byKey.entrySet()) {
      List<In> evs = kv.getValue();
      if ("session".equals(w.kind)) {
        evs.sort(Comparator.comparingLong(e -> e.eventTime));
        long s = 0;
        long end = Long.MIN_VALUE;
        long c = 0;
        long sum = 0;
        for (In e : evs) {
          if (c > 0 && e.eventTime <= end) {
            end = Math.max(end, e.eventTime + w.gapMs);
          } else {
            if (c > 0) {
              out.put(kv.getKey() + "|" + s + "|" + end, new long[] {c, sum});
            }
            s = e.eventTime;
            end = e.eventTime + w.gapMs;
            c = 0;
            sum = 0;
          }
          c++;
          sum += value(w, e);
        }
        out.put(kv.getKey() + "|" + s + "|" + end, new long[] {c, sum});
      } else {
        for (In e : evs) {
          for (long start : WindowMath.starts(w, fs.timezoneOffsetMs, e.eventTime)) {
            long[] a =
                out.computeIfAbsent(
                    kv.getKey() + "|" + start + "|" + (start + w.sizeMs), k -> new long[2]);
            a[0]++;
            a[1] += value(w, e);
          }
        }
      }
    }
    return out;
  }

  static long value(WindowDef w, In e) {
    if ("ratio".equals(w.value)) {
      return Inputs.matches(w.numerator, e) ? 1 : 0;
    }
    return w.field == null ? 0 : e.longField(w.field);
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 7, 42})
  @SuppressWarnings("try")
  void everyWindowEqualsTheBatchRecomputationAfterCorrections(long seed) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    List<In> stays = events(In.STAY, 4000, seed);
    List<In> requests = events(In.VALIDATED, 1500, seed + 1);
    List<In> decisions = events(In.DECISION, 1500, seed + 2);
    Map<String, List<In>> bySource =
        Map.of("stay.events", stays, "preauth.validated", requests, "decisions", decisions);
    Map<String, DataStream<In>> streams = new HashMap<>();
    for (Map.Entry<String, List<In>> s : bySource.entrySet()) {
      streams.put(
          s.getKey(),
          env.fromData(In.class, s.getValue().toArray(new In[0]))
              .setParallelism(1)
              .assignTimestampsAndWatermarks(punctuated(fs.eventBoundMs))
              .setParallelism(1));
    }
    DataStream<FeatureUpdate> all = null;
    for (WindowDef w : fs.windows) {
      DataStream<FeatureUpdate> u = WindowFeaturesJob.window(streams.get(w.source), w, fs);
      all = all == null ? u : all.union(u);
    }
    List<FeatureUpdate> updates = new ArrayList<>();
    try (CloseableIterator<FeatureUpdate> it = all.executeAndCollect()) {
      it.forEachRemaining(updates::add);
    }

    Map<String, FeatureUpdate> latest = new HashMap<>();
    for (FeatureUpdate u : updates) {
      String k = u.featureKey + "|" + u.start + "|" + u.end;
      if (!latest.containsKey(k) || latest.get(k).revision < u.revision) {
        latest.put(k, u);
      }
    }
    latest.values().removeIf(u -> u.count == 0);
    for (WindowDef w : fs.windows) {
      Map<String, long[]> expected = batch(w, fs, bySource.get(w.source));
      Map<String, long[]> got = new TreeMap<>();
      long corrections = 0;
      for (FeatureUpdate u : latest.values()) {
        if (u.feature.equals(w.name)) {
          got.put(u.featureKey + "|" + u.start + "|" + u.end, new long[] {u.count, u.sum});
          assertThat(u.value).isEqualTo(Corrector.value(w, u.count, u.sum));
        }
      }
      for (FeatureUpdate u : updates) {
        if (u.feature.equals(w.name) && u.isCorrection) {
          corrections++;
        }
      }
      java.util.Set<String> missing = new java.util.TreeSet<>(expected.keySet());
      missing.removeAll(got.keySet());
      java.util.Set<String> extra = new java.util.TreeSet<>(got.keySet());
      extra.removeAll(expected.keySet());
      StringBuilder why = new StringBuilder();
      for (String k : missing) {
        why.append("\n  missing ")
            .append(k)
            .append(" ")
            .append(java.util.Arrays.toString(expected.get(k)));
      }
      for (String k : extra) {
        why.append("\n  extra   ")
            .append(k)
            .append(" ")
            .append(java.util.Arrays.toString(got.get(k)));
      }
      assertThat(missing.size() + extra.size()).as(w.name + ": the same windows" + why).isZero();
      for (String k : expected.keySet()) {
        assertThat(got.get(k)).as(w.name + " " + k).containsExactly(expected.get(k));
      }
      assertThat(corrections).as(w.name + ": the late path was exercised").isPositive();
    }
  }
}
