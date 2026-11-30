package io.pulse.flink.features;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulse.flink.common.FeatureSet;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

class PitFeaturesTest {
  static final long DAY = 86_400_000L;
  static final long T0 = 1_793_000_000_000L;
  final FeatureSet fs = FeatureSet.bundled("core.yaml");

  static In req(
      String id, String member, String hospital, String type, long eventTime, long ingest) {
    In e = new In();
    e.src = In.VALIDATED;
    e.requestId = id;
    e.admissionId = "A-" + id;
    e.memberToken = member;
    e.hospitalId = hospital;
    e.city = "Pune";
    e.procedureCode = "PROC-1";
    e.requestType = type;
    e.eventTime = eventTime;
    e.ingest = ingest;
    e.visibleAt = ingest + 1000;
    e.rank = 2;
    e.partition = 0;
    e.offset = ingest; // monotonic stand-in
    e.amount = 100_000_00L;
    e.phoneToken = "ph-" + member;
    e.addressToken = "ad-" + member;
    e.roomCategory = "PRIVATE";
    e.roomCap = "SEMI_PRIVATE";
    e.policyFound = true;
    e.sumInsuredPaise = 500_000_00L;
    e.siUtilisedPaise = 100_000_00L;
    return e;
  }

  @Test
  void visibilityIsTheIngestOrderPlusLag() {
    In q = req("q", "m", "H1", "INITIAL", T0, T0 + 5_000);
    In before = req("a", "m", "H1", "INITIAL", T0 - DAY, T0 + 3_999); // visible at T0 + 4,999
    In within = req("b", "m", "H1", "INITIAL", T0 - DAY, T0 + 4_500); // visible at T0 + 5,500
    assertThat(before.visibleTo(q)).isTrue();
    assertThat(within.visibleTo(q)).as("ingested less than the lag before q").isFalse();
    In tie = req("c", "m", "H1", "INITIAL", T0 - DAY, T0 + 4_000); // visible at exactly q's ingest
    tie.rank = 1; // stay.events rank: wins the tie
    assertThat(tie.visibleTo(q)).isTrue();
    tie.rank = 2;
    tie.partition = 1; // same rank, higher partition: after q
    assertThat(tie.visibleTo(q)).isFalse();
  }

  @Test
  void windowsAreTrailingInEventTime() {
    FeatureSet.Feature f7 = fs.features.get(fs.indexOf("member_admissions_7d"));
    In q = req("q", "m", "H1", "INITIAL", T0, T0);
    List<In> vis = new ArrayList<>();
    vis.add(req("a", "m", "H1", "INITIAL", T0 - 7 * DAY, 0)); // on the boundary: in
    vis.add(req("b", "m", "H1", "INITIAL", T0 - 7 * DAY - 1, 0)); // just outside
    vis.add(req("c", "m", "H1", "ENHANCEMENT", T0 - DAY, 0)); // filtered by `where`
    vis.add(req("d", "m", "H1", "INITIAL", T0 + 1, 0)); // event time after t (skew): out
    assertThat(PitFeatures.eval(f7, q, vis)).isEqualTo(1.0);
  }

  @Test
  void openStaysElsewhereAndRingCounts() {
    FeatureSet.Feature open = fs.features.get(fs.indexOf("member_open_stays_elsewhere"));
    FeatureSet.Feature ring = fs.features.get(fs.indexOf("ring_phone_other_members_90d"));
    In q = req("q", "m", "H1", "INITIAL", T0, T0);
    In other = req("o", "m", "H2", "INITIAL", T0 - DAY, 0);
    In discharged = req("x", "m", "H3", "INITIAL", T0 - 2 * DAY, 0);
    In dis = req("x2", "m", "H3", "DISCHARGE", T0 - DAY, 0);
    dis.admissionId = discharged.admissionId;
    assertThat(PitFeatures.eval(open, q, List.of(other, discharged, dis))).isEqualTo(1.0);
    In r1 = req("r1", "m2", "H9", "INITIAL", T0 - DAY, 0);
    In r2 = req("r2", "m3", "H9", "INITIAL", T0 - DAY, 0);
    In r3 = req("r3", "m2", "H9", "ENHANCEMENT", T0 - DAY, 0);
    In self = req("s", "m", "H9", "INITIAL", T0 - DAY, 0);
    assertThat(PitFeatures.eval(ring, q, List.of(r1, r2, r3, self))).isEqualTo(2.0);
  }

  @Test
  void requestAndDerivedFeatures() {
    In q = req("q", "m", "H1", "INITIAL", T0, T0);
    q.policyStartDate = T0 - 10 * DAY;
    assertThat(
            PitFeatures.request(fs.features.get(fs.indexOf("member_days_since_policy_start")), q))
        .isEqualTo(10.0);
    assertThat(PitFeatures.request(fs.features.get(fs.indexOf("request_room_over_cap")), q))
        .isEqualTo(1.0);
    assertThat(
            PitFeatures.request(fs.features.get(fs.indexOf("request_estimate_to_si_remaining")), q))
        .isEqualTo(0.25);
    q.roomCategory = "ICU";
    assertThat(PitFeatures.request(fs.features.get(fs.indexOf("request_room_over_cap")), q))
        .isEqualTo(0.0);
  }

  @Test
  void medianIsDeterministicAndClose() {
    FeatureSet.Feature med = fs.features.get(fs.indexOf("city_median_estimate_proc_30d_inr"));
    In q = req("q", "m", "H1", "INITIAL", T0, T0 + 10_000_000);
    List<In> vis = new ArrayList<>();
    for (int i = 0; i < 1001; i++) {
      In x = req("x" + i, "m" + i, "H" + (i % 7), "INITIAL", T0 - DAY, T0 + i);
      x.amount = ((i * 7919L) % 1001) * 100; // a permutation of 0..1000 (x100 paise)
      vis.add(x);
    }
    Double a = PitFeatures.eval(med, q, vis);
    java.util.Collections.reverse(vis);
    Double b = PitFeatures.eval(med, q, vis);
    assertThat(a).as("insertion follows visibility order, not list order").isEqualTo(b);
    assertThat(a).isBetween(480.0, 520.0); // exact median is 500.00 INR; rank error <= 0.02
  }

  @Test
  void requestWaitsForTheWatermarkAndLateInputsAreCounted() throws Exception {
    KeyedOneInputStreamOperatorTestHarness<String, In, Part> h =
        ProcessFunctionTestHarnesses.forKeyedProcessFunction(
            new EntityFunction(fs, "member"), e -> e.key, TypeInformation.of(String.class));
    In old = req("a", "m", "H1", "INITIAL", T0 - DAY, T0 - 60_000);
    old.key = "m";
    old.observe = true;
    h.processElement(new StreamRecord<>(old, old.visibleAt));
    In q = req("q", "m", "H1", "INITIAL", T0, T0);
    q.key = "m";
    q.query = true;
    q.observe = true;
    h.processWatermark(new Watermark(T0 - 1));
    h.processElement(new StreamRecord<>(q, q.visibleAt));
    assertThat(h.extractOutputValues())
        .as("waits until the watermark reaches its ingest")
        .isEmpty();
    h.processWatermark(new Watermark(T0));
    List<Part> parts = h.extractOutputValues();
    assertThat(parts).hasSize(1);
    assertThat(
            parts.get(0)
                .values[
                fs.featuresOf("member")
                    .indexOf(fs.features.get(fs.indexOf("member_admissions_30d")))])
        .isEqualTo(1.0);
    assertThat(parts.get(0).late).isZero();
    // an input arriving after the watermark passed its visibility time is a late visibility
    // exception
    In late = req("b", "m", "H1", "INITIAL", T0 - DAY, T0 - 5_000);
    late.key = "m";
    late.observe = true;
    h.processElement(new StreamRecord<>(late, late.visibleAt));
    In q2 = req("q2", "m", "H1", "INITIAL", T0 + 10, T0 + 10);
    q2.key = "m";
    q2.query = true;
    h.processWatermark(new Watermark(T0 + 10));
    h.processElement(new StreamRecord<>(q2, q2.visibleAt));
    List<Part> after = h.extractOutputValues();
    assertThat(after.get(after.size() - 1).late).isEqualTo(1);
    h.close();
  }
}
