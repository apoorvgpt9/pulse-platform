package io.pulse.flink.policy;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TemporalPolicyFunctionTest {
  static final long DAY = 86_400_000L;
  static final String P = "P00000001";
  static final String M = "member-token-1";

  KeyedBroadcastOperatorTestHarness<String, PolicyEvent, ProviderStatus, Validated> h;

  @BeforeEach
  void setUp() throws Exception {
    h =
        ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
            new TemporalPolicyFunction(Duration.ofDays(30), Duration.ofSeconds(30)),
            PolicyEvent::policyId,
            Types.STRING,
            TemporalPolicyFunction.PROVIDERS);
    h.setProcessingTime(0);
  }

  static PolicyVersion policy(int no, long eff, long rec, long si, String cap) {
    PolicyVersion v = new PolicyVersion();
    v.policyId = P;
    v.versionNo = no;
    v.effectiveFrom = eff;
    v.recordedAt = rec;
    v.status = "ACTIVE";
    v.policyType = "INDIVIDUAL";
    v.city = "Pune";
    v.startDate = 0;
    v.sumInsuredPaise = si;
    v.siUtilisedPaise = 0;
    v.roomCap = cap;
    return v;
  }

  static MemberVersion member(int no, long eff, long rec) {
    MemberVersion v = new MemberVersion();
    v.memberToken = M;
    v.versionNo = no;
    v.effectiveFrom = eff;
    v.recordedAt = rec;
    v.policyId = P;
    v.status = "ACTIVE";
    v.coveredFrom = eff;
    v.relation = "SELF";
    v.ageBand = "31-45";
    v.gender = "F";
    v.pedCodes = "";
    return v;
  }

  static PreauthRequest request(String id, long eventTime) {
    PreauthRequest r = new PreauthRequest();
    r.requestId = id;
    r.eventId = "e-" + id;
    r.policyId = P;
    r.memberToken = M;
    r.hospitalId = "H00001";
    r.eventTime = eventTime;
    r.requestType = "INITIAL";
    r.roomCategory = "GENERAL";
    r.estimatedCostPaise = 1_000_00;
    return r;
  }

  static ProviderStatus suspension(long eff) {
    ProviderStatus s = new ProviderStatus();
    s.hospitalId = "H00001";
    s.status = "SUSPENDED";
    s.reasonCode = "SYN-AUDIT";
    s.effectiveFrom = eff;
    s.eventTime = eff;
    return s;
  }

  List<Correction> corrections() {
    ConcurrentLinkedQueue<StreamRecord<Correction>> q =
        h.getSideOutput(TemporalPolicyFunction.CORRECTIONS);
    return q == null
        ? List.of()
        : q.stream().map(StreamRecord::getValue).collect(Collectors.toList());
  }

  void baseline() throws Exception {
    h.processElement(PolicyEvent.of(policy(1, 0, 0, 300_000_00L, "GENERAL")), 0);
    h.processElement(PolicyEvent.of(member(1, 0, 0)), 0);
  }

  @Test
  void joinsAsOfTheRequestsEventTime() throws Exception {
    baseline();
    h.processElement(PolicyEvent.of(policy(2, 5 * DAY, 5 * DAY, 500_000_00L, "GENERAL")), 0);
    h.processElement(PolicyEvent.of(request("r-early", 3 * DAY)), 0);
    h.processElement(PolicyEvent.of(request("r-late", 6 * DAY)), 0);
    List<Validated> out = h.extractOutputValues();
    assertThat(out).extracting(v -> v.request.requestId).containsExactly("r-early", "r-late");
    assertThat(out.get(0).sumInsuredPaise).isEqualTo(300_000_00L);
    assertThat(out.get(1).sumInsuredPaise).isEqualTo(500_000_00L);
    assertThat(out)
        .allMatch(
            v -> v.revision == 0 && v.memberFound && "ACTIVE".equals(v.hospitalNetworkStatus));
    assertThat(corrections()).isEmpty();
  }

  @Test
  void backdatedEndorsementCorrectsAffectedRequest() throws Exception {
    baseline();
    h.processElement(PolicyEvent.of(request("r1", 6 * DAY)), 0);
    // recorded on day 10, valid from day 2: the request (day 6) was joined with the wrong cap
    h.processElement(PolicyEvent.of(policy(2, 2 * DAY, 10 * DAY, 300_000_00L, "SEMI_PRIVATE")), 0);
    assertThat(h.extractOutputValues()).hasSize(1);
    List<Correction> c = corrections();
    assertThat(c).hasSize(1);
    assertThat(c.get(0).validated.revision).isEqualTo(1);
    assertThat(c.get(0).validated.roomCap).isEqualTo("SEMI_PRIVATE");
    assertThat(c.get(0).changedFields).contains("room_cap", "policy_version_no");
    assertThat(c.get(0).causeTable).isEqualTo("policy_versions");
  }

  @Test
  void versionEffectiveAfterTheRequestChangesNothing() throws Exception {
    baseline();
    h.processElement(PolicyEvent.of(request("r1", 3 * DAY)), 0);
    h.processElement(PolicyEvent.of(policy(2, 5 * DAY, 5 * DAY, 500_000_00L, "PRIVATE")), 0);
    assertThat(corrections()).isEmpty();
  }

  @Test
  void requestBeforeItsPolicyWaitsThenJoins() throws Exception {
    h.processElement(PolicyEvent.of(request("r1", 3 * DAY)), 0);
    assertThat(h.extractOutputValues()).isEmpty();
    baseline();
    List<Validated> out = h.extractOutputValues();
    assertThat(out).hasSize(1);
    assertThat(out.get(0).policyFound).isTrue();
  }

  @Test
  void requestWhosePolicyNeverArrivesIsDecidedAfterTheWait() throws Exception {
    h.processElement(PolicyEvent.of(request("r1", 3 * DAY)), 0);
    h.setProcessingTime(31_000);
    List<Validated> out = h.extractOutputValues();
    assertThat(out).hasSize(1);
    assertThat(out.get(0).policyFound).isFalse();
    baseline(); // arrives late after all: a correction follows
    assertThat(corrections()).extracting(x -> x.validated.policyFound).contains(true);
  }

  @Test
  void lateSuspensionCorrectsRequestsAfterItsEffectiveTime() throws Exception {
    baseline();
    h.processElement(PolicyEvent.of(request("before", 2 * DAY)), 0);
    h.processElement(PolicyEvent.of(request("after", 5 * DAY)), 0);
    h.processBroadcastElement(suspension(3 * DAY), 0);
    List<Correction> c = corrections();
    assertThat(c).hasSize(1);
    assertThat(c.get(0).validated.request.requestId).isEqualTo("after");
    assertThat(c.get(0).validated.hospitalNetworkStatus).isEqualTo("SUSPENDED");
    // and new requests see the suspension directly
    h.processElement(PolicyEvent.of(request("new", 6 * DAY)), 0);
    assertThat(h.extractOutputValues().get(2).hospitalNetworkStatus).isEqualTo("SUSPENDED");
  }

  @Test
  void midTermMemberAdditionArrivingLateCorrects() throws Exception {
    h.processElement(PolicyEvent.of(policy(1, 0, 0, 300_000_00L, "GENERAL")), 0);
    h.processElement(PolicyEvent.of(request("r1", 5 * DAY)), 0);
    assertThat(h.extractOutputValues().get(0).memberFound).isFalse();
    h.processElement(PolicyEvent.of(member(1, 4 * DAY, 6 * DAY)), 0);
    List<Correction> c = corrections();
    assertThat(c).hasSize(1);
    assertThat(c.get(0).validated.memberFound).isTrue();
    assertThat(c.get(0).changedFields).contains("member_found");
  }

  @Test
  void asOfTieBreaksLikeThePythonReference() {
    PolicyVersion a = policy(2, 2 * DAY, 10 * DAY, 1, "GENERAL");
    PolicyVersion b =
        policy(3, 2 * DAY, 10 * DAY, 2, "GENERAL"); // same valid and tx time: higher no wins
    PolicyVersion c = policy(4, 2 * DAY, 9 * DAY, 3, "GENERAL"); // earlier tx time loses
    assertThat(AsOf.policy(List.of(a, b, c), 3 * DAY)).isSameAs(b);
    assertThat(AsOf.policy(List.of(a, b, c), DAY)).isNull();
  }
}
