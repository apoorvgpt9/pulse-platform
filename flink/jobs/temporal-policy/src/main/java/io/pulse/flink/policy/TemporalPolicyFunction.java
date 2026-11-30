package io.pulse.flink.policy;

import io.opentelemetry.api.trace.Tracer;
import io.pulse.flink.common.Tracing;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * The event-time temporal join with speculative output and corrections (ADR 0001 C4, C7).
 *
 * <p>Keyed by policy id. Each request is joined immediately with the versions known so far, looked
 * up <em>as of the request's event time</em> (valid time), so decisions are not held back by skewed
 * clocks. When a version arrives later that changes the facts of a recent request (a backdated
 * endorsement, a mid-term member addition, a late network-status change), a correction is emitted.
 * After every version has arrived, the latest revision of each request equals the batch reference
 * computed with full knowledge (Phase 3 DoD; {@code tests/integration/test_temporal_join.py}).
 */
public class TemporalPolicyFunction
    extends KeyedBroadcastProcessFunction<String, PolicyEvent, ProviderStatus, Validated> {
  private static final long serialVersionUID = 1L;

  public static final OutputTag<Correction> CORRECTIONS =
      new OutputTag<>("corrections", TypeInformation.of(Correction.class));

  public static final MapStateDescriptor<String, List<ProviderStatus>> PROVIDERS =
      new MapStateDescriptor<>(
          "provider-status", Types.STRING, Types.LIST(TypeInformation.of(ProviderStatus.class)));

  private final Duration policyWait;

  private transient ListState<PolicyVersion> policyVersions;
  private transient MapState<String, List<MemberVersion>> memberVersions;
  private transient MapState<String, Validated> lastEmitted;
  private transient ListState<PreauthRequest> waiting;
  private transient ValueState<Long> waitTimer;

  /** One descriptor, TTL included, for both the keyed state and applyToKeyedState. */
  private final MapStateDescriptor<String, Validated> lastEmittedDesc;

  private final Tracing.Config tracing;
  private transient Tracer tracer;

  public TemporalPolicyFunction(Duration correctionHorizon, Duration policyWait) {
    this(correctionHorizon, policyWait, Tracing.Config.off());
  }

  public TemporalPolicyFunction(
      Duration correctionHorizon, Duration policyWait, Tracing.Config tracing) {
    this.policyWait = policyWait;
    this.tracing = tracing;
    // recent requests are kept only for the correction horizon (state TTL, PLAN.md §8 rule 3)
    StateTtlConfig ttl =
        StateTtlConfig.newBuilder(correctionHorizon)
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .cleanupInRocksdbCompactFilter(1000)
            .build();
    this.lastEmittedDesc =
        new MapStateDescriptor<>("last-emitted", Types.STRING, TypeInformation.of(Validated.class));
    this.lastEmittedDesc.enableTimeToLive(ttl);
  }

  @Override
  public void open(OpenContext ctx) {
    policyVersions =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("policy-versions", PolicyVersion.class));
    memberVersions =
        getRuntimeContext()
            .getMapState(
                new MapStateDescriptor<>(
                    "member-versions",
                    Types.STRING,
                    Types.LIST(TypeInformation.of(MemberVersion.class))));
    lastEmitted = getRuntimeContext().getMapState(lastEmittedDesc);
    waiting =
        getRuntimeContext()
            .getListState(new ListStateDescriptor<>("waiting", PreauthRequest.class));
    waitTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("wait-timer", Types.LONG));
    tracer = Tracing.acquire(tracing);
  }

  @Override
  public void close() {
    Tracing.release(tracing);
  }

  /** The first answer for a request: one "temporal-join" span from the request's broker time. */
  private Validated first(Validated v, PreauthRequest r) {
    v.traceparent =
        Tracing.hop(
            tracer,
            "temporal-join",
            r.traceparent,
            r.ingestTime,
            Map.of("pulse.request_id", r.requestId, "pulse.policy_found", "" + v.policyFound));
    return v;
  }

  @Override
  public void processElement(PolicyEvent e, ReadOnlyContext ctx, Collector<Validated> out)
      throws Exception {
    switch (e.kind) {
      case PolicyEvent.REQUEST -> onRequest(e.request, ctx, out);
      case PolicyEvent.POLICY -> {
        policyVersions.add(e.policy);
        flushWaiting(ctx, out);
        PolicyVersion v = e.policy;
        recheck(null, v.effectiveFrom, "policy_versions", v.versionNo, v.recordedAt, ctx);
      }
      default -> {
        MemberVersion mv = e.member;
        List<MemberVersion> list = memberVersions.get(mv.memberToken);
        list = list == null ? new ArrayList<>() : new ArrayList<>(list);
        list.add(mv);
        memberVersions.put(mv.memberToken, list);
        recheck(
            mv.memberToken, mv.effectiveFrom, "member_versions", mv.versionNo, mv.recordedAt, ctx);
      }
    }
  }

  private void onRequest(PreauthRequest r, ReadOnlyContext ctx, Collector<Validated> out)
      throws Exception {
    if (!policyVersions.get().iterator().hasNext()) {
      waiting.add(r); // the policy's versions have not arrived yet (startup or a brand-new policy)
      if (waitTimer.value() == null) {
        long t = ctx.timerService().currentProcessingTime() + policyWait.toMillis();
        ctx.timerService().registerProcessingTimeTimer(t);
        waitTimer.update(t);
      }
      return;
    }
    emit(r, 0, ctx, out);
  }

  private void emit(PreauthRequest r, int revision, ReadOnlyContext ctx, Collector<Validated> out)
      throws Exception {
    Validated v = join(r, revision, ctx.getBroadcastState(PROVIDERS));
    if (revision == 0) {
      first(v, r);
    }
    lastEmitted.put(r.requestId, v);
    out.collect(v);
  }

  private Validated join(
      PreauthRequest r,
      int revision,
      ReadOnlyBroadcastState<String, List<ProviderStatus>> providers)
      throws Exception {
    List<MemberVersion> mv = memberVersions.get(r.memberToken);
    return AsOf.evaluate(
        r,
        policyVersions.get(),
        mv == null ? List.of() : mv,
        providers.get(r.hospitalId),
        revision);
  }

  private void flushWaiting(ReadOnlyContext ctx, Collector<Validated> out) throws Exception {
    List<PreauthRequest> w = new ArrayList<>();
    waiting.get().forEach(w::add);
    if (w.isEmpty()) {
      return;
    }
    waiting.clear();
    for (PreauthRequest r : w) {
      if (lastEmitted.get(r.requestId) == null) {
        emit(r, 0, ctx, out);
      }
    }
  }

  /**
   * Re-join stored requests a new version can affect; emit a correction where the facts changed.
   */
  private void recheck(
      String memberToken,
      long effectiveFrom,
      String table,
      int versionNo,
      long recordedAt,
      ReadOnlyContext ctx)
      throws Exception {
    List<Map.Entry<String, Validated>> affected = new ArrayList<>();
    for (Map.Entry<String, Validated> en : lastEmitted.entries()) {
      PreauthRequest r = en.getValue().request;
      if (r.eventTime >= effectiveFrom
          && (memberToken == null || memberToken.equals(r.memberToken))) {
        affected.add(en);
      }
    }
    for (Map.Entry<String, Validated> en : affected) {
      Validated prev = en.getValue();
      Validated now = join(prev.request, prev.revision + 1, ctx.getBroadcastState(PROVIDERS));
      if (!now.factsKey().equals(prev.factsKey())) {
        lastEmitted.put(en.getKey(), now);
        ctx.output(CORRECTIONS, correction(prev, now, table, versionNo, recordedAt));
      }
    }
  }

  static Correction correction(
      Validated prev, Validated now, String table, int versionNo, long recordedAt) {
    Correction c = new Correction();
    c.validated = now;
    c.causeTable = table;
    c.causeVersionNo = versionNo;
    c.causeRecordedAt = recordedAt;
    diff(c.changedFields, "policy_version_no", prev.policyVersionNo, now.policyVersionNo);
    diff(c.changedFields, "policy_status", prev.policyStatus, now.policyStatus);
    diff(c.changedFields, "sum_insured_paise", prev.sumInsuredPaise, now.sumInsuredPaise);
    diff(c.changedFields, "si_utilised_paise", prev.siUtilisedPaise, now.siUtilisedPaise);
    diff(c.changedFields, "room_cap", prev.roomCap, now.roomCap);
    diff(c.changedFields, "member_found", prev.memberFound, now.memberFound);
    diff(c.changedFields, "member_status", prev.memberStatus, now.memberStatus);
    diff(c.changedFields, "member_covered_from", prev.memberCoveredFrom, now.memberCoveredFrom);
    diff(
        c.changedFields,
        "hospital_network_status",
        prev.hospitalNetworkStatus,
        now.hospitalNetworkStatus);
    diff(c.changedFields, "policy_found", prev.policyFound, now.policyFound);
    return c;
  }

  private static void diff(List<String> out, String name, Object a, Object b) {
    if (!Objects.equals(a, b)) {
      out.add(name);
    }
  }

  @Override
  public void processBroadcastElement(ProviderStatus s, Context ctx, Collector<Validated> out)
      throws Exception {
    BroadcastState<String, List<ProviderStatus>> state = ctx.getBroadcastState(PROVIDERS);
    List<ProviderStatus> list = state.get(s.hospitalId);
    list = list == null ? new ArrayList<>() : new ArrayList<>(list);
    list.add(s);
    state.put(s.hospitalId, list);
    final List<ProviderStatus> changes = list;
    // requests already joined at this hospital, with event time after the change, may be wrong now
    ctx.applyToKeyedState(
        lastEmittedDesc,
        (key, last) -> {
          List<Map.Entry<String, Validated>> hit = new ArrayList<>();
          for (Map.Entry<String, Validated> en : last.entries()) {
            PreauthRequest r = en.getValue().request;
            if (s.hospitalId.equals(r.hospitalId) && r.eventTime >= s.effectiveFrom) {
              hit.add(en);
            }
          }
          for (Map.Entry<String, Validated> en : hit) {
            Validated prev = en.getValue();
            String status = AsOf.network(changes, prev.request.eventTime);
            if (!status.equals(prev.hospitalNetworkStatus)) {
              Validated now = copyWithNetwork(prev, status);
              last.put(en.getKey(), now);
              ctx.output(CORRECTIONS, correction(prev, now, "provider.status", 0, s.eventTime));
            }
          }
        });
  }

  static Validated copyWithNetwork(Validated p, String status) {
    Validated v = new Validated();
    v.request = p.request;
    v.revision = p.revision + 1;
    v.policyFound = p.policyFound;
    v.policyVersionNo = p.policyVersionNo;
    v.policyStatus = p.policyStatus;
    v.policyStartDate = p.policyStartDate;
    v.sumInsuredPaise = p.sumInsuredPaise;
    v.siUtilisedPaise = p.siUtilisedPaise;
    v.roomCap = p.roomCap;
    v.memberFound = p.memberFound;
    v.memberVersionNo = p.memberVersionNo;
    v.memberStatus = p.memberStatus;
    v.memberCoveredFrom = p.memberCoveredFrom;
    v.memberPedCodes = p.memberPedCodes;
    v.memberAgeBand = p.memberAgeBand;
    v.memberGender = p.memberGender;
    v.hospitalNetworkStatus = status;
    v.traceparent = p.traceparent;
    return v;
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<Validated> out)
      throws Exception {
    waitTimer.clear();
    List<PreauthRequest> w = new ArrayList<>();
    waiting.get().forEach(w::add);
    waiting.clear();
    for (PreauthRequest r : w) {
      // still no policy: decide on what we have (policy_found = false); a correction follows if it
      // arrives later within the horizon
      Validated v = first(join(r, 0, ctx.getBroadcastState(PROVIDERS)), r);
      lastEmitted.put(r.requestId, v);
      out.collect(v);
    }
  }
}
