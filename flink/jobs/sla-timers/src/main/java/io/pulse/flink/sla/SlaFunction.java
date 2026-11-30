package io.pulse.flink.sla;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * SLA timers for pending cases (PLAN.md §4.2, ADR 0023), keyed by request id.
 *
 * <p>A PEND decision starts two timers, computed from the request's recorded deadline (ingest time
 * plus 60 minutes for cashless, 180 for discharge): escalate 20 minutes before it (40 minutes into
 * a cashless SLA), and act 5 minutes before it (55 minutes). Acting means auto-approve, flagged,
 * for a case pended only for amount findings, or escalate to a supervisor for a high-risk score:
 * the SLA may approve but never rejects, and never approves what the model flagged (ADR 0028). Any
 * final decision cancels both timers. The timers run in <em>processing</em> time (an SLA is about
 * the real clock, and must fire with no further events); because the deadlines come from recorded
 * times, a restart or a replay computes the same deadlines, and overdue timers fire at once.
 */
public class SlaFunction extends KeyedProcessFunction<String, DecisionEvent, SlaAction> {
  private static final long serialVersionUID = 1L;

  private final long escalateBeforeMs;
  private final long actBeforeMs;
  private final double autoApproveMaxScore;
  private transient ValueState<PendingCase> pending;

  public SlaFunction(Duration escalateBefore, Duration actBefore, double autoApproveMaxScore) {
    this.escalateBeforeMs = escalateBefore.toMillis();
    this.actBeforeMs = actBefore.toMillis();
    this.autoApproveMaxScore = autoApproveMaxScore;
  }

  @Override
  public void open(OpenContext ctx) {
    ValueStateDescriptor<PendingCase> d =
        new ValueStateDescriptor<>("pending", TypeInformation.of(PendingCase.class));
    d.enableTimeToLive(
        StateTtlConfig.newBuilder(Duration.ofDays(2))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .build());
    pending = getRuntimeContext().getState(d);
  }

  @Override
  public void processElement(DecisionEvent d, Context ctx, Collector<SlaAction> out)
      throws Exception {
    PendingCase p = pending.value();
    if (d.isFinal) {
      if (p != null) { // decided in time: cancel both timers
        ctx.timerService().deleteProcessingTimeTimer(p.escalateAt);
        ctx.timerService().deleteProcessingTimeTimer(p.actAt);
        pending.clear();
      }
      return;
    }
    if (p != null || d.decisionVersion != 0 || d.slaDeadline == null) {
      return; // already timed (a replayed duplicate) or not an automated PEND
    }
    PendingCase c = new PendingCase();
    c.requestId = d.requestId;
    c.memberToken = d.memberToken;
    c.traceId = d.traceId;
    c.deadline = d.slaDeadline;
    c.escalateAt = d.slaDeadline - escalateBeforeMs;
    c.actAt = d.slaDeadline - actBeforeMs;
    c.highRisk =
        d.reasonCodes.contains("ML_HIGH_RISK")
            || (d.fraudScore != null && d.fraudScore >= autoApproveMaxScore);
    pending.update(c);
    ctx.timerService().registerProcessingTimeTimer(c.escalateAt);
    ctx.timerService().registerProcessingTimeTimer(c.actAt);
  }

  @Override
  public void onTimer(long ts, OnTimerContext ctx, Collector<SlaAction> out) throws Exception {
    PendingCase c = pending.value();
    if (c == null) {
      return;
    }
    long now = ctx.timerService().currentProcessingTime();
    if (ts == c.escalateAt && !c.escalated) {
      c.escalated = true;
      pending.update(c);
      out.collect(SlaAction.of(c, "ESCALATE", now));
    }
    if (ts == c.actAt) {
      pending.clear(); // one act per case; the decision service applies it only if still undecided
      out.collect(SlaAction.of(c, c.highRisk ? "SUPERVISOR" : "AUTO_APPROVE", now));
    }
  }

  /** The case state between the PEND decision and its final decision. */
  public static class PendingCase {
    public String requestId;
    public String memberToken;
    public String traceId;
    public long deadline;
    public long escalateAt;
    public long actAt;
    public boolean highRisk;
    public boolean escalated;

    public PendingCase() {}
  }
}
