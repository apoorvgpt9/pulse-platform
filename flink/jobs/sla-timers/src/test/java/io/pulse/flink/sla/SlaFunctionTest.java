package io.pulse.flink.sla;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The SLA timers with a fake clock: the harness controls processing time. */
class SlaFunctionTest {
  static final long MIN = 60_000L;
  static final long T0 = 1_793_557_800_000L; // request ingested
  KeyedOneInputStreamOperatorTestHarness<String, DecisionEvent, SlaAction> h;

  @BeforeEach
  void setUp() throws Exception {
    h =
        ProcessFunctionTestHarnesses.forKeyedProcessFunction(
            new SlaFunction(Duration.ofMinutes(20), Duration.ofMinutes(5), 0.5),
            d -> d.requestId,
            Types.STRING);
    h.setProcessingTime(T0 + MIN);
  }

  static DecisionEvent pend(String id, String reason, Double score) {
    DecisionEvent d = new DecisionEvent();
    d.requestId = id;
    d.memberToken = "m-" + id;
    d.decisionVersion = 0;
    d.isFinal = false;
    d.outcome = "PEND";
    d.reasonCodes = List.of(reason);
    d.fraudScore = score;
    d.slaDeadline = T0 + 60 * MIN; // cashless: 60 minutes from the request
    d.traceId = "t-" + id;
    return d;
  }

  static DecisionEvent finalDecision(String id) {
    DecisionEvent d = pend(id, "REVIEWER_DECISION", null);
    d.decisionVersion = 1;
    d.isFinal = true;
    d.outcome = "APPROVE";
    return d;
  }

  List<String> kinds() {
    return h.extractOutputValues().stream().map(a -> a.requestId + ":" + a.kind).toList();
  }

  @Test
  void escalatesAt40AndAutoApprovesAt55() throws Exception {
    h.processElement(new StreamRecord<>(pend("r1", "SI_INSUFFICIENT", 0.1)));
    h.setProcessingTime(T0 + 39 * MIN);
    assertThat(kinds()).isEmpty();
    h.setProcessingTime(T0 + 40 * MIN);
    assertThat(kinds()).containsExactly("r1:ESCALATE");
    h.setProcessingTime(T0 + 55 * MIN);
    assertThat(kinds()).containsExactly("r1:ESCALATE", "r1:AUTO_APPROVE");
  }

  @Test
  void aHighRiskCaseGoesToASupervisorNeverAutoApproved() throws Exception {
    h.processElement(new StreamRecord<>(pend("r2", "ML_HIGH_RISK", 0.83)));
    h.setProcessingTime(T0 + 55 * MIN);
    assertThat(kinds()).containsExactly("r2:ESCALATE", "r2:SUPERVISOR");
  }

  @Test
  void aFinalDecisionCancelsTheTimers() throws Exception {
    h.processElement(new StreamRecord<>(pend("r3", "SI_INSUFFICIENT", 0.1)));
    h.setProcessingTime(T0 + 30 * MIN);
    h.processElement(new StreamRecord<>(finalDecision("r3")));
    h.setProcessingTime(T0 + 120 * MIN);
    assertThat(kinds()).isEmpty();
  }

  @Test
  void dischargeCasesUseTheir180MinuteDeadline() throws Exception {
    DecisionEvent d = pend("r5", "SI_INSUFFICIENT", 0.1);
    d.slaDeadline = T0 + 180 * MIN;
    h.processElement(new StreamRecord<>(d));
    h.setProcessingTime(T0 + 159 * MIN);
    assertThat(kinds()).isEmpty();
    h.setProcessingTime(T0 + 160 * MIN);
    assertThat(kinds()).containsExactly("r5:ESCALATE");
    h.setProcessingTime(T0 + 175 * MIN);
    assertThat(kinds()).containsExactly("r5:ESCALATE", "r5:AUTO_APPROVE");
  }

  @Test
  void actionsCarryDeterministicIdsAndTheRecordedDeadline() throws Exception {
    h.processElement(new StreamRecord<>(pend("r6", "SI_INSUFFICIENT", 0.1)));
    h.setProcessingTime(T0 + 40 * MIN);
    h.setProcessingTime(T0 + 55 * MIN);
    List<SlaAction> out = h.extractOutputValues();
    assertThat(out).extracting(a -> a.expectedVersion).containsOnly(0);
    assertThat(out).extracting(a -> a.deadline).containsOnly(T0 + 60 * MIN);
    assertThat(out).extracting(a -> a.firedAt).containsExactly(T0 + 40 * MIN, T0 + 55 * MIN);
    assertThat(out.get(0).actionId).isEqualTo(SlaAction.id("r6", "ESCALATE", 0)).startsWith("S-");
    assertThat(out.get(1).actionId).isEqualTo(SlaAction.id("r6", "AUTO_APPROVE", 0));
  }

  @Test
  void timersSurviveARestoreFromASnapshot() throws Exception {
    h.processElement(new StreamRecord<>(pend("r7", "SI_INSUFFICIENT", 0.1)));
    h.setProcessingTime(T0 + 41 * MIN);
    assertThat(kinds()).containsExactly("r7:ESCALATE");
    OperatorSubtaskState snap = h.snapshot(1L, T0 + 41 * MIN);
    h.close();
    h = // a new operator instance, as after a failure: state and timers come from the snapshot
        new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(
                new SlaFunction(Duration.ofMinutes(20), Duration.ofMinutes(5), 0.5)),
            d -> d.requestId,
            Types.STRING);
    h.setup();
    h.initializeState(snap);
    h.open();
    h.setProcessingTime(
        T0 + 56 * MIN); // the act timer is in the restored state; escalation is not repeated
    assertThat(kinds()).containsExactly("r7:AUTO_APPROVE");
  }

  @Test
  void overdueTimersFireAtOnceAndAReplayedPendIsTimedOnce() throws Exception {
    h.setProcessingTime(T0 + 58 * MIN); // e.g. after a restart: both deadlines already passed
    h.processElement(new StreamRecord<>(pend("r4", "ROOM_OVER_CAP", 0.2)));
    h.processElement(
        new StreamRecord<>(pend("r4", "ROOM_OVER_CAP", 0.2))); // at-least-once duplicate
    h.setProcessingTime(T0 + 58 * MIN + 1);
    assertThat(kinds()).containsExactly("r4:ESCALATE", "r4:AUTO_APPROVE");
  }
}
