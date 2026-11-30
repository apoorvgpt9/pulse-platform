package io.pulse.flink.sla;

import java.util.ArrayList;
import java.util.List;

/** A decision as the SLA timers see it. */
public class DecisionEvent {
  public String requestId;
  public String memberToken;
  public int decisionVersion;
  public boolean isFinal;
  public String outcome;
  public List<String> reasonCodes = new ArrayList<>();
  public Double fraudScore;
  public Long slaDeadline;
  public String traceId;

  public DecisionEvent() {}
}
