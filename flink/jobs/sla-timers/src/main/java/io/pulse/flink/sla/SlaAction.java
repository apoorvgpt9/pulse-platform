package io.pulse.flink.sla;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * An SLA timer firing (sla.actions). {@code expectedVersion} is the decision version the timer acts
 * on: always 0, the automated PEND decision. The decision service applies the action only while
 * that PEND is still the request's latest decision (the case is undecided), so any final decision
 * made first, by a reviewer, wins.
 */
public class SlaAction {
  public String actionId;
  public String requestId;
  public String memberToken;
  public String kind; // ESCALATE | AUTO_APPROVE | SUPERVISOR
  public int expectedVersion;
  public long deadline;
  public long firedAt;
  public String traceId;

  public SlaAction() {}

  static SlaAction of(SlaFunction.PendingCase c, String kind, long now) {
    SlaAction a = new SlaAction();
    a.requestId = c.requestId;
    a.memberToken = c.memberToken;
    a.kind = kind;
    a.expectedVersion = 0;
    a.actionId = id(c.requestId, kind, a.expectedVersion); // a replay re-emits the same id
    a.deadline = c.deadline;
    a.firedAt = now;
    a.traceId = c.traceId;
    return a;
  }

  /** Deterministic, as the sla.actions contract says: hash(request_id, kind, expected_version). */
  static String id(String requestId, String kind, int expectedVersion) {
    try {
      byte[] h =
          MessageDigest.getInstance("SHA-256")
              .digest(
                  (requestId + "|" + kind + "|" + expectedVersion)
                      .getBytes(StandardCharsets.UTF_8));
      return "S-" + HexFormat.of().formatHex(h).substring(0, 24);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
