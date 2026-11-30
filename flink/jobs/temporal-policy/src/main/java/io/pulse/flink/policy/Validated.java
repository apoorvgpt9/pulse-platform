package io.pulse.flink.policy;

/**
 * A request joined with the policy state as of its event time (mirrors the {@code PreauthValidated}
 * Avro contract). Every field is a function of the inputs, never of processing time, so an
 * at-least-once replay produces an identical record (ADR 0001 C3).
 */
public class Validated {
  public PreauthRequest request;
  public int revision;
  public boolean policyFound;
  public Integer policyVersionNo;
  public String policyStatus;
  public Long policyStartDate;
  public Long sumInsuredPaise;
  public Long siUtilisedPaise;
  public String roomCap;
  public boolean memberFound;
  public Integer memberVersionNo;
  public String memberStatus;
  public Long memberCoveredFrom;
  public String memberPedCodes;
  public String memberAgeBand;
  public String memberGender;
  public String hospitalNetworkStatus;
  public String traceparent; // the temporal-join span (revision 0), sent as the output's header

  public Validated() {}

  /** The facts a decision depends on; a correction is emitted only when these change. */
  public String factsKey() {
    return policyFound
        + "|"
        + policyVersionNo
        + "|"
        + policyStatus
        + "|"
        + sumInsuredPaise
        + "|"
        + siUtilisedPaise
        + "|"
        + roomCap
        + "|"
        + memberFound
        + "|"
        + memberVersionNo
        + "|"
        + memberStatus
        + "|"
        + memberCoveredFrom
        + "|"
        + hospitalNetworkStatus;
  }
}
