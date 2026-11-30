package io.pulse.flink.policy;

/**
 * The keyed input of the temporal join: a request or a policy/member version, keyed by policy id.
 */
public class PolicyEvent {
  public static final int REQUEST = 0;
  public static final int POLICY = 1;
  public static final int MEMBER = 2;

  public int kind;
  public PreauthRequest request;
  public PolicyVersion policy;
  public MemberVersion member;

  public PolicyEvent() {}

  public static PolicyEvent of(PreauthRequest r) {
    PolicyEvent e = new PolicyEvent();
    e.kind = REQUEST;
    e.request = r;
    return e;
  }

  public static PolicyEvent of(PolicyVersion v) {
    PolicyEvent e = new PolicyEvent();
    e.kind = POLICY;
    e.policy = v;
    return e;
  }

  public static PolicyEvent of(MemberVersion v) {
    PolicyEvent e = new PolicyEvent();
    e.kind = MEMBER;
    e.member = v;
    return e;
  }

  public String policyId() {
    return switch (kind) {
      case REQUEST -> request.policyId;
      case POLICY -> policy.policyId;
      default -> member.policyId;
    };
  }
}
