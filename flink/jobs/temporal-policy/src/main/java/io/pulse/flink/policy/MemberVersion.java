package io.pulse.flink.policy;

/** One row of {@code member_versions}. */
public class MemberVersion {
  public String memberToken;
  public int versionNo;
  public long effectiveFrom;
  public long recordedAt;
  public String policyId;
  public String status;
  public long coveredFrom;
  public String relation;
  public String ageBand;
  public String gender;
  public String pedCodes;

  public MemberVersion() {}
}
