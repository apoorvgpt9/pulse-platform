package io.pulse.flink.policy;

/** One row of {@code policy_versions} (bitemporal: valid time + transaction time). */
public class PolicyVersion {
  public String policyId;
  public int versionNo;
  public long effectiveFrom;
  public long recordedAt;
  public String status;
  public String policyType;
  public String city;
  public long startDate;
  public long sumInsuredPaise;
  public long siUtilisedPaise;
  public String roomCap;

  public PolicyVersion() {}
}
