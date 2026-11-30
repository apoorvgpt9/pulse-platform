package io.pulse.flink.policy;

/** A hospital network-status change from {@code provider.status}. */
public class ProviderStatus {
  public String hospitalId;
  public String status;
  public String reasonCode;
  public long effectiveFrom;
  public long eventTime;

  public ProviderStatus() {}
}
