package io.pulse.flink.policy;

/**
 * A pre-auth request as read from {@code preauth.requested}, plus its Kafka coordinates (a POJO).
 */
public class PreauthRequest {
  public String eventId;
  public String requestId;
  public String admissionId;
  public String requestType;
  public String memberToken;
  public String policyId;
  public String hospitalId;
  public String hospitalCity;
  public String doctorId;
  public String diagnosisCode;
  public String procedureCode;
  public String roomCategory;
  public long estimatedCostPaise;
  public String contactPhoneToken;
  public String contactAddressToken;
  public long eventTime;
  public String traceId;
  public String traceparent; // W3C trace context from the request's Kafka header (Phase 10)

  /** Kafka LogAppendTime of the request: the transaction-time clock (ADR 0029). */
  public long ingestTime;

  public int sourcePartition;
  public long sourceOffset;

  public PreauthRequest() {}
}
