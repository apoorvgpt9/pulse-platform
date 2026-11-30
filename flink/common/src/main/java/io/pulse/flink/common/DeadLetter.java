package io.pulse.flink.common;

/** A record that could not be processed, with the reason code sent in DLQ headers. */
public class DeadLetter {
  public RawRecord record;
  public String
      reason; // DESERIALIZATION_FAILED | UNKNOWN_SCHEMA_ID | VALIDATION_FAILED | PROCESSING_FAILED
  public String error;

  public DeadLetter() {}

  public static DeadLetter of(RawRecord r, String reason, Throwable t) {
    DeadLetter d = new DeadLetter();
    d.record = r;
    d.reason = reason;
    String msg = String.valueOf(t);
    d.error = msg.length() > 500 ? msg.substring(0, 500) : msg;
    return d;
  }
}
