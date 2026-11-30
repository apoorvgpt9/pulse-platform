package io.pulse.flink.common;

/**
 * A Kafka record before decoding: bytes plus coordinates. Decoding happens in a process function so
 * that a bad record goes to the dead-letter topic with a reason instead of failing the job (ADR
 * 0007).
 */
public class RawRecord {
  public String topic;
  public int partition;
  public long offset;
  public long timestamp; // LogAppendTime = ingest time
  public byte[] key;
  public byte[] value;
  public String traceparent; // W3C trace context from the record's header (Phase 10), or null

  public RawRecord() {}
}
