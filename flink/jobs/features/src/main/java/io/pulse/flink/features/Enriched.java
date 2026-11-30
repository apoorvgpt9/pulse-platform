package io.pulse.flink.features;

import java.util.List;

/** A validated request plus its point-in-time feature vector (preauth.enriched). */
public class Enriched {
  public String requestId;
  public int revision;
  public byte[] validated;
  public String memberToken;
  public String hospitalId;
  public long eventTime;
  public long ingestTime;
  public String featureSet;
  public List<String> names;
  public List<Integer> versions;
  public List<Double> values;
  public List<Boolean> exact;
  public int lateVisibilityExceptions;
  public String traceId;
  public String traceparent; // the request-features span, sent as the output's header
  public int partition; // the validated record's coordinates (which copy, for the backfill)
  public long offset;

  public Enriched() {}
}
