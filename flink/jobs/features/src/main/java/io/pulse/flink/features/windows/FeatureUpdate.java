package io.pulse.flink.features.windows;

/** A materialised window value or a correction of one (features.updates). */
public class FeatureUpdate {
  public String featureKey; // <feature>|<entity>[|<sub>]
  public String feature;
  public int featureVersion;
  public String entity;
  public String sub;
  public String windowKind; // TUMBLING | SLIDING | SESSION
  public long start;
  public long end;
  public long count;
  public long sum;
  public Double value;
  public int revision;
  public boolean isCorrection;
  public long emittedAt;

  // routing only (salted windows): the partial's key before re-aggregation
  public String partialKey;

  public FeatureUpdate() {}
}
