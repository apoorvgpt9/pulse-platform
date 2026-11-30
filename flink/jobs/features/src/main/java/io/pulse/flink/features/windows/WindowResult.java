package io.pulse.flink.features.windows;

/** A window firing (on time, or late within the allowed lateness) from Flink's window operator. */
public class WindowResult {
  public String key;
  public String entity;
  public String sub;
  public long start;
  public long end;
  public long count;
  public long sum;
  public int firing; // 0 = on time, then one per late firing within the allowed lateness

  public WindowResult() {}
}
