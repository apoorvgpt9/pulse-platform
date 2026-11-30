package io.pulse.flink.policy;

import java.util.ArrayList;
import java.util.List;

/** A request re-joined after a backdated version or a late network-status change (ADR 0001 C7). */
public class Correction {
  public Validated validated;
  public List<String> changedFields = new ArrayList<>();
  public String causeTable;
  public int causeVersionNo;
  public long causeRecordedAt;

  public Correction() {}
}
