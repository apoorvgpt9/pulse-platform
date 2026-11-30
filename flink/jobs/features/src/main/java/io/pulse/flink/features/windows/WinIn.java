package io.pulse.flink.features.windows;

/** One event entering a materialised window feature. */
public class WinIn {
  public String key; // window key: entity[|sub][#salt]
  public String entity; // entity id (hospital_id, admission_id)
  public String sub; // sub-key (procedure_code) or null
  public long ts; // event time
  public long amount; // summed field (paise), 0 for count windows
  public int numer; // 1 if the ratio numerator matches
  public long wmAtArrival; // the window operator's watermark when this event arrived (Router)
  public long[] deadStarts; // late events only: starts of the windows that were already purged

  public WinIn() {}

  public WinIn copy() {
    WinIn c = new WinIn();
    c.key = key;
    c.entity = entity;
    c.sub = sub;
    c.ts = ts;
    c.amount = amount;
    c.numer = numer;
    c.wmAtArrival = wmAtArrival;
    c.deadStarts = deadStarts == null ? null : deadStarts.clone();
    return c;
  }
}
