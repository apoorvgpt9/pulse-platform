package io.pulse.flink.features;

/** One entity's share of a request's feature vector, or the request itself (entity "request"). */
public class Part {
  public String requestId;
  public String entity;
  public Double[] values;
  public int late;
  public In request; // entity "request" only: the validated request, with its raw bytes
  public String copy; // the query copy's coordinates "partition:offset" (duplicates are told apart)

  public Part() {}

  public static Part of(In q, String entity, Double[] values, int late) {
    Part p = new Part();
    p.requestId = q.requestId;
    p.copy = q.partition + ":" + q.offset;
    p.entity = entity;
    p.values = values;
    p.late = late;
    return p;
  }

  public static Part request(In r) {
    Part p = new Part();
    p.requestId = r.requestId;
    p.entity = "request";
    p.values = new Double[0];
    p.request = r;
    p.copy = r.partition + ":" + r.offset;
    return p;
  }
}
