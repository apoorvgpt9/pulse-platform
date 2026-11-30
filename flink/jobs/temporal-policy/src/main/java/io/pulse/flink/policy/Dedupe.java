package io.pulse.flink.policy;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Retry storms re-send the same request (same request_id). Keyed by request_id, the first copy
 * wins: copies share a member, so a partition, so offset order decides, deterministically.
 */
public class Dedupe extends KeyedProcessFunction<String, PreauthRequest, PreauthRequest> {
  private static final long serialVersionUID = 1L;
  private final Duration ttl;
  private transient ValueState<Boolean> seen;
  private transient Counter duplicates;

  public Dedupe(Duration ttl) {
    this.ttl = ttl;
  }

  @Override
  public void open(OpenContext ctx) {
    ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
    d.enableTimeToLive(StateTtlConfig.newBuilder(ttl).cleanupInRocksdbCompactFilter(1000).build());
    seen = getRuntimeContext().getState(d);
    duplicates = getRuntimeContext().getMetricGroup().counter("duplicateRequests");
  }

  @Override
  public void processElement(PreauthRequest r, Context ctx, Collector<PreauthRequest> out)
      throws Exception {
    if (seen.value() != null) {
      duplicates.inc();
      return;
    }
    seen.update(Boolean.TRUE);
    out.collect(r);
  }
}
