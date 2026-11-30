package io.pulse.flink.spikes;

import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.ParameterTool;

/**
 * Micro-benchmark (PLAN.md rule 18): the latency of one trivial Kafka → Flink → Kafka hop.
 *
 * <p>Each input value is {@code <id>,<sendEpochNanos>}; the job appends its own processing time so
 * the measuring client can split the hop into "into Flink" and "out of Flink". Run once with {@code
 * --guarantee at-least-once} and once with {@code --guarantee exactly-once --checkpoint-ms N} to
 * see what transactional output costs in latency (an input to ADR 0001).
 */
public final class LatencyProbeJob {

  private LatencyProbeJob() {}

  public static void main(String[] args) throws Exception {
    ParameterTool p = ParameterTool.fromArgs(args);
    String bootstrap = p.get("bootstrap", "localhost:9092");
    String in = p.get("in", "bench.in");
    String out = p.get("out", "bench.out");
    boolean exactlyOnce = "exactly-once".equals(p.get("guarantee", "at-least-once"));
    long checkpointMs = p.getLong("checkpoint-ms", 1000L);

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(p.getInt("parallelism", 1));
    if (exactlyOnce) {
      env.enableCheckpointing(checkpointMs);
    }

    KafkaSource<String> source =
        KafkaSource.<String>builder()
            .setBootstrapServers(bootstrap)
            .setTopics(in)
            .setGroupId("bench-probe")
            .setStartingOffsets(OffsetsInitializer.latest())
            .setValueOnlyDeserializer(new SimpleStringSchema(StandardCharsets.UTF_8))
            .setProperty("isolation.level", "read_committed")
            .build();

    var builder =
        KafkaSink.<String>builder()
            .setBootstrapServers(bootstrap)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setTopic(out)
                    .setValueSerializationSchema(new SimpleStringSchema(StandardCharsets.UTF_8))
                    .build())
            .setProperty("linger.ms", "0");
    if (exactlyOnce) {
      builder
          .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
          .setTransactionalIdPrefix("bench-probe")
          .setProperty("transaction.timeout.ms", "60000");
    } else {
      builder.setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE);
    }

    env.fromSource(source, WatermarkStrategy.noWatermarks(), "bench-in")
        .map(v -> v + "," + System.nanoTime() / 1000L + "," + System.currentTimeMillis())
        .name("stamp")
        .sinkTo(builder.build())
        .name("bench-out");

    env.execute("pulse-latency-probe-" + (exactlyOnce ? "eos" : "alo"));
  }
}
