package io.pulse.flink.common;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;

/** Kafka sources and sinks with PULSE's conventions (read_committed, idempotent, DLQ headers). */
public final class Kafka {
  private Kafka() {}

  public static Properties properties(JobSettings s) {
    Properties p = new Properties();
    p.putAll(s.kafka);
    return p;
  }

  // the connector's committedOffsets(...) still takes Kafka's deprecated OffsetResetStrategy enum
  @SuppressWarnings("deprecation")
  public static OffsetsInitializer startingOffsets(JobSettings s) {
    return switch (s.startFrom) {
      case "earliest" -> OffsetsInitializer.earliest();
      case "latest" -> OffsetsInitializer.latest();
      // resume from the group's committed offsets, else from the beginning
      default -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
    };
  }

  /** A source of raw records (bytes + coordinates); decoding happens downstream (DLQ-able). */
  public static KafkaSource<RawRecord> rawSource(JobSettings s, String groupId, String... topics) {
    return KafkaSource.<RawRecord>builder()
        .setBootstrapServers(s.bootstrap)
        .setTopics(topics)
        .setGroupId(groupId)
        .setStartingOffsets(startingOffsets(s))
        .setProperties(properties(s))
        .setProperty("isolation.level", "read_committed")
        .setProperty("partition.discovery.interval.ms", "30000")
        .setProperty("fetch.max.wait.ms", "10")
        .setDeserializer(new RawDeserializer())
        .build();
  }

  /** Serialises a value of type T to (key, value) bytes for one topic. */
  public interface Encoder<T> extends java.io.Serializable {
    byte[] key(T value);

    byte[] value(T value);

    /** The W3C traceparent to send in the record's header (Phase 10); null for none. */
    default String traceparent(T value) {
      return null;
    }
  }

  public static final String TRACEPARENT = "traceparent";

  /** The value of a UTF-8 header, or null. */
  public static String header(org.apache.kafka.common.header.Headers headers, String name) {
    if (headers == null) {
      return null;
    }
    org.apache.kafka.common.header.Header h = headers.lastHeader(name);
    return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
  }

  public static <T> KafkaSink<T> sink(
      JobSettings s, String topic, Encoder<T> enc, DeliveryGuarantee g, String txPrefix) {
    var b =
        KafkaSink.<T>builder()
            .setBootstrapServers(s.bootstrap)
            .setKafkaProducerConfig(properties(s))
            .setRecordSerializer(new EncoderSchema<>(topic, enc))
            .setDeliveryGuarantee(g)
            .setProperty("linger.ms", "2")
            .setProperty("compression.type", "lz4")
            .setProperty("enable.idempotence", "true")
            .setProperty("acks", "all");
    if (g == DeliveryGuarantee.EXACTLY_ONCE) {
      b.setTransactionalIdPrefix(txPrefix).setProperty("transaction.timeout.ms", "300000");
    }
    return b.build();
  }

  /**
   * A concrete record serializer (Flink cannot infer types for lambda SerializationSchemas, so the
   * builder's key/value lambdas fail at job submission).
   */
  public static final class EncoderSchema<T> implements KafkaRecordSerializationSchema<T> {
    private static final long serialVersionUID = 1L;
    private final String topic;
    private final Encoder<T> enc;

    public EncoderSchema(String topic, Encoder<T> enc) {
      this.topic = topic;
      this.enc = enc;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
        T element, KafkaSinkContext context, Long timestamp) {
      ProducerRecord<byte[], byte[]> r =
          new ProducerRecord<>(topic, null, null, enc.key(element), enc.value(element));
      String tp = enc.traceparent(element);
      if (tp != null) {
        r.headers().add(new RecordHeader(TRACEPARENT, utf8(tp)));
      }
      return r;
    }
  }

  /** Dead letters keep the original bytes and carry the reason in headers. */
  public static KafkaSink<DeadLetter> dlqSink(JobSettings s, String topic) {
    return KafkaSink.<DeadLetter>builder()
        .setBootstrapServers(s.bootstrap)
        .setKafkaProducerConfig(properties(s))
        .setRecordSerializer(
            (KafkaRecordSerializationSchema<DeadLetter>)
                (d, ctx, ts) -> {
                  ProducerRecord<byte[], byte[]> r =
                      new ProducerRecord<>(topic, null, null, d.record.key, d.record.value);
                  r.headers().add(new RecordHeader("pulse-dlq-reason", utf8(d.reason)));
                  r.headers().add(new RecordHeader("pulse-dlq-error", utf8(d.error)));
                  r.headers().add(new RecordHeader("pulse-source-topic", utf8(d.record.topic)));
                  r.headers()
                      .add(
                          new RecordHeader(
                              "pulse-source-partition", utf8("" + d.record.partition)));
                  r.headers()
                      .add(new RecordHeader("pulse-source-offset", utf8("" + d.record.offset)));
                  return r;
                })
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  public static byte[] utf8(String s) {
    return s == null ? new byte[0] : s.getBytes(StandardCharsets.UTF_8);
  }

  /** ConsumerRecord -> RawRecord. */
  public static final class RawDeserializer implements KafkaRecordDeserializationSchema<RawRecord> {
    private static final long serialVersionUID = 1L;

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<RawRecord> out) {
      RawRecord r = new RawRecord();
      r.topic = rec.topic();
      r.partition = rec.partition();
      r.offset = rec.offset();
      r.timestamp = rec.timestamp();
      r.key = rec.key();
      r.value = rec.value();
      r.traceparent = header(rec.headers(), TRACEPARENT);
      out.collect(r);
    }

    @Override
    public TypeInformation<RawRecord> getProducedType() {
      return TypeInformation.of(RawRecord.class);
    }
  }
}
