package io.pulse.flink.features;

import io.pulse.flink.common.AvroCodec;
import io.pulse.flink.common.DeadLetter;
import io.pulse.flink.common.FeatureSet;
import io.pulse.flink.common.IngestWatermarks;
import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RawRecord;
import io.pulse.flink.common.RegistryClient;
import java.time.Duration;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Kafka sources for the feature jobs. Records are decoded inside the source so that timestamps and
 * watermarks are generated per partition (Kafka split) from decoded fields; anything undecodable is
 * carried as an {@link In} with {@code error} set and routed to the topic's dead-letter topic.
 */
public final class Inputs {
  private Inputs() {}

  public static final OutputTag<DeadLetter> DLQ =
      new OutputTag<>("dlq", TypeInformation.of(DeadLetter.class));

  static String str(GenericRecord r, String f) {
    Object v = r.get(f);
    return v == null ? null : v.toString();
  }

  static Long optLong(GenericRecord r, String f) {
    Object v = r.get(f);
    return v == null ? null : ((Number) v).longValue();
  }

  /** Decodes one topic's Confluent-framed Avro into {@link In}. */
  public static final class Deserializer implements KafkaRecordDeserializationSchema<In> {
    private static final long serialVersionUID = 1L;
    private final String topic;
    private final byte src;
    private final AvroCodec codec;
    private final boolean keepRaw;
    private final int rank;
    private final long lagMs;

    public Deserializer(String topic, RegistryClient registry, FeatureSet fs, boolean keepRaw) {
      this.topic = topic;
      this.src =
          switch (topic) {
            case "preauth.validated" -> In.VALIDATED;
            case "stay.events" -> In.STAY;
            case "decisions" -> In.DECISION;
            default -> throw new IllegalArgumentException(topic);
          };
      this.codec = new AvroCodec(topic, AvroCodec.bundled(topic, 1), registry);
      this.keepRaw = keepRaw;
      this.rank = fs.vis(topic).rank;
      this.lagMs = fs.vis(topic).lagMs;
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> rec, Collector<In> out) {
      In e = decode(rec.key(), rec.value(), rec.partition(), rec.offset(), rec.timestamp());
      if (src == In.VALIDATED) {
        e.traceparent = Kafka.header(rec.headers(), Kafka.TRACEPARENT);
      }
      out.collect(e);
    }

    /**
     * One record with its Kafka coordinates, from Kafka or from the Iceberg history (where the
     * coordinates and the ingest time are the recorded ones, ADR 0001 C1).
     */
    public In decode(byte[] key, byte[] value, int partition, long offset, long ingestTime) {
      In e = new In();
      e.src = src;
      e.ingest = ingestTime;
      e.partition = partition;
      e.offset = offset;
      e.visibleAt = e.ingest + lagMs;
      e.rank = rank;
      try {
        decode(codec.decode(value), e);
        if (keepRaw) {
          e.raw = value;
        }
      } catch (RuntimeException ex) {
        e.error = ex.getClass().getSimpleName() + ": " + ex.getMessage();
        e.raw = value;
        e.eventTime = e.ingest;
        e.memberToken = key == null ? null : new String(key, Kafkas.UTF8);
      }
      return e;
    }

    private void decode(GenericRecord g, In e) {
      switch (src) {
        case In.VALIDATED -> {
          e.requestId = str(g, "request_id");
          e.admissionId = str(g, "admission_id");
          e.requestType = str(g, "request_type");
          e.memberToken = str(g, "member_token");
          e.hospitalId = str(g, "hospital_id");
          e.city = str(g, "hospital_city");
          e.procedureCode = str(g, "procedure_code");
          e.roomCategory = str(g, "room_category");
          e.amount = ((Number) g.get("estimated_cost_paise")).longValue();
          e.phoneToken = str(g, "contact_phone_token");
          e.addressToken = str(g, "contact_address_token");
          e.eventTime = ((Number) g.get("event_time")).longValue();
          e.traceId = str(g, "trace_id");
          e.policyFound = (Boolean) g.get("policy_found");
          e.policyStartDate = optLong(g, "policy_start_date");
          e.sumInsuredPaise = optLong(g, "sum_insured_paise");
          e.siUtilisedPaise = optLong(g, "si_utilised_paise");
          e.roomCap = str(g, "room_cap");
          e.memberFound = (Boolean) g.get("member_found");
          e.memberCoveredFrom = optLong(g, "member_covered_from");
        }
        case In.STAY -> {
          e.requestId = str(g, "event_id");
          e.admissionId = str(g, "admission_id");
          e.memberToken = str(g, "member_token");
          e.hospitalId = str(g, "hospital_id");
          e.eventType = str(g, "event_type");
          e.amount = ((Number) g.get("amount_paise")).longValue();
          e.roomCategory = str(g, "room_category");
          e.eventTime = ((Number) g.get("event_time")).longValue();
          e.traceId = str(g, "trace_id");
        }
        default -> {
          e.requestId = str(g, "request_id");
          e.memberToken = str(g, "member_token");
          e.hospitalId = str(g, "hospital_id");
          e.requestType = str(g, "request_type");
          e.outcome = str(g, "outcome");
          e.isFinal = (Boolean) g.get("is_final");
          Long approved = optLong(g, "approved_amount_paise");
          e.amount = approved == null ? 0 : approved;
          e.eventTime = ((Number) g.get("decided_at")).longValue();
          e.traceId = str(g, "trace_id");
        }
      }
    }

    @Override
    public TypeInformation<In> getProducedType() {
      return TypeInformation.of(In.class);
    }

    public String topic() {
      return topic;
    }
  }

  /** Small helpers kept out of the hot path. */
  static final class Kafkas {
    static final java.nio.charset.Charset UTF8 = java.nio.charset.StandardCharsets.UTF_8;

    private Kafkas() {}
  }

  public static KafkaSource<In> source(
      JobSettings s, String group, Deserializer d, boolean bounded) {
    var b =
        KafkaSource.<In>builder()
            .setBootstrapServers(s.bootstrap)
            .setTopics(d.topic())
            .setGroupId(group)
            .setStartingOffsets(io.pulse.flink.common.Kafka.startingOffsets(s))
            .setProperties(io.pulse.flink.common.Kafka.properties(s))
            .setProperty("isolation.level", "read_committed")
            .setProperty("partition.discovery.interval.ms", "30000")
            .setProperty("fetch.max.wait.ms", "10")
            .setDeserializer(d);
    if (bounded) {
      b.setBounded(
          org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
              .latest());
    }
    return b.build();
  }

  /** Ingest-time ("visibility") watermarks: the request-time feature job (ADR 0029). */
  public static WatermarkStrategy<In> ingestTime(FeatureSet fs, String topic, boolean live) {
    long lag = fs.vis(topic).lagMs;
    return WatermarkStrategy.<In>forGenerator(
            IngestWatermarks.supplier(lag, fs.ingestWallclockLagMs, fs.ingestIdleMs, live))
        .withTimestampAssigner((SerializableTimestampAssigner<In>) (e, ts) -> e.visibleAt);
  }

  /**
   * Event-time watermarks with bounded out-of-orderness: the window job. Live, a partition that has
   * been silent for {@code idle_after} stops holding the others back (idleness). A bounded run (a
   * replay or backfill) must not use idleness: a partition that the reader merely has not reached
   * yet would be skipped, the watermark would jump ahead by hours of event time, and its records
   * would arrive as artificial late data.
   */
  public static WatermarkStrategy<In> eventTime(FeatureSet fs, boolean live) {
    WatermarkStrategy<In> wm =
        WatermarkStrategy.<In>forBoundedOutOfOrderness(Duration.ofMillis(fs.eventBoundMs))
            .withTimestampAssigner((SerializableTimestampAssigner<In>) (e, ts) -> e.eventTime);
    return live ? wm.withIdleness(Duration.ofMillis(fs.eventIdleMs)) : wm;
  }

  /** Read a topic, split off the undecodable records to {@code <topic>.dlq}. */
  public static SingleOutputStreamOperator<In> read(
      StreamExecutionEnvironment env,
      JobSettings s,
      String group,
      Deserializer d,
      WatermarkStrategy<In> wm,
      boolean bounded,
      String uidPrefix) {
    DataStream<In> raw =
        env.fromSource(source(s, group, d, bounded), wm, d.topic()).uid(uidPrefix + "src");
    return raw.process(new SplitErrors()).uid(uidPrefix + "split-errors").name("dlq split");
  }

  /** Valid records pass on; undecodable ones become dead letters. */
  public static final class SplitErrors extends ProcessFunction<In, In> {
    private static final long serialVersionUID = 1L;

    @Override
    public void processElement(In e, Context ctx, Collector<In> out) {
      if (e.error == null) {
        out.collect(e);
        return;
      }
      RawRecord r = new RawRecord();
      r.topic = e.topic();
      r.partition = e.partition;
      r.offset = e.offset;
      r.timestamp = e.ingest;
      r.key = e.memberToken == null ? null : e.memberToken.getBytes(Kafkas.UTF8);
      r.value = e.raw;
      ctx.output(DLQ, DeadLetter.of(r, "DESERIALIZATION_FAILED", new RuntimeException(e.error)));
    }
  }

  /** Is the where-filter satisfied? (all key = value pairs). */
  public static boolean matches(Map<String, String> where, In e) {
    for (Map.Entry<String, String> w : where.entrySet()) {
      if (!w.getValue().equals(e.field(w.getKey()))) {
        return false;
      }
    }
    return true;
  }
}
