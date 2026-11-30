package io.pulse.flink.iceberg;

import io.pulse.flink.common.JobSettings;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RawRecord;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

/**
 * Phase 7: every raw event, exactly once, into {@code ice.raw.events} (ADR 0015).
 *
 * <p>The Iceberg sink commits data files when a Flink checkpoint completes, and the Kafka offsets
 * are part of the same checkpoint, so a failure replays exactly the events whose files were not
 * committed: no loss, no duplicate rows (B2). Each row keeps the Kafka coordinates and the recorded
 * ingest time (LogAppendTime), which is what the point-in-time backfill needs (ADR 0001 C1). Values
 * stay the bytes as produced (Confluent-framed Avro, or Debezium JSON for policy.changes). {@code
 * --bounded true} copies what is in the topics now and stops (tests, catch-up).
 */
public final class IcebergSinkJob {
  private IcebergSinkJob() {}

  static final String DEFAULT_TOPICS =
      "preauth.requested,stay.events,provider.status,policy.changes,investigation.outcomes,"
          + "reviewer.actions,preauth.validated,policy.corrections,preauth.enriched,features.updates,"
          + "decisions,sla.actions";

  static final TypeInformation<Row> ROW =
      Types.ROW_NAMED(
          new String[] {
            "topic",
            "kafka_partition",
            "kafka_offset",
            "ingest_time",
            "ingest_day",
            "record_key",
            "record_value"
          },
          Types.STRING,
          Types.INT,
          Types.LONG,
          Types.INSTANT,
          Types.LOCAL_DATE,
          Types.STRING,
          Types.PRIMITIVE_ARRAY(Types.BYTE));

  public static void main(String[] args) throws Exception {
    JobSettings s = JobSettings.from(args);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(s.parallelism);
    env.enableCheckpointing(s.checkpointMs);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
    Lake.register(tEnv, s);

    String[] topics = s.get("topics", DEFAULT_TOPICS).split(",");
    KafkaSource<RawRecord> source;
    if (Boolean.parseBoolean(s.get("bounded", "false"))) {
      source =
          KafkaSource.<RawRecord>builder()
              .setBootstrapServers(s.bootstrap)
              .setTopics(topics)
              .setGroupId(s.get("group", "flink-iceberg-sink"))
              .setStartingOffsets(Kafka.startingOffsets(s))
              .setProperties(Kafka.properties(s))
              .setProperty("isolation.level", "read_committed")
              .setBounded(OffsetsInitializer.latest())
              .setDeserializer(new Kafka.RawDeserializer())
              .build();
    } else {
      source = Kafka.rawSource(s, s.get("group", "flink-iceberg-sink"), topics);
    }
    DataStream<Row> rows =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka (all topics)")
            .uid("ice-src")
            .map(new ToRow())
            .returns(ROW)
            .uid("ice-to-row")
            .name("raw event row");
    tEnv.fromDataStream(rows).executeInsert(Lake.RAW);
  }

  /** A raw record as a lake row; the day partition is the ingest day in UTC. */
  static final class ToRow implements MapFunction<RawRecord, Row> {
    private static final long serialVersionUID = 1L;

    @Override
    public Row map(RawRecord r) {
      Instant t = Instant.ofEpochMilli(r.timestamp);
      return Row.of(
          r.topic,
          r.partition,
          r.offset,
          t,
          LocalDate.ofInstant(t, ZoneOffset.UTC),
          r.key == null ? null : new String(r.key, StandardCharsets.UTF_8),
          r.value);
    }
  }
}
