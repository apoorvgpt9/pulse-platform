package io.pulse.flink.spikes;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Phase 0 spike 2: Kafka → Flink → Iceberg table registered in an Iceberg REST catalog.
 *
 * <p>Reads the records currently in {@code --topic} (bounded, so the job ends), writes them to
 * {@code ice.<namespace>.<table>}, and relies on the final checkpoint to commit the Iceberg
 * snapshot. The test then reads the table back with pyiceberg. Catalog properties are passed as
 * {@code --cat.<key> value}.
 */
public final class IcebergRestSpikeJob {

  private IcebergRestSpikeJob() {}

  public static void main(String[] args) throws Exception {
    ParameterTool p = ParameterTool.fromArgs(args);
    String bootstrap = p.get("bootstrap", "localhost:9092");
    String topic = p.get("topic", "spike.iceberg");
    String namespace = p.get("namespace", "spike");
    String table = p.get("table", "events");

    Map<String, String> catalogProps = new TreeMap<>();
    catalogProps.put("type", "iceberg");
    catalogProps.put("catalog-type", "rest");
    for (Map.Entry<String, String> e : p.toMap().entrySet()) {
      if (e.getKey().startsWith("cat.")) {
        catalogProps.put(e.getKey().substring(4), e.getValue());
      }
    }

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(2000);
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

    List<String> kv = new ArrayList<>();
    catalogProps.forEach((k, v) -> kv.add("'" + k + "'='" + v.replace("'", "''") + "'"));
    tEnv.executeSql("CREATE CATALOG ice WITH (" + String.join(", ", kv) + ")");
    tEnv.executeSql("CREATE DATABASE IF NOT EXISTS ice." + namespace);
    tEnv.executeSql(
        "CREATE TABLE IF NOT EXISTS ice."
            + namespace
            + "."
            + table
            + " (id BIGINT, payload STRING, kafka_partition INT, kafka_offset BIGINT)");

    KafkaSource<Row> source =
        KafkaSource.<Row>builder()
            .setBootstrapServers(bootstrap)
            .setTopics(topic)
            .setGroupId("spike-iceberg")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setBounded(OffsetsInitializer.latest())
            .setDeserializer(new CsvRowDeserializer())
            .build();

    DataStream<Row> rows =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka")
            .returns(CsvRowDeserializer.TYPE);
    tEnv.fromDataStream(rows).executeInsert("ice." + namespace + "." + table).await();
  }

  /** Parses {@code id,payload} values and keeps the Kafka coordinates. */
  static final class CsvRowDeserializer implements KafkaRecordDeserializationSchema<Row> {
    private static final long serialVersionUID = 1L;

    static final TypeInformation<Row> TYPE =
        Types.ROW_NAMED(
            new String[] {"id", "payload", "kafka_partition", "kafka_offset"},
            Types.LONG,
            Types.STRING,
            Types.INT,
            Types.LONG);

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Row> out) {
      String value = new String(record.value(), StandardCharsets.UTF_8);
      int comma = value.indexOf(',');
      out.collect(
          Row.of(
              Long.parseLong(value.substring(0, comma)),
              value.substring(comma + 1),
              record.partition(),
              record.offset()));
    }

    @Override
    public TypeInformation<Row> getProducedType() {
      return TYPE;
    }
  }
}
