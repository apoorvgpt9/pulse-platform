package io.pulse.flink.iceberg;

import io.pulse.flink.common.JobSettings;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * The Iceberg lake behind the REST catalog (Lakekeeper on RustFS at Tier A, ADR 0003 and 0015).
 *
 * <p>{@code raw.events} holds every raw event exactly once with its Kafka coordinates and its
 * recorded ingest time (ADR 0001 C1): the system of record for history once Kafka retention has
 * passed. {@code features.request_vectors} holds backfilled feature vectors, one feature-set
 * version per run.
 */
public final class Lake {
  private Lake() {}

  // `raw` is a reserved word in Flink SQL: every identifier is quoted
  public static final String RAW = "`ice`.`raw`.`events`";
  public static final String VECTORS = "`ice`.`features`.`request_vectors`";

  /** Catalog properties: Tier A defaults, overridden by {@code --cat.<key> value}. */
  public static Map<String, String> catalog(JobSettings s) {
    Map<String, String> p = new TreeMap<>();
    p.put("type", "iceberg");
    p.put("catalog-type", "rest");
    p.put("uri", s.get("cat.uri", "http://localhost:8281/catalog"));
    p.put("warehouse", s.get("cat.warehouse", "pulse"));
    p.put("io-impl", s.get("cat.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"));
    return p;
  }

  public static void register(StreamTableEnvironment tEnv, JobSettings s) {
    List<String> kv = new ArrayList<>();
    catalog(s).forEach((k, v) -> kv.add("'" + k + "'='" + v.replace("'", "''") + "'"));
    tEnv.executeSql("CREATE CATALOG ice WITH (" + String.join(", ", kv) + ")");
    tEnv.executeSql("CREATE DATABASE IF NOT EXISTS `ice`.`raw`");
    tEnv.executeSql("CREATE DATABASE IF NOT EXISTS `ice`.`features`");
    tEnv.executeSql(
        "CREATE TABLE IF NOT EXISTS "
            + RAW
            + " (topic STRING, kafka_partition INT, kafka_offset BIGINT,"
            + " ingest_time TIMESTAMP_LTZ(3), ingest_day DATE, record_key STRING,"
            + " record_value BYTES)"
            + " PARTITIONED BY (topic, ingest_day)"
            + " WITH ('format-version'='2', 'write.target-file-size-bytes'='134217728')");
    tEnv.executeSql(
        "CREATE TABLE IF NOT EXISTS "
            + VECTORS
            + " (feature_set STRING, backfill_run STRING, request_id STRING, member_token STRING,"
            + " hospital_id STRING, event_time TIMESTAMP_LTZ(3), ingest_time TIMESTAMP_LTZ(3),"
            + " source_partition INT, source_offset BIGINT, names ARRAY<STRING>,"
            + " feature_values ARRAY<DOUBLE>, late_visibility_exceptions INT)"
            + " PARTITIONED BY (feature_set)"
            + " WITH ('format-version'='2')");
  }
}
