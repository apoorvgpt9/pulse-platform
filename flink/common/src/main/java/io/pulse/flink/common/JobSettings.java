package io.pulse.flink.common;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.util.ParameterTool;

/**
 * Settings shared by every PULSE job. One code path at every tier: only these values differ
 * (PULSE_PROFILE in PLAN.md §3). Pass as {@code --key value}; Kafka client properties as {@code
 * --kafka.<property> value} (e.g. TLS settings at Tier B).
 */
public final class JobSettings implements Serializable {
  private static final long serialVersionUID = 1L;

  public final String bootstrap;
  public final String registryUrl;
  public final long checkpointMs;
  public final int parallelism;
  public final String startFrom; // committed | earliest | latest
  public final Map<String, String> kafka;
  private final Map<String, String> all;

  private JobSettings(ParameterTool p) {
    this.bootstrap = p.get("bootstrap", "localhost:9092");
    this.registryUrl = p.get("registry", "http://localhost:8081/apis/ccompat/v7");
    this.checkpointMs = p.getLong("checkpoint-ms", 10_000L);
    this.parallelism = p.getInt("parallelism", 2);
    this.startFrom = p.get("start-from", "committed");
    this.kafka = new HashMap<>();
    this.all = new HashMap<>(p.toMap());
    // Tier B: TLS settings whose values are secrets (keystore passwords) come from a properties
    // file that an
    // init container assembles from the KafkaUser secret, so they never appear in job arguments
    String file = p.get("kafka-properties-file", null);
    if (file != null) {
      java.util.Properties props = new java.util.Properties();
      try (java.io.Reader r =
          java.nio.file.Files.newBufferedReader(
              java.nio.file.Path.of(file), StandardCharsets.UTF_8)) {
        props.load(r);
      } catch (java.io.IOException e) {
        throw new IllegalArgumentException("cannot read Kafka properties file " + file, e);
      }
      props.stringPropertyNames().forEach(k -> kafka.put(k, props.getProperty(k)));
    }
    for (Map.Entry<String, String> e : p.toMap().entrySet()) {
      if (e.getKey().startsWith("kafka.")) {
        kafka.put(e.getKey().substring(6), e.getValue());
      }
    }
  }

  public static JobSettings from(String[] args) {
    return new JobSettings(ParameterTool.fromArgs(args));
  }

  public String get(String key, String def) {
    return all.getOrDefault(key, def);
  }

  public long getLong(String key, long def) {
    String v = all.get(key);
    return v == null ? def : Long.parseLong(v);
  }

  public RegistryClient registry() {
    return new RegistryClient(registryUrl);
  }
}
