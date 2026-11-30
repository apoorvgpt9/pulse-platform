package io.pulse.flink.common;

import java.io.Serializable;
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
