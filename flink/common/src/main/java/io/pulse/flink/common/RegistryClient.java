package io.pulse.flink.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.avro.Schema;

/**
 * A minimal Confluent-compatible schema registry client (Apicurio's ccompat API at every tier, ADR
 * 0002). Writer schemas are immutable per id, so they are cached forever.
 */
public final class RegistryClient implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String CT = "application/vnd.schemaregistry.v1+json";

  private final String baseUrl;
  private transient HttpClient http;
  private transient Map<Integer, Schema> byId;

  public RegistryClient(String baseUrl) {
    this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
  }

  private HttpClient http() {
    if (http == null) {
      http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
      byId = new ConcurrentHashMap<>();
    }
    return http;
  }

  private JsonNode call(HttpRequest req) {
    try {
      HttpResponse<String> resp = http().send(req, HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() >= 300) {
        throw new IllegalStateException(
            "registry " + req.uri() + " -> " + resp.statusCode() + ": " + resp.body());
      }
      return JSON.readTree(resp.body());
    } catch (IOException e) {
      throw new IllegalStateException("registry call failed: " + req.uri(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted calling the registry", e);
    }
  }

  /** The writer schema for a Confluent schema id. */
  public Schema schemaById(int id) {
    http();
    return byId.computeIfAbsent(
        id,
        k -> {
          JsonNode n =
              call(
                  HttpRequest.newBuilder(URI.create(baseUrl + "/schemas/ids/" + k))
                      .timeout(Duration.ofSeconds(10))
                      .GET()
                      .build());
          return new Schema.Parser().parse(n.get("schema").asText());
        });
  }

  /** Register (or find) a schema under a subject; returns its id. Idempotent. */
  public int register(String subject, Schema schema) {
    try {
      String body = JSON.writeValueAsString(Map.of("schema", schema.toString()));
      JsonNode n =
          call(
              HttpRequest.newBuilder(URI.create(baseUrl + "/subjects/" + subject + "/versions"))
                  .timeout(Duration.ofSeconds(10))
                  .header("Content-Type", CT)
                  .POST(HttpRequest.BodyPublishers.ofString(body))
                  .build());
      int id = n.get("id").asInt();
      http();
      byId.putIfAbsent(id, schema);
      return id;
    } catch (IOException e) {
      throw new IllegalStateException("cannot encode schema", e);
    }
  }
}
