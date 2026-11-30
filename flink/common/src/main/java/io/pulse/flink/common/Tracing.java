package io.pulse.flink.common;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import java.io.Serializable;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One OpenTelemetry span per hop on the decision path (Phase 10, ADR 0018).
 *
 * <p>Trace context travels in the W3C {@code traceparent} Kafka header. A hop's span starts at its
 * input record's broker timestamp (LogAppendTime: when the hop could first have seen it) and ends
 * when the hop emits its output, so consecutive spans tile the request's journey. Spans are built
 * with explicit timestamps and parents, never through thread-local context, and the SDK of a job is
 * shut down when its last operator closes: a leaked exporter thread would pin the job's class
 * loader and, over many submissions, exhaust the TaskManager's metaspace (Phase 7 lesson).
 */
public final class Tracing {
  private Tracing() {}

  /** Where to export, or {@link #off()}; serialisable so functions can carry it. */
  public static final class Config implements Serializable {
    private static final long serialVersionUID = 1L;
    public final String endpoint; // e.g. http://127.0.0.1:4318/v1/traces, or null (off)
    public final String service;

    public Config(String endpoint, String service) {
      this.endpoint = endpoint == null || endpoint.isBlank() ? null : endpoint;
      this.service = service;
    }

    public static Config off() {
      return new Config(null, "off");
    }

    public static Config from(JobSettings s, String service) {
      return new Config(s.get("otlp-endpoint", ""), service);
    }

    public boolean enabled() {
      return endpoint != null;
    }
  }

  private static OpenTelemetrySdk sdk;
  private static int users;

  /** Call from {@code open()}; returns a tracer, or null when tracing is off. */
  public static synchronized Tracer acquire(Config c) {
    if (!c.enabled()) {
      return null;
    }
    if (sdk == null) {
      OtlpHttpSpanExporter exporter =
          OtlpHttpSpanExporter.builder()
              .setEndpoint(c.endpoint)
              .setTimeout(Duration.ofSeconds(5))
              .build();
      SdkTracerProvider provider =
          SdkTracerProvider.builder()
              .setResource(
                  Resource.getDefault()
                      .merge(
                          Resource.create(
                              Attributes.of(AttributeKey.stringKey("service.name"), c.service))))
              .addSpanProcessor(
                  BatchSpanProcessor.builder(exporter)
                      .setScheduleDelay(Duration.ofSeconds(1))
                      .build())
              .build();
      sdk = OpenTelemetrySdk.builder().setTracerProvider(provider).build();
    }
    users++;
    return sdk.getTracer("io.pulse.flink", "1");
  }

  /** Call from {@code close()}: flushes and shuts the SDK down with its last user. */
  public static synchronized void release(Config c) {
    if (!c.enabled() || sdk == null) {
      return;
    }
    users--;
    if (users <= 0) {
      sdk.getSdkTracerProvider().shutdown().join(10, TimeUnit.SECONDS);
      sdk = null;
      users = 0;
    }
  }

  /** Parses a W3C traceparent ({@code 00-<trace>-<span>-<flags>}); null if absent or invalid. */
  public static SpanContext parent(String traceparent) {
    if (traceparent == null) {
      return null;
    }
    String[] p = traceparent.trim().split("-", -1);
    if (p.length != 4 || p[1].length() != 32 || p[2].length() != 16) {
      return null;
    }
    SpanContext sc =
        SpanContext.createFromRemoteParent(
            p[1], p[2], TraceFlags.getSampled(), TraceState.getDefault());
    return sc.isValid() ? sc : null;
  }

  public static String traceparent(SpanContext sc) {
    return "00-" + sc.getTraceId() + "-" + sc.getSpanId() + "-01";
  }

  /**
   * Records one finished hop span (start = input's broker timestamp, end = now) under the input's
   * trace and returns the traceparent for the output record; returns the input's traceparent
   * unchanged when tracing is off or the input carried none.
   */
  public static String hop(
      Tracer tracer,
      String name,
      String inputTraceparent,
      long startEpochMs,
      Map<String, String> attrs) {
    SpanContext parent = parent(inputTraceparent);
    if (tracer == null || parent == null) {
      return inputTraceparent;
    }
    var b =
        tracer
            .spanBuilder(name)
            .setSpanKind(SpanKind.CONSUMER)
            .setParent(Context.root().with(Span.wrap(parent)))
            .setStartTimestamp(startEpochMs, TimeUnit.MILLISECONDS);
    attrs.forEach(b::setAttribute);
    Span span = b.startSpan();
    span.end();
    return traceparent(span.getSpanContext());
  }
}
