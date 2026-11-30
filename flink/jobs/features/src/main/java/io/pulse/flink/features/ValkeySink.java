package io.pulse.flink.features;

import io.pulse.flink.features.windows.FeatureUpdate;
import io.valkey.Jedis;
import io.valkey.Pipeline;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/**
 * The online store (ADR 0011): writes are pipelined and flushed at every checkpoint (at least once)
 * and idempotent, so a replay after a failure rewrites the same values. Request vectors are plain
 * hashes; window values are written through a small Lua script that keeps the highest revision, so
 * an older revision replayed after a newer one cannot overwrite it.
 */
public final class ValkeySink<T> implements Sink<T> {
  private static final long serialVersionUID = 1L;

  /** Turns one element into Valkey commands on a pipeline. */
  public interface Writer<T> extends Serializable {
    void write(Pipeline p, T value);
  }

  private final String url;
  private final Writer<T> writer;
  private final int batch;

  public ValkeySink(String url, Writer<T> writer, int batch) {
    this.url = url;
    this.writer = writer;
    this.batch = batch;
  }

  @Override
  public SinkWriter<T> createWriter(WriterInitContext context) {
    URI u = URI.create(url);
    return new PipelinedWriter<>(new Jedis(u.getHost(), u.getPort()), writer, batch);
  }

  static final class PipelinedWriter<T> implements SinkWriter<T> {
    private final Jedis jedis;
    private final Writer<T> writer;
    private final int batch;
    private Pipeline pipeline;
    private int pending;

    PipelinedWriter(Jedis jedis, Writer<T> writer, int batch) {
      this.jedis = jedis;
      this.writer = writer;
      this.batch = batch;
      this.pipeline = jedis.pipelined();
    }

    @Override
    public void write(T element, Context context) {
      writer.write(pipeline, element);
      if (++pending >= batch) {
        sync();
      }
    }

    private void sync() {
      pipeline.sync();
      pipeline = jedis.pipelined();
      pending = 0;
    }

    @Override
    public void flush(boolean endOfInput) {
      if (pending > 0) {
        sync();
      }
    }

    @Override
    public void close() throws IOException {
      try {
        flush(true);
      } finally {
        jedis.close();
      }
    }
  }

  // --------------------------------------------------------------------------- the two layouts
  static final long VECTOR_TTL_S = 8L * 86_400L;
  static final long WINDOW_TTL_S = 3L * 86_400L;

  /** fv:{request_id} -> hash of feature name -> value ("" = null), plus the set id and times. */
  public static final class VectorWriter implements Writer<Enriched> {
    private static final long serialVersionUID = 1L;

    @Override
    public void write(Pipeline p, Enriched e) {
      Map<String, String> h = new HashMap<>();
      h.put("_feature_set", e.featureSet);
      h.put("_ingest_time", Long.toString(e.ingestTime));
      h.put("_event_time", Long.toString(e.eventTime));
      h.put("_late_visibility_exceptions", Integer.toString(e.lateVisibilityExceptions));
      for (int i = 0; i < e.names.size(); i++) {
        Double v = e.values.get(i);
        h.put(e.names.get(i), v == null ? "" : Double.toString(v));
      }
      String key = "fv:" + e.requestId;
      p.hset(key, h);
      p.expire(key, VECTOR_TTL_S);
    }
  }

  /**
   * fw:{feature_key} -> hash of window_start -> "revision|count|sum|value", highest revision wins.
   */
  public static final class WindowWriter implements Writer<FeatureUpdate> {
    private static final long serialVersionUID = 1L;
    static final String CAS =
        "local cur = redis.call('HGET', KEYS[1], ARGV[1]) "
            + "if cur then local rev = tonumber(string.match(cur, '^(-?%d+)|')) "
            + "if rev and rev >= tonumber(ARGV[2]) then return 0 end end "
            + "redis.call('HSET', KEYS[1], ARGV[1], ARGV[3]) "
            + "redis.call('EXPIRE', KEYS[1], ARGV[4]) return 1";

    @Override
    public void write(Pipeline p, FeatureUpdate u) {
      String field = u.start + "|" + u.end;
      String val =
          u.revision + "|" + u.count + "|" + u.sum + "|" + (u.value == null ? "" : u.value);
      List<String> args = new ArrayList<>();
      args.add(field);
      args.add(Integer.toString(u.revision));
      args.add(val);
      args.add(Long.toString(WINDOW_TTL_S));
      p.eval(CAS, List.of("fw:" + u.featureKey), args);
    }
  }
}
