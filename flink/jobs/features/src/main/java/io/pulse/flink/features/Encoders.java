package io.pulse.flink.features;

import io.pulse.flink.common.AvroCodec;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RegistryClient;
import io.pulse.flink.features.windows.FeatureUpdate;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** POJOs to Avro (Confluent wire format) for preauth.enriched and features.updates. */
public final class Encoders {
  private Encoders() {}

  /** preauth.enriched, keyed by member_token (the decision path's partitioning). */
  public static final class EnrichedEncoder implements Kafka.Encoder<Enriched> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    public EnrichedEncoder(RegistryClient registry) {
      this.codec =
          new AvroCodec("preauth.enriched", AvroCodec.bundled("preauth.enriched", 1), registry);
    }

    @Override
    public byte[] key(Enriched e) {
      return Kafka.utf8(e.memberToken);
    }

    @Override
    public String traceparent(Enriched e) {
      return e.traceparent;
    }

    @Override
    public byte[] value(Enriched e) {
      Schema s = codec.schema();
      GenericRecord g = new GenericData.Record(s);
      g.put("request_id", e.requestId);
      g.put("revision", e.revision);
      g.put("validated", ByteBuffer.wrap(e.validated));
      g.put("member_token", e.memberToken);
      g.put("hospital_id", e.hospitalId);
      g.put("event_time", e.eventTime);
      g.put("ingest_time", e.ingestTime);
      g.put("feature_set", e.featureSet);
      Schema item = s.getField("features").schema().getElementType();
      List<GenericRecord> fv = new ArrayList<>(e.names.size());
      for (int i = 0; i < e.names.size(); i++) {
        GenericRecord f = new GenericData.Record(item);
        f.put("name", e.names.get(i));
        f.put("version", e.versions.get(i));
        f.put("value", e.values.get(i));
        f.put("exact", e.exact.get(i));
        fv.add(f);
      }
      g.put("features", fv);
      g.put("late_visibility_exceptions", e.lateVisibilityExceptions);
      g.put("trace_id", e.traceId);
      return codec.encode(g);
    }
  }

  /** features.updates, keyed by feature_key (compacted: the latest revision per key survives). */
  public static final class UpdateEncoder implements Kafka.Encoder<FeatureUpdate> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    public UpdateEncoder(RegistryClient registry) {
      this.codec =
          new AvroCodec("features.updates", AvroCodec.bundled("features.updates", 1), registry);
    }

    @Override
    public byte[] key(FeatureUpdate u) {
      // one compacted record per window: feature key plus window bounds
      return Kafka.utf8(u.featureKey + "|" + u.start + "|" + u.end);
    }

    @Override
    public byte[] value(FeatureUpdate u) {
      Schema s = codec.schema();
      GenericRecord g = new GenericData.Record(s);
      g.put("feature_key", u.featureKey);
      g.put("feature", u.feature);
      g.put("feature_version", u.featureVersion);
      g.put("entity_id", u.entity);
      g.put("sub_key", u.sub);
      g.put(
          "window_kind",
          new GenericData.EnumSymbol(s.getField("window_kind").schema(), u.windowKind));
      g.put("window_start", u.start);
      g.put("window_end", u.end);
      g.put("count", u.count);
      g.put("sum", u.sum);
      g.put("value", u.value);
      g.put("revision", u.revision);
      g.put("is_correction", u.isCorrection);
      g.put("emitted_at", u.emittedAt);
      return codec.encode(g);
    }
  }
}
