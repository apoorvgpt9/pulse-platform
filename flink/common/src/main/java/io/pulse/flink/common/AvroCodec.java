package io.pulse.flink.common;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

/**
 * Avro in the Confluent wire format: magic byte 0, 4-byte big-endian schema id, Avro binary.
 *
 * <p>Reading resolves whatever writer schema a record was produced with (looked up by id) to this
 * job's reader schema, so a job compiled against v1 keeps reading while producers move to v2 (B5).
 * Writing registers the reader schema under {@code <topic>-value} once, then stamps its id.
 */
public final class AvroCodec implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final byte MAGIC = 0;

  private final String topic;
  private final String readerSchemaJson;
  private final RegistryClient registry;
  private transient Schema reader;
  private transient int writerId = -1;
  private transient Map<Integer, GenericDatumReader<GenericRecord>> readers;
  private transient GenericDatumWriter<GenericRecord> writer;

  public AvroCodec(String topic, Schema readerSchema, RegistryClient registry) {
    this.topic = topic;
    this.readerSchemaJson = readerSchema.toString();
    this.registry = registry;
  }

  /** Load {@code /avro/<topic>/v<version>.avsc} from the job jar (copied from schemas/avro). */
  public static Schema bundled(String topic, int version) {
    String path = "/avro/" + topic + "/v" + version + ".avsc";
    try (InputStream in = AvroCodec.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new IllegalStateException("schema not bundled: " + path);
      }
      return new Schema.Parser().parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public Schema schema() {
    if (reader == null) {
      reader = new Schema.Parser().parse(readerSchemaJson);
      readers = new HashMap<>();
    }
    return reader;
  }

  public GenericRecord decode(byte[] bytes) {
    ByteBuffer buf = ByteBuffer.wrap(bytes);
    if (bytes.length < 5 || buf.get() != MAGIC) {
      throw new IllegalArgumentException(topic + ": not Confluent-framed Avro");
    }
    int id = buf.getInt();
    schema();
    GenericDatumReader<GenericRecord> r =
        readers.computeIfAbsent(id, k -> new GenericDatumReader<>(registry.schemaById(k), reader));
    try {
      BinaryDecoder dec = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.length - 5, null);
      return r.read(null, dec);
    } catch (IOException e) {
      throw new UncheckedIOException(topic + ": cannot decode Avro with writer schema " + id, e);
    }
  }

  public byte[] encode(GenericRecord value) {
    if (writer == null) {
      writer = new GenericDatumWriter<>(schema());
      writerId = registry.register(topic + "-value", schema());
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(256);
    out.write(MAGIC);
    out.write(ByteBuffer.allocate(4).putInt(writerId).array(), 0, 4);
    try {
      BinaryEncoder enc = EncoderFactory.get().directBinaryEncoder(out, null);
      writer.write(value, enc);
      enc.flush();
    } catch (IOException e) {
      throw new UncheckedIOException(topic + ": cannot encode", e);
    }
    return out.toByteArray();
  }
}
