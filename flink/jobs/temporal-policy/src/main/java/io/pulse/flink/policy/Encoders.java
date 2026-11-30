package io.pulse.flink.policy;

import io.pulse.flink.common.AvroCodec;
import io.pulse.flink.common.Kafka;
import io.pulse.flink.common.RegistryClient;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** POJOs to Avro (Confluent wire format) for preauth.validated and policy.corrections. */
public final class Encoders {
  private Encoders() {}

  static GenericRecord validatedRecord(AvroCodec codec, Validated v) {
    PreauthRequest r = v.request;
    GenericRecord g = new GenericData.Record(codec.schema());
    g.put("request_id", r.requestId);
    g.put("revision", v.revision);
    g.put("request_event_id", r.eventId);
    g.put("admission_id", r.admissionId);
    g.put("request_type", r.requestType);
    g.put("member_token", r.memberToken);
    g.put("policy_id", r.policyId);
    g.put("hospital_id", r.hospitalId);
    g.put("hospital_city", r.hospitalCity);
    g.put("doctor_id", r.doctorId);
    g.put("diagnosis_code", r.diagnosisCode);
    g.put("procedure_code", r.procedureCode);
    g.put("room_category", r.roomCategory);
    g.put("estimated_cost_paise", r.estimatedCostPaise);
    g.put("contact_phone_token", r.contactPhoneToken);
    g.put("contact_address_token", r.contactAddressToken);
    g.put("event_time", r.eventTime);
    g.put("ingest_time", r.ingestTime);
    g.put("source_partition", r.sourcePartition);
    g.put("source_offset", r.sourceOffset);
    g.put("trace_id", r.traceId);
    g.put("policy_found", v.policyFound);
    g.put("policy_version_no", v.policyVersionNo);
    g.put("policy_status", v.policyStatus);
    g.put("policy_start_date", v.policyStartDate);
    g.put("sum_insured_paise", v.sumInsuredPaise);
    g.put("si_utilised_paise", v.siUtilisedPaise);
    g.put("room_cap", v.roomCap);
    g.put("member_found", v.memberFound);
    g.put("member_version_no", v.memberVersionNo);
    g.put("member_status", v.memberStatus);
    g.put("member_covered_from", v.memberCoveredFrom);
    g.put("member_ped_codes", v.memberPedCodes);
    g.put("member_age_band", v.memberAgeBand);
    g.put("member_gender", v.memberGender);
    g.put("hospital_network_status", v.hospitalNetworkStatus);
    return g;
  }

  static String stableId(String... parts) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      byte[] d = md.digest(String.join("\u001f", parts).getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(d, 0, 16);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  public static final class ValidatedEncoder implements Kafka.Encoder<Validated> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    public ValidatedEncoder(RegistryClient registry) {
      this.codec =
          new AvroCodec("preauth.validated", AvroCodec.bundled("preauth.validated", 1), registry);
    }

    @Override
    public byte[] key(Validated v) {
      return Kafka.utf8(v.request.memberToken);
    }

    @Override
    public byte[] value(Validated v) {
      return codec.encode(validatedRecord(codec, v));
    }

    @Override
    public String traceparent(Validated v) {
      return v.traceparent;
    }
  }

  public static final class CorrectionEncoder implements Kafka.Encoder<Correction> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec validated;
    private final AvroCodec codec;

    public CorrectionEncoder(RegistryClient registry) {
      this.validated =
          new AvroCodec("preauth.validated", AvroCodec.bundled("preauth.validated", 1), registry);
      this.codec =
          new AvroCodec("policy.corrections", AvroCodec.bundled("policy.corrections", 1), registry);
    }

    @Override
    public byte[] key(Correction c) {
      return Kafka.utf8(c.validated.request.memberToken);
    }

    @Override
    public byte[] value(Correction c) {
      PreauthRequest r = c.validated.request;
      GenericRecord g = new GenericData.Record(codec.schema());
      g.put("correction_id", stableId(r.requestId, Integer.toString(c.validated.revision)));
      g.put("request_id", r.requestId);
      g.put("member_token", r.memberToken);
      g.put("revision", c.validated.revision);
      g.put(
          "validated",
          java.nio.ByteBuffer.wrap(validated.encode(validatedRecord(validated, c.validated))));
      g.put("changed_fields", c.changedFields);
      g.put("cause_table", c.causeTable);
      g.put("cause_version_no", c.causeVersionNo);
      g.put("cause_recorded_at", c.causeRecordedAt);
      g.put("trace_id", r.traceId);
      return codec.encode(g);
    }
  }
}
