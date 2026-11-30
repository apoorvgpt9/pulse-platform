package io.pulse.flink.policy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulse.flink.common.AvroCodec;
import io.pulse.flink.common.DeadLetter;
import io.pulse.flink.common.RawRecord;
import io.pulse.flink.common.RegistryClient;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Bytes to POJOs. Anything undecodable goes to the dead-letter side output with a reason. */
public final class Decoders {
  private Decoders() {}

  public static final OutputTag<DeadLetter> DLQ =
      new OutputTag<>("dlq", TypeInformation.of(DeadLetter.class));

  static String str(GenericRecord r, String f) {
    Object v = r.get(f);
    return v == null ? null : v.toString();
  }

  static long lng(GenericRecord r, String f) {
    return ((Number) r.get(f)).longValue();
  }

  /** preauth.requested (Avro, any registered writer version) -> PreauthRequest. */
  public static final class Requests extends ProcessFunction<RawRecord, PreauthRequest> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    public Requests(RegistryClient registry) {
      this.codec =
          new AvroCodec("preauth.requested", AvroCodec.bundled("preauth.requested", 1), registry);
    }

    @Override
    public void processElement(RawRecord raw, Context ctx, Collector<PreauthRequest> out) {
      GenericRecord g;
      try {
        g = codec.decode(raw.value);
      } catch (RuntimeException e) {
        ctx.output(DLQ, DeadLetter.of(raw, "DESERIALIZATION_FAILED", e));
        return;
      }
      PreauthRequest r = new PreauthRequest();
      r.eventId = str(g, "event_id");
      r.requestId = str(g, "request_id");
      r.admissionId = str(g, "admission_id");
      r.requestType = str(g, "request_type");
      r.memberToken = str(g, "member_token");
      r.policyId = str(g, "policy_id");
      r.hospitalId = str(g, "hospital_id");
      r.hospitalCity = str(g, "hospital_city");
      r.doctorId = str(g, "doctor_id");
      r.diagnosisCode = str(g, "diagnosis_code");
      r.procedureCode = str(g, "procedure_code");
      r.roomCategory = str(g, "room_category");
      r.estimatedCostPaise = lng(g, "estimated_cost_paise");
      r.contactPhoneToken = str(g, "contact_phone_token");
      r.contactAddressToken = str(g, "contact_address_token");
      r.eventTime = lng(g, "event_time");
      r.traceId = str(g, "trace_id");
      r.ingestTime = raw.timestamp;
      r.traceparent = raw.traceparent;
      r.sourcePartition = raw.partition;
      r.sourceOffset = raw.offset;
      if (r.estimatedCostPaise < 0 || r.requestId == null || r.policyId == null) {
        ctx.output(
            DLQ,
            DeadLetter.of(raw, "VALIDATION_FAILED", new IllegalArgumentException("bad request")));
        return;
      }
      out.collect(r);
    }
  }

  /** provider.status (Avro) -> ProviderStatus. */
  public static final class Providers extends ProcessFunction<RawRecord, ProviderStatus> {
    private static final long serialVersionUID = 1L;
    private final AvroCodec codec;

    public Providers(RegistryClient registry) {
      this.codec =
          new AvroCodec("provider.status", AvroCodec.bundled("provider.status", 1), registry);
    }

    @Override
    public void processElement(RawRecord raw, Context ctx, Collector<ProviderStatus> out) {
      try {
        GenericRecord g = codec.decode(raw.value);
        ProviderStatus s = new ProviderStatus();
        s.hospitalId = str(g, "hospital_id");
        s.status = str(g, "status");
        s.reasonCode = str(g, "reason_code");
        s.effectiveFrom = lng(g, "effective_from");
        s.eventTime = lng(g, "event_time");
        out.collect(s);
      } catch (RuntimeException e) {
        ctx.output(DLQ, DeadLetter.of(raw, "DESERIALIZATION_FAILED", e));
      }
    }
  }

  /**
   * policy.changes: Debezium's JSON change envelope (no embedded schema). Only inserts and snapshot
   * reads exist: the source tables are insert-only (bitemporal versions).
   */
  public static final class Debezium extends ProcessFunction<RawRecord, PolicyEvent> {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper JSON = new ObjectMapper();

    @Override
    public void processElement(RawRecord raw, Context ctx, Collector<PolicyEvent> out) {
      if (raw.value == null) {
        return; // tombstone
      }
      try {
        JsonNode env = JSON.readTree(raw.value);
        String op = env.path("op").asText();
        if (!"c".equals(op) && !"r".equals(op)) {
          ctx.output(
              DLQ, DeadLetter.of(raw, "VALIDATION_FAILED", new IllegalStateException("op " + op)));
          return;
        }
        JsonNode a = env.get("after");
        String table = env.path("source").path("table").asText();
        if ("policy_versions".equals(table)) {
          PolicyVersion v = new PolicyVersion();
          v.policyId = a.get("policy_id").asText();
          v.versionNo = a.get("version_no").asInt();
          v.effectiveFrom = a.get("effective_from").asLong();
          v.recordedAt = a.get("recorded_at").asLong();
          v.status = a.get("status").asText();
          v.policyType = a.get("policy_type").asText();
          v.city = a.get("city").asText();
          v.startDate = a.get("start_date").asLong();
          v.sumInsuredPaise = a.get("sum_insured_paise").asLong();
          v.siUtilisedPaise = a.get("si_utilised_paise").asLong();
          v.roomCap = a.get("room_cap").asText();
          out.collect(PolicyEvent.of(v));
        } else if ("member_versions".equals(table)) {
          MemberVersion v = new MemberVersion();
          v.memberToken = a.get("member_token").asText();
          v.versionNo = a.get("version_no").asInt();
          v.effectiveFrom = a.get("effective_from").asLong();
          v.recordedAt = a.get("recorded_at").asLong();
          v.policyId = a.get("policy_id").asText();
          v.status = a.get("status").asText();
          v.coveredFrom = a.get("covered_from").asLong();
          v.relation = a.get("relation").asText();
          v.ageBand = a.get("age_band").asText();
          v.gender = a.get("gender").asText();
          v.pedCodes = a.path("ped_codes").asText("");
          out.collect(PolicyEvent.of(v));
        } else {
          ctx.output(
              DLQ, DeadLetter.of(raw, "VALIDATION_FAILED", new IllegalStateException(table)));
        }
      } catch (java.io.IOException | RuntimeException e) {
        ctx.output(DLQ, DeadLetter.of(raw, "DESERIALIZATION_FAILED", e));
      }
    }
  }
}
