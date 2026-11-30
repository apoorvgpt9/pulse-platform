package io.pulse.flink.features;

/**
 * One decoded input event (preauth.validated, stay.events or decisions) with its Kafka coordinates.
 * A flat POJO (Flink's PojoSerializer, evolvable) shared by both feature jobs; fields a topic does
 * not have stay null.
 */
public class In {
  public static final byte VALIDATED = 0;
  public static final byte STAY = 1;
  public static final byte DECISION = 2;

  public byte src;
  public long ingest; // LogAppendTime of this record
  public int partition;
  public long offset;
  public long eventTime; // event_time (requests, stay events) or decided_at (decisions)

  // ordering in the visibility domain (ADR 0029), filled by the job from the feature definitions
  public long visibleAt; // ingest + lag(topic)
  public int rank;

  public String requestId;
  public String admissionId;
  public String memberToken;
  public String hospitalId;
  public String city;
  public String procedureCode;
  public String requestType; // INITIAL | ENHANCEMENT | DISCHARGE (requests, decisions)
  public String eventType; // stay events
  public String outcome; // decisions
  public boolean isFinal;
  public long amount; // estimated_cost_paise | amount_paise
  public String phoneToken;
  public String addressToken;
  public String roomCategory;
  public String traceId;
  public String traceparent; // W3C trace context from the Kafka header (requests only; Phase 10)

  // policy state as of the request's event time (preauth.validated)
  public boolean policyFound;
  public Long policyStartDate;
  public Long sumInsuredPaise;
  public Long siUtilisedPaise;
  public String roomCap;
  public boolean memberFound;
  public Long memberCoveredFrom;

  // routing to a keyed feature operator (RequestFeaturesJob)
  public String key; // entity key
  public boolean query; // evaluate the entity's features for this request
  public boolean observe; // keep as an input of the entity's features

  public byte[] raw; // the original record (preauth.validated only, for preauth.enriched)
  public String error; // set when the record could not be decoded (routed to a dead-letter topic)

  public In() {}

  /** A copy without the raw bytes (what the keyed feature operators keep in state). */
  public In lite() {
    In c = new In();
    c.src = src;
    c.ingest = ingest;
    c.partition = partition;
    c.offset = offset;
    c.eventTime = eventTime;
    c.visibleAt = visibleAt;
    c.rank = rank;
    c.requestId = requestId;
    c.admissionId = admissionId;
    c.memberToken = memberToken;
    c.hospitalId = hospitalId;
    c.city = city;
    c.procedureCode = procedureCode;
    c.requestType = requestType;
    c.eventType = eventType;
    c.outcome = outcome;
    c.isFinal = isFinal;
    c.amount = amount;
    c.phoneToken = phoneToken;
    c.addressToken = addressToken;
    c.roomCategory = roomCategory;
    c.traceId = traceId;
    c.policyFound = policyFound;
    c.policyStartDate = policyStartDate;
    c.sumInsuredPaise = sumInsuredPaise;
    c.siUtilisedPaise = siUtilisedPaise;
    c.roomCap = roomCap;
    c.memberFound = memberFound;
    c.memberCoveredFrom = memberCoveredFrom;
    return c;
  }

  /** The value of a field named as in the Avro contracts (for `where:` filters). */
  public String field(String name) {
    return switch (name) {
      case "request_type" -> requestType;
      case "event_type" -> eventType;
      case "outcome" -> outcome;
      case "is_final" -> Boolean.toString(isFinal);
      case "hospital_id" -> hospitalId;
      case "admission_id" -> admissionId;
      case "member_token" -> memberToken;
      case "procedure_code" -> procedureCode;
      case "hospital_city" -> city;
      default -> throw new IllegalArgumentException("unknown field " + name);
    };
  }

  public long longField(String name) {
    return switch (name) {
      case "estimated_cost_paise", "amount_paise" -> amount;
      default -> throw new IllegalArgumentException("unknown numeric field " + name);
    };
  }

  /**
   * Is this input visible to request q? Compares (visibleAt, rank, partition, offset) with q's
   * (ingest, rank, partition, offset), left to right (ADR 0029).
   */
  public boolean visibleTo(In q) {
    if (visibleAt != q.ingest) {
      return visibleAt < q.ingest;
    }
    if (rank != q.rank) {
      return rank < q.rank;
    }
    if (partition != q.partition) {
      return partition < q.partition;
    }
    return offset < q.offset;
  }

  /** Total order of inputs in the visibility domain (for deterministic sketch insertion). */
  public static int compareVisibility(In a, In b) {
    int c = Long.compare(a.visibleAt, b.visibleAt);
    if (c == 0) {
      c = Integer.compare(a.rank, b.rank);
    }
    if (c == 0) {
      c = Integer.compare(a.partition, b.partition);
    }
    if (c == 0) {
      c = Long.compare(a.offset, b.offset);
    }
    return c;
  }

  public String topic() {
    return switch (src) {
      case VALIDATED -> "preauth.validated";
      case STAY -> "stay.events";
      default -> "decisions";
    };
  }
}
