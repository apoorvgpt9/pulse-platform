package io.pulse.flink.features;

import com.tdunning.math.stats.MergingDigest;
import io.pulse.flink.common.FeatureSet.Feature;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Point-in-time feature evaluation: pure functions of (definition, request, the inputs visible to
 * it). The Python offline reference (src/pulse/features/offline.py) implements the same arithmetic
 * from the same YAML, operation for operation, so exact features agree bit for bit (S4, B4).
 */
public final class PitFeatures {
  private PitFeatures() {}

  static final double DAY_MS = 86_400_000.0;
  static final List<String> ROOMS = List.of("GENERAL", "SEMI_PRIVATE", "PRIVATE", "SUITE", "ICU");

  static byte src(String topic) {
    return switch (topic) {
      case "preauth.validated" -> In.VALIDATED;
      case "stay.events" -> In.STAY;
      case "decisions" -> In.DECISION;
      default -> throw new IllegalArgumentException(topic);
    };
  }

  /** In the feature's trailing event-time window [t - w, t) (w = 0: everything before t). */
  static boolean inWindow(Feature f, In x, long t) {
    return x.eventTime < t && (f.windowMs == 0 || x.eventTime >= t - f.windowMs);
  }

  static boolean selected(Feature f, In x, long t) {
    return x.src == src(f.source) && Inputs.matches(f.where, x) && inWindow(f, x, t);
  }

  /** One stateful feature for request q over the inputs visible to q (any order). */
  public static Double eval(Feature f, In q, List<In> visible) {
    long t = q.eventTime;
    switch (f.agg) {
      case "count" -> {
        long n = 0;
        for (In x : visible) {
          if (selected(f, x, t)) {
            n++;
          }
        }
        return (double) n;
      }
      case "sum" -> {
        long sum = 0;
        for (In x : visible) {
          if (selected(f, x, t)) {
            sum += x.longField(f.field);
          }
        }
        return (double) sum * f.scale;
      }
      case "mean" -> {
        long n = 0;
        long sum = 0;
        for (In x : visible) {
          if (selected(f, x, t)) {
            n++;
            sum += x.longField(f.field);
          }
        }
        return n == 0 ? null : (double) sum / n * f.scale;
      }
      case "ratio" -> {
        long den = 0;
        long num = 0;
        for (In x : visible) {
          if (selected(f, x, t)) {
            den++;
            if (Inputs.matches(f.numerator, x)) {
              num++;
            }
          }
        }
        return den == 0 ? null : (double) num / den;
      }
      case "open_stays" -> {
        Set<String> open = new HashSet<>();
        Set<String> discharged = new HashSet<>();
        for (In x : visible) {
          if (x.src != In.VALIDATED || x.eventTime >= t) {
            continue;
          }
          if ("DISCHARGE".equals(x.requestType)) {
            discharged.add(x.admissionId);
          } else if ("INITIAL".equals(x.requestType)
              && inWindow(f, x, t)
              && !x.hospitalId.equals(q.hospitalId)) {
            open.add(x.admissionId);
          }
        }
        open.removeAll(discharged);
        return (double) open.size();
      }
      case "distinct_others" -> {
        Set<String> members = new HashSet<>();
        for (In x : visible) {
          if (selected(f, x, t) && !x.memberToken.equals(q.memberToken)) {
            members.add(x.memberToken);
          }
        }
        return (double) members.size();
      }
      case "median" -> {
        List<In> vals = new ArrayList<>();
        for (In x : visible) {
          if (selected(f, x, t)) {
            vals.add(x);
          }
        }
        if (vals.isEmpty()) {
          return null;
        }
        // deterministic: values enter the sketch in visibility order (ADR 0001 C6)
        vals.sort(In::compareVisibility);
        MergingDigest d = new MergingDigest(f.compression);
        for (In x : vals) {
          d.add((double) x.longField(f.field));
        }
        return d.quantile(0.5) * f.scale;
      }
      default -> throw new IllegalArgumentException("unknown aggregation " + f.agg);
    }
  }

  /** A feature of the request itself (no state). */
  public static Double request(Feature f, In q) {
    switch (f.agg) {
      case "days_since" -> {
        Long v = "policy_start_date".equals(f.field) ? q.policyStartDate : q.memberCoveredFrom;
        return v == null ? null : (q.eventTime - v) / DAY_MS;
      }
      case "field" -> {
        return (double) q.longField(f.field) * f.scale;
      }
      case "code" -> {
        Integer c = f.codes.get(q.field(f.field));
        return c == null ? null : (double) c;
      }
      case "room_over_cap" -> {
        if (q.roomCap == null || q.roomCategory == null) {
          return null;
        }
        if ("ICU".equals(q.roomCategory)) {
          return 0.0;
        }
        return ROOMS.indexOf(q.roomCategory) > ROOMS.indexOf(q.roomCap) ? 1.0 : 0.0;
      }
      case "si_ratio" -> {
        if (!q.policyFound || q.sumInsuredPaise == null || q.siUtilisedPaise == null) {
          return null;
        }
        return (double) q.amount / Math.max(q.sumInsuredPaise - q.siUtilisedPaise, 100L);
      }
      default -> throw new IllegalArgumentException("unknown request aggregation " + f.agg);
    }
  }

  /** A feature derived from other features of the same vector. */
  public static Double derived(Feature f, Map<String, Double> byName) {
    Double a = byName.get(f.of.get(0));
    Double b = byName.get(f.of.get(1));
    if (a == null || b == null || b == 0.0) {
      return null;
    }
    return switch (f.agg) {
      case "ratio_of" -> a / b;
      case "deviation" -> a / b - 1.0;
      default -> throw new IllegalArgumentException("unknown derived aggregation " + f.agg);
    };
  }
}
