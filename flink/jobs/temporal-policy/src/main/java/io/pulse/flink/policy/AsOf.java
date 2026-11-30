package io.pulse.flink.policy;

import java.util.ArrayList;
import java.util.List;

/**
 * The bitemporal lookup rule, identical to the generator's {@code policy_admin.as_of}: among
 * versions whose valid time has started ({@code effectiveFrom <= t}), take the greatest {@code
 * (effectiveFrom, recordedAt, versionNo)}. With all versions known this is "the policy on date t as
 * known now".
 */
public final class AsOf {
  private AsOf() {}

  public static PolicyVersion policy(Iterable<PolicyVersion> versions, long t) {
    PolicyVersion best = null;
    for (PolicyVersion v : versions) {
      if (v.effectiveFrom <= t && (best == null || later(v, best))) {
        best = v;
      }
    }
    return best;
  }

  public static MemberVersion member(Iterable<MemberVersion> versions, long t) {
    MemberVersion best = null;
    for (MemberVersion v : versions) {
      if (v.effectiveFrom <= t
          && (best == null
              || v.effectiveFrom > best.effectiveFrom
              || (v.effectiveFrom == best.effectiveFrom
                  && (v.recordedAt > best.recordedAt
                      || (v.recordedAt == best.recordedAt && v.versionNo > best.versionNo))))) {
        best = v;
      }
    }
    return best;
  }

  private static boolean later(PolicyVersion a, PolicyVersion b) {
    if (a.effectiveFrom != b.effectiveFrom) {
      return a.effectiveFrom > b.effectiveFrom;
    }
    if (a.recordedAt != b.recordedAt) {
      return a.recordedAt > b.recordedAt;
    }
    return a.versionNo > b.versionNo;
  }

  /**
   * Network status of a hospital as of t: the latest change effective at or before t; ACTIVE if
   * none.
   */
  public static String network(Iterable<ProviderStatus> changes, long t) {
    ProviderStatus best = null;
    if (changes != null) {
      for (ProviderStatus c : changes) {
        if (c.effectiveFrom <= t && (best == null || c.effectiveFrom >= best.effectiveFrom)) {
          best = c;
        }
      }
    }
    return best == null ? "ACTIVE" : best.status;
  }

  /** Join one request with what is known. Pure function: same inputs, same record. */
  public static Validated evaluate(
      PreauthRequest r,
      Iterable<PolicyVersion> policies,
      Iterable<MemberVersion> members,
      Iterable<ProviderStatus> hospital,
      int revision) {
    Validated v = new Validated();
    v.request = r;
    v.revision = revision;
    PolicyVersion pv = policy(policies, r.eventTime);
    if (pv == null) {
      // known versions all start after t: the request precedes inception
      List<PolicyVersion> all = new ArrayList<>();
      policies.forEach(all::add);
      pv = all.stream().min((a, b) -> Long.compare(a.effectiveFrom, b.effectiveFrom)).orElse(null);
    }
    v.policyFound = pv != null;
    if (pv != null) {
      v.policyVersionNo = pv.versionNo;
      v.policyStatus = pv.status;
      v.policyStartDate = pv.startDate;
      v.sumInsuredPaise = pv.sumInsuredPaise;
      v.siUtilisedPaise = pv.siUtilisedPaise;
      v.roomCap = pv.roomCap;
    }
    MemberVersion mv = member(members, r.eventTime);
    v.memberFound = mv != null;
    if (mv != null) {
      v.memberVersionNo = mv.versionNo;
      v.memberStatus = mv.status;
      v.memberCoveredFrom = mv.coveredFrom;
      v.memberPedCodes = mv.pedCodes;
      v.memberAgeBand = mv.ageBand;
      v.memberGender = mv.gender;
    }
    v.hospitalNetworkStatus = network(hospital, r.eventTime);
    return v;
  }
}
