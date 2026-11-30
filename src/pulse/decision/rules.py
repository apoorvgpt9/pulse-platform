"""Hard rules (config/rules/core.yaml): eligibility as of the request's event time, then amount checks.

Pure functions of the validated request (the temporal join's facts as of event time). REJECT comes only from
these rules, never from the model (ADR 0028). The eligibility logic is the generator's ground-truth logic
(``Engine._facts``) restated over the validated record, so for every request without a later correction the
rule outcome equals ``expected_rule_outcome`` (tests/unit/decision/test_rules.py).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

RULES_FILE = Path(__file__).resolve().parents[3] / "config" / "rules" / "core.yaml"
DAY_MS = 86_400_000


@dataclass(frozen=True)
class RuleSet:
    version: int
    initial_waiting_days: int
    ped_waiting_months: int
    month_ms: int
    pend_if_si_insufficient: bool
    pend_if_room_over_cap: bool
    apply_sublimits: bool
    pend_at_or_above: float
    diagnoses: dict[str, dict[str, bool]]
    procedures: dict[str, dict[str, int]]
    rooms: tuple[str, ...]
    # SLA timers (Phase 8, ADR 0023)
    sla_deadline_minutes: dict[str, int] = field(default_factory=lambda: {"INITIAL": 60})
    sla_escalate_before_minutes: int = 20
    sla_act_before_minutes: int = 5
    auto_approve_max_score: float = 0.5

    def sla_deadline_ms(self, request_type: str, ingest_ms: int) -> int:
        minutes = self.sla_deadline_minutes.get(request_type, self.sla_deadline_minutes["INITIAL"])
        return ingest_ms + minutes * 60_000

    @property
    def id(self) -> str:
        return f"rules-core@{self.version}"


def load(path: Path | None = None) -> RuleSet:
    raw = yaml.safe_load((path or RULES_FILE).read_text())
    el, am = raw["eligibility"], raw["amounts"]
    return RuleSet(
        version=int(raw["version"]),
        initial_waiting_days=int(el["initial_waiting_days"]),
        ped_waiting_months=int(el["ped_waiting_months"]),
        month_ms=int(float(el["month_days"]) * DAY_MS),
        pend_if_si_insufficient=bool(am["pend_if_si_insufficient"]),
        pend_if_room_over_cap=bool(am["pend_if_room_over_cap"]),
        apply_sublimits=bool(am["apply_sublimits"]),
        pend_at_or_above=float(raw["model"]["pend_at_or_above"]),
        diagnoses={str(k): {kk: bool(vv) for kk, vv in (v or {}).items()} for k, v in raw["diagnoses"].items()},
        procedures={str(k): {kk: int(vv) for kk, vv in (v or {}).items()} for k, v in raw["procedures"].items()},
        rooms=tuple(raw["rooms"]),
        sla_deadline_minutes={str(k): int(v) for k, v in raw["sla"]["deadline_minutes"].items()},
        sla_escalate_before_minutes=int(raw["sla"]["escalate_before_deadline_minutes"]),
        sla_act_before_minutes=int(raw["sla"]["act_before_deadline_minutes"]),
        auto_approve_max_score=float(raw["sla"]["auto_approve_max_score"]),
    )


@dataclass
class RuleOutcome:
    """REJECT / ELIGIBLE from eligibility, plus amount findings that turn an approval into a PEND."""

    eligibility: str  # ELIGIBLE | REJECT_NOT_COVERED | REJECT_NOT_IN_NETWORK | REJECT_WAITING_PERIOD
    results: list[dict[str, Any]] = field(default_factory=list)  # RuleResult records (rule_id, passed, detail)
    pend_reasons: list[str] = field(default_factory=list)
    approved_amount_paise: int | None = None


def evaluate(rs: RuleSet, v: dict[str, Any]) -> RuleOutcome:
    """Evaluate every rule for a validated request ``v`` (a decoded preauth.validated record)."""
    t = int(v["event_time"])
    out = RuleOutcome("ELIGIBLE")

    def rule(rule_id: str, passed: bool, detail: str) -> bool:
        out.results.append({"rule_id": rule_id, "passed": passed, "detail": detail})
        return passed

    covered_from = v.get("member_covered_from")
    covered = bool(v.get("member_found")) and v.get("member_status") == "ACTIVE" and covered_from is not None and \
        int(covered_from) <= t  # fmt: skip
    start = v.get("policy_start_date")
    active = bool(v.get("policy_found")) and v.get("policy_status") == "ACTIVE" and start is not None and \
        int(start) <= t  # fmt: skip
    ok_cover = rule("R01_MEMBER_COVERED", covered, f"member {v.get('member_status')} from {covered_from}")
    ok_policy = rule("R02_POLICY_ACTIVE", active, f"policy {v.get('policy_status')} from {start}")
    ok_network = rule("R03_HOSPITAL_IN_NETWORK", v.get("hospital_network_status") == "ACTIVE",
                      f"network status {v.get('hospital_network_status')}")  # fmt: skip
    dx = rs.diagnoses.get(str(v.get("diagnosis_code")), {})
    proc = rs.procedures.get(str(v.get("procedure_code")), {})
    cf = int(covered_from) if covered_from is not None else t
    initial_ok = dx.get("accident", False) or t >= cf + rs.initial_waiting_days * DAY_MS
    peds = set(str(v.get("member_ped_codes") or "").split(",")) - {""}
    has_ped = dx.get("chronic", False) and str(v.get("diagnosis_code")) in peds
    ped_ok = (not has_ped) or t >= cf + rs.ped_waiting_months * rs.month_ms
    specific_ok = t >= cf + int(proc.get("specific_waiting_months", 0)) * rs.month_ms
    ok_waiting = rule("R04_WAITING_PERIODS", initial_ok and ped_ok and specific_ok,
                      f"initial {initial_ok}, pre-existing {ped_ok}, specific {specific_ok}")  # fmt: skip
    if not (ok_cover and ok_policy):
        out.eligibility = "REJECT_NOT_COVERED"
    elif not ok_network:
        out.eligibility = "REJECT_NOT_IN_NETWORK"
    elif not ok_waiting:
        out.eligibility = "REJECT_WAITING_PERIOD"
    if out.eligibility != "ELIGIBLE":
        return out

    estimate = int(v["estimated_cost_paise"])
    remaining = max(int(v.get("sum_insured_paise") or 0) - int(v.get("si_utilised_paise") or 0), 0)
    si_ok = rule("R05_SUM_INSURED_REMAINING", estimate <= remaining, f"estimate {estimate} vs remaining {remaining}")
    room, cap = v.get("room_category"), v.get("room_cap")
    room_ok = room == "ICU" or cap is None or rs.rooms.index(str(room)) <= rs.rooms.index(str(cap))
    rule("R06_ROOM_WITHIN_CAP", room_ok, f"room {room} vs cap {cap}")
    amount = min(estimate, remaining)
    sub = proc.get("sublimit_inr")
    if rs.apply_sublimits and sub is not None:
        rule("R07_SUBLIMIT", estimate <= sub * 100, f"sub-limit {sub} INR")
        amount = min(amount, sub * 100)
    out.approved_amount_paise = amount
    if rs.pend_if_si_insufficient and not si_ok:
        out.pend_reasons.append("SI_INSUFFICIENT")
    if rs.pend_if_room_over_cap and not room_ok:
        out.pend_reasons.append("ROOM_OVER_CAP")
    return out
