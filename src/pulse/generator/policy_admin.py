"""The synthetic policy administration system: bitemporal policy and member versions.

Why versions and not one current-state row: a backdated endorsement (valid from day 2, recorded on day 10)
would make a single row's "after image" claim the wrong history for days 2..10 if another change had been
recorded in between. So, like AS OF, each fact has two clocks:

- ``effective_ms``: *valid time*, when the fact is true for the business;
- ``recorded_ms``: *transaction time*, when Kestrel recorded it.

A backdated change inserts a version at its effective time **and restates** every later version (new rows,
new recorded time). Anyone asking "what was the policy on date t, as known now?" takes, among versions with
``effective_ms <= t``, the one with the greatest ``(effective_ms, recorded_ms, version_no)``. Debezium
streams the inserted rows (``op = c``); the Flink temporal join applies the same rule.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace

from pulse.generator import catalog
from pulse.generator.scenario import PolicyChange
from pulse.generator.world import DAY_MS, World


@dataclass(slots=True, frozen=True)
class PolicyVersion:
    policy: int
    version_no: int
    effective_ms: int
    recorded_ms: int
    status: str  # ACTIVE | CANCELLED
    sum_insured_paise: int
    si_utilised_paise: int
    room_cap: int  # catalog.Room value
    start_ms: int
    policy_type: str  # INDIVIDUAL | FLOATER
    city: str

    def row(self, w: World) -> dict[str, object]:
        return {
            "policy_id": w.policy_id(self.policy),
            "version_no": self.version_no,
            "effective_from": self.effective_ms,
            "recorded_at": self.recorded_ms,
            "status": self.status,
            "policy_type": self.policy_type,
            "city": self.city,
            "start_date": self.start_ms,
            "sum_insured_paise": self.sum_insured_paise,
            "si_utilised_paise": self.si_utilised_paise,
            "room_cap": catalog.Room(self.room_cap).name,
        }


@dataclass(slots=True, frozen=True)
class MemberVersion:
    member: int
    version_no: int
    effective_ms: int
    recorded_ms: int
    policy: int
    status: str  # ACTIVE | REMOVED
    covered_from_ms: int

    def row(self, w: World) -> dict[str, object]:
        ped = int(w.member_ped[self.member])
        return {
            "member_token": w.member_token(self.member),
            "version_no": self.version_no,
            "effective_from": self.effective_ms,
            "recorded_at": self.recorded_ms,
            "policy_id": w.policy_id(self.policy),
            "status": self.status,
            "covered_from": self.covered_from_ms,
            "relation": "SELF" if self.member == self._first(w) else "DEPENDANT",
            "age_band": w.AGE_BANDS[int(w.member_age_band[self.member])],
            "gender": w.GENDERS[int(w.member_gender[self.member])],
            "ped_codes": ",".join(d.code for i, d in enumerate(catalog.DIAGNOSES) if ped >> i & 1),
        }

    def _first(self, w: World) -> int:
        return int(w._policy_layout[1][self.policy])


def as_of(versions: Iterable[PolicyVersion | MemberVersion], t: int) -> PolicyVersion | MemberVersion | None:
    """The version in force at valid time t, as known from these versions (the bitemporal lookup rule)."""
    best = None
    for v in versions:
        if v.effective_ms <= t and (
            best is None
            or (v.effective_ms, v.recorded_ms, v.version_no) > (best.effective_ms, best.recorded_ms, best.version_no)
        ):
            best = v
    return best


class PolicyAdmin:
    """Holds the base versions lazily (from the world arrays) and every change applied during the period."""

    SEED_RECORDED_OFFSET_MS = -DAY_MS  # the initial load was recorded the day before the period starts

    def __init__(self, world: World, joiners: dict[int, int]) -> None:
        self.w = world
        self.joiners = joiners  # member -> join day (members absent from the initial load)
        self.policy_changes: dict[int, list[PolicyVersion]] = {}
        self.member_changes: dict[int, list[MemberVersion]] = {}
        self.emitted: list[tuple[int, str, dict[str, object]]] = []  # (recorded_ms, table, row) in commit order

    # ---------------------------------------------------------------- base (initial load) versions
    def base_policy(self, p: int) -> PolicyVersion:
        w = self.w
        start = w.day_start_ms(int(w.policy_start_day[p]))
        first = int(w._policy_layout[1][p])
        size = int((w._policy_layout[1][p + 1] if p + 1 < w.n_policies else w.profile.members) - first)
        return PolicyVersion(
            policy=p, version_no=1, effective_ms=start, recorded_ms=w.anchor_ms + self.SEED_RECORDED_OFFSET_MS,
            status="ACTIVE", sum_insured_paise=int(w.policy_sum_insured_paise[p]),
            si_utilised_paise=int(w.policy_utilised_paise[p]), room_cap=int(w.policy_room_cap[p]), start_ms=start,
            policy_type="FLOATER" if size > 1 else "INDIVIDUAL", city=catalog.CITIES[int(w.policy_city[p])].name,
        )  # fmt: skip

    def base_member(self, m: int) -> MemberVersion | None:
        if m in self.joiners:
            return None
        w = self.w
        since = w.day_start_ms(int(w.member_since_day[m]))
        return MemberVersion(
            m, 1, since, w.anchor_ms + self.SEED_RECORDED_OFFSET_MS, int(w.member_policy[m]), "ACTIVE", since
        )

    def policy_versions(self, p: int) -> list[PolicyVersion]:
        return [self.base_policy(p), *self.policy_changes.get(p, [])]

    def member_versions(self, m: int) -> list[MemberVersion]:
        base = self.base_member(m)
        return ([base] if base else []) + self.member_changes.get(m, [])

    # ---------------------------------------------------------------- applying a change (with restatement)
    def apply(self, ch: PolicyChange) -> None:
        if ch.kind == "MEMBER_ADD":
            m = ch.member
            prior = self.member_versions(m)
            vno = max((v.version_no for v in prior), default=0) + 1
            v = MemberVersion(m, vno, ch.effective_ms, ch.commit_ms, ch.policy, "ACTIVE", ch.effective_ms)
            self.member_changes.setdefault(m, []).append(v)
            self.emitted.append((ch.commit_ms, "member_versions", v.row(self.w)))
            return
        versions = self.policy_versions(ch.policy)
        # a change cannot take effect before the policy existed: clamp it to inception
        eff0 = max(ch.effective_ms, min(v.effective_ms for v in versions))
        vno = max(v.version_no for v in versions)
        # every distinct effective time after the change's, as currently known, is restated
        later = sorted({v.effective_ms for v in versions if v.effective_ms > eff0})
        targets = [eff0, *later]
        for eff in targets:
            base = as_of(versions, eff)
            assert isinstance(base, PolicyVersion)
            vno += 1
            new = replace(self._changed(base, ch), version_no=vno, effective_ms=eff, recorded_ms=ch.commit_ms)
            self.policy_changes.setdefault(ch.policy, []).append(new)
            self.emitted.append((ch.commit_ms, "policy_versions", new.row(self.w)))

    @staticmethod
    def _changed(v: PolicyVersion, ch: PolicyChange) -> PolicyVersion:
        if ch.kind == "SI_TOPUP":
            plans = [p * 100 for p in catalog.PLANS_SUM_INSURED_INR]
            higher = [p for p in plans if p > v.sum_insured_paise]
            return replace(v, sum_insured_paise=higher[0] if higher else v.sum_insured_paise + 50_000_000)
        if ch.kind == "ROOM_UPGRADE":
            return replace(v, room_cap=min(v.room_cap + 1, int(catalog.Room.SUITE)))
        if ch.kind == "CANCEL":
            return replace(v, status="CANCELLED")
        if ch.kind == "UTILISATION":
            return replace(v, si_utilised_paise=min(v.si_utilised_paise + ch.amount_paise, v.sum_insured_paise))
        raise ValueError(ch.kind)

    # ---------------------------------------------------------------- the "truth" used by the ground-truth file
    def policy_at(self, p: int, t: int) -> PolicyVersion:
        v = as_of(self.policy_versions(p), t)
        if v is None:  # before inception: report the first version (the eligibility rule sees start_ms > t)
            return self.base_policy(p)
        assert isinstance(v, PolicyVersion)
        return v

    def member_at(self, m: int, t: int) -> MemberVersion | None:
        v = as_of(self.member_versions(m), t)
        assert v is None or isinstance(v, MemberVersion)
        return v

    def seed_rows(self, until_ms: int | None = None) -> Iterable[tuple[str, dict[str, object]]]:
        """The database as it stands at ``until_ms`` (what Debezium's initial snapshot will read).

        That is the base load *plus* every change recorded before ``until_ms`` (changes made during the
        warm-up days happened before the window opened, so they are history, not stream).
        """
        for p in range(self.w.n_policies):
            yield "policy_versions", self.base_policy(p).row(self.w)
        for m in range(self.w.profile.members):
            b = self.base_member(m)
            if b is not None:
                yield "member_versions", b.row(self.w)
        if until_ms is not None:
            for recorded, table, row in self.emitted:
                if recorded < until_ms:
                    yield table, row
