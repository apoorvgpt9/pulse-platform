"""Planned events: admissions (organic and fraudulent), policy changes, provider status, outages.

Planning is cheap and fully deterministic. The engine (engine.py) turns plans into a time-ordered stream.
"""

from __future__ import annotations

import bisect
import math
import random
from dataclasses import dataclass, field

import numpy as np

from pulse.generator import catalog
from pulse.generator.catalog import Procedure, Room
from pulse.generator.rng import prng, rng_for
from pulse.generator.world import DAY_MS, HOUR_MS, MINUTE_MS, World

PATTERNS = ("upcoding", "room_inflation", "unbundling", "phantom", "overlap", "velocity", "ring")
LOS_SIGMA = 0.5


@dataclass(slots=True)
class Admission:
    admission_id: str
    member: int
    policy: int
    hospital: int
    doctor: int
    diagnosis: str
    procedure: Procedure
    room: Room
    admitted_at: int
    discharged_at: int
    base_cost_paise: int
    pattern: str | None
    phone_token: str
    address_token: str
    stay_events: bool = True
    enhancements: list[tuple[int, int]] = field(default_factory=list)  # (true time, amount)
    discharge_cost_paise: int = 0
    tags: tuple[str, ...] = ()  # planted scenarios this admission belongs to (ground truth)
    planted_change_recorded_at: int | None = None  # transaction time of a planted backdated endorsement


@dataclass(slots=True, frozen=True)
class PolicyChange:
    """A write to the policy admin database. commit_ms = transaction time, effective_ms = valid time."""

    commit_ms: int
    effective_ms: int
    kind: str  # SI_TOPUP | ROOM_UPGRADE | CANCEL | MEMBER_ADD | UTILISATION
    policy: int
    member: int = -1
    amount_paise: int = 0
    seq: int = 0


@dataclass(slots=True, frozen=True)
class ProviderChange:
    effective_ms: int
    hospital: int
    status: str  # SUSPENDED | ACTIVE
    reason: str
    seq: int = 0


def los_hours(rng: random.Random, proc: Procedure) -> float:
    return rng.lognormvariate(math.log(proc.los_hours_median), LOS_SIGMA)


def expected_los_hours() -> float:
    """E[LOS] over the synthetic case mix (lognormal mean = median * exp(sigma^2 / 2))."""
    tot_w = sum(catalog.DIAGNOSIS_WEIGHTS.values())
    e = 0.0
    for dx, w in catalog.DIAGNOSIS_WEIGHTS.items():
        procs = catalog.PROCEDURES_FOR_DIAGNOSIS[dx]
        e += w / tot_w * sum(p.los_hours_median for p in procs) / len(procs)
    return e * float(np.exp(LOS_SIGMA**2 / 2))


class Planner:
    """Plans everything that happens on a given day, deterministically."""

    def __init__(self, world: World, period: range, intensity: float = 1.0, flat_peak: bool = False) -> None:
        """``intensity`` scales arrival rates; ``flat_peak`` holds every hour of every day at the busiest
        hour's rate (B1: "10x its peak rate" = intensity 10 with flat_peak)."""
        self.w = world
        self.period = period
        p = world.profile
        self.adm_per_day = p.admissions_per_day() * intensity
        hourly = p.curve.hourly_norm()
        self.hourly = np.array([max(hourly)] * 24 if flat_peak else hourly)
        self.hourly_p = self.hourly / self.hourly.sum()
        weekday = p.curve.weekday_norm()
        self.weekday = [max(weekday)] * 7 if flat_peak else weekday
        if flat_peak:  # the arrival count must also be the peak hour's, not the average hour's
            self.adm_per_day *= max(hourly)
        dx_codes = list(catalog.DIAGNOSIS_WEIGHTS)
        self.dx_codes = dx_codes
        wts = np.array([catalog.DIAGNOSIS_WEIGHTS[c] for c in dx_codes], dtype=float)
        self.dx_p = wts / wts.sum()
        self.dx_cum = np.cumsum(self.dx_p).tolist()
        self._campaigns: dict[int, list[Admission]] | None = None
        self.ring_tokens = self._rings()

    # ------------------------------------------------------------ time helpers
    def weekday_of(self, day: int) -> int:
        """0 = Monday. The anchor is a Monday by convention (engine checks it)."""
        return day % 7

    def _arrivals(self, rng: np.random.Generator, day: int, n: int) -> np.ndarray:
        hours = rng.choice(24, size=n, p=self.hourly_p)
        return np.sort(self.w.day_start_ms(day) + hours * HOUR_MS + rng.integers(0, HOUR_MS, size=n))

    # ------------------------------------------------------------ members and clinical choices
    def pick_member(self, rng: random.Random, city: int) -> int:
        if rng.random() < 0.05:  # 5% travel to another city
            city = rng.randrange(len(catalog.CITIES))
        idx, cum = self.w.members_by_city[city]
        if idx.size == 0:
            idx, cum = self.w.members_by_city[int(np.argmax([len(x[0]) for x in self.w.members_by_city]))]
        return int(idx[np.searchsorted(cum, rng.random() * cum[-1])])

    def pick_clinical(self, rng: random.Random) -> tuple[str, Procedure]:
        dx = self.dx_codes[min(bisect.bisect_right(self.dx_cum, rng.random()), len(self.dx_codes) - 1)]
        procs = catalog.PROCEDURES_FOR_DIAGNOSIS[dx]
        return dx, procs[rng.randrange(len(procs))]

    def cost_paise(self, rng: random.Random, proc: Procedure, hospital: int, room: Room, los_h: float) -> int:
        city = catalog.CITIES[int(self.w.hospital_city[hospital])]
        clinical = proc.median_cost_inr * city.cost_multiplier * rng.lognormvariate(0.0, 0.25)
        rent = catalog.ROOM_DAILY_RENT_INR[room] * max(los_h / 24.0, 0.5)
        return round((clinical + rent) * 100)

    def make_admission(
        self,
        rng: random.Random,
        admission_id: str,
        hospital: int,
        admitted_at: int,
        *,
        member: int | None = None,
        pattern: str | None = None,
        clinical: tuple[str, Procedure] | None = None,
        los_h: float | None = None,
    ) -> Admission:
        w = self.w
        # clinical choice and length of stay are drawn first, so a caller can decide cheaply whether the
        # admission matters at all (warm-up) before paying for the rest
        dx, proc = clinical or self.pick_clinical(rng)
        if los_h is None:
            los_h = max(los_hours(rng, proc), 3.0)
        if member is None:
            member = self.pick_member(rng, int(w.hospital_city[hospital]))
        room = proc.typical_room
        doctor = rng.randrange(w.profile.doctors_per_hospital)
        a = Admission(
            admission_id=admission_id,
            member=member,
            policy=int(w.member_policy[member]),
            hospital=hospital,
            doctor=doctor,
            diagnosis=dx,
            procedure=proc,
            room=room,
            admitted_at=admitted_at,
            discharged_at=admitted_at + int(los_h * HOUR_MS),
            base_cost_paise=0,
            pattern=pattern,
            phone_token=w.tokeniser.phone(w.member_phone(member)),
            address_token=w.tokeniser.address(w.member_address(member)),
        )
        self._apply_pattern(rng, a, los_h)
        a.base_cost_paise = self.cost_paise(rng, a.procedure, hospital, a.room, los_h)
        if pattern == "ring":
            a.base_cost_paise = int(a.base_cost_paise * rng.uniform(1.3, 1.8))
        if pattern != "unbundling" and rng.random() < w.profile.enhancement_probability:
            t = admitted_at + int(rng.uniform(0.3, 0.8) * (a.discharged_at - admitted_at))
            a.enhancements.append((t, int(a.base_cost_paise * rng.uniform(0.15, 0.45))))
        if pattern == "unbundling":  # several small top-ups that together exceed one honest enhancement
            k = rng.randrange(3, 6)
            t0 = admitted_at + int(0.25 * (a.discharged_at - admitted_at))
            for i in range(k):
                a.enhancements.append(
                    (t0 + i * int(rng.uniform(20, 90) * MINUTE_MS), int(a.base_cost_paise * rng.uniform(0.12, 0.22)))
                )
        total = a.base_cost_paise + sum(x for _, x in a.enhancements)
        a.discharge_cost_paise = int(total * rng.uniform(0.92, 1.12))
        if pattern == "phantom":
            a.stay_events = False
            a.discharge_cost_paise = int(total * rng.uniform(1.1, 1.4))
        return a

    def _apply_pattern(self, rng: random.Random, a: Admission, los_h: float) -> None:
        if a.pattern == "upcoding":
            a.procedure = catalog.upcode(a.procedure)
        elif a.pattern == "room_inflation":
            cap = Room(int(self.w.policy_room_cap[a.policy]))
            a.room = Room(min(int(cap) + rng.randrange(1, 3), int(Room.SUITE)))
            if a.room <= cap:
                a.room = Room.SUITE
        elif a.pattern == "ring":
            ring = self.ring_of_member.get(a.member)
            if ring is not None:
                phone, addr, hospital, doctor = self.ring_tokens[ring]
                a.phone_token, a.address_token, a.hospital, a.doctor = phone, addr, hospital, doctor

    # ------------------------------------------------------------ fraud campaigns that span days or members
    def _rings(self) -> list[tuple[str, str, int, int]]:
        """Collusion rings: shared phone/address tokens, one doctor, one hospital (PLAN.md §4.1)."""
        w, f = self.w, self.w.profile.fraud
        rng = rng_for(w.seed, "rings")
        rings: list[tuple[str, str, int, int]] = []
        self.ring_members: list[list[int]] = []
        self.ring_of_member: dict[int, int] = {}
        for r in range(f.ring_count):
            hospital = int(rng.integers(0, w.profile.hospitals))
            city = int(w.hospital_city[hospital])
            idx, _ = w.members_by_city[city]
            size = int(rng.integers(f.ring_size[0], f.ring_size[1] + 1))
            members = [int(m) for m in rng.choice(idx, size=min(size, idx.size), replace=False)]
            phone = w.tokeniser.phone(f"+91-00000-9{r:04d}")
            addr = w.tokeniser.address(f"{r + 1} Ring Road, {catalog.CITIES[city].name} (synthetic)")
            rings.append((phone, addr, hospital, int(rng.integers(0, w.profile.doctors_per_hospital))))
            self.ring_members.append(members)
            for m in members:
                self.ring_of_member[m] = r
        return rings

    def campaigns(self, days: range) -> dict[int, list[Admission]]:
        """Velocity bursts and overlapping stays, planned for the whole period up front."""
        if self._campaigns is not None:
            return self._campaigns
        w, f = self.w, self.w.profile.fraud
        out: dict[int, list[Admission]] = {}
        n_days = len(days)
        # velocity: each burst = one member, 3-5 admissions within ~3 weeks at different hospitals
        rng = rng_for(w.seed, "velocity")
        bursts = rng.poisson(self.adm_per_day * f.velocity * n_days / 4.0)
        for b in range(int(bursts)):
            br = prng(w.seed, "velocity-burst", b)
            start_day = days.start + br.randrange(n_days)
            city = br.randrange(len(catalog.CITIES))
            member = self.pick_member(br, city)
            t = w.day_start_ms(start_day) + br.randrange(DAY_MS)
            for i in range(br.randrange(3, 6)):
                hs = w.hospitals_by_city[int(w.member_city[member])]
                h = int(hs[br.randrange(hs.size)]) if hs.size else br.randrange(w.profile.hospitals)
                a = self.make_admission(br, f"A-V{b:05d}-{i}", h, t, member=member, pattern="velocity")
                out.setdefault((a.admitted_at - w.anchor_ms) // DAY_MS, []).append(a)
                t = a.discharged_at + int(br.uniform(1, 6) * DAY_MS)
        # overlap: the same member admitted at a second hospital while the first stay is still open
        rng = rng_for(w.seed, "overlap")
        pairs = rng.poisson(self.adm_per_day * f.overlap * n_days / 2.0)
        for k in range(int(pairs)):
            pr = prng(w.seed, "overlap-pair", k)
            day = days.start + pr.randrange(n_days)
            h1 = pr.randrange(w.profile.hospitals)
            t1 = w.day_start_ms(day) + pr.randrange(DAY_MS)
            first = self.make_admission(pr, f"A-O{k:05d}-0", h1, t1)
            first.pattern = "overlap"
            hs = w.hospitals_by_city[int(w.hospital_city[h1])]
            h2 = int(hs[pr.randrange(hs.size)])
            if h2 == h1:
                h2 = (h1 + 1) % w.profile.hospitals
            t2 = t1 + int(pr.uniform(0.2, 0.7) * (first.discharged_at - t1))
            second = self.make_admission(pr, f"A-O{k:05d}-1", h2, t2, member=first.member, pattern="overlap")
            for a in (first, second):
                out.setdefault((a.admitted_at - w.anchor_ms) // DAY_MS, []).append(a)
        # rings: each ring member gets admissions at the ring hospital over the period
        rng = rng_for(w.seed, "ring-admissions")
        n_ring = rng.poisson(self.adm_per_day * f.ring * n_days)
        for k in range(int(n_ring)):
            rr = prng(w.seed, "ring-adm", k)
            ring = rr.randrange(len(self.ring_members))
            member = self.ring_members[ring][rr.randrange(len(self.ring_members[ring]))]
            day = days.start + rr.randrange(n_days)
            t = w.day_start_ms(day) + rr.randrange(DAY_MS)
            a = self.make_admission(rr, f"A-R{k:05d}", self.ring_tokens[ring][2], t, member=member, pattern="ring")
            out.setdefault((a.admitted_at - w.anchor_ms) // DAY_MS, []).append(a)
        self._plant_backdated_endorsements(days, out)
        self._campaigns = out
        return out

    def _plant_backdated_endorsements(self, days: range, out: dict[int, list[Admission]]) -> None:
        """Planted case (PLAN.md Phase 3): an endorsement recorded 40-120 min AFTER the request but effective
        days BEFORE it, so the request was joined with superseded facts and must be corrected."""
        w = self.w
        n_days = len(days)
        self.planted_changes: list[PolicyChange] = []
        rng = rng_for(w.seed, "planted-backdated")
        n_planted = max(3, int(rng.poisson(2.0 * n_days)))
        for k in range(n_planted):
            br = prng(w.seed, "planted-backdated", k)
            day = days.start + br.randrange(n_days)
            h = br.randrange(w.profile.hospitals)
            t = w.day_start_ms(day) + br.randrange(6 * HOUR_MS, 18 * HOUR_MS)
            a = self.make_admission(br, f"A-B{k:05d}", h, t)
            a.tags = ("planted_backdated_endorsement",)
            commit = t + br.randrange(40 * MINUTE_MS, 120 * MINUTE_MS)
            a.planted_change_recorded_at = commit
            effective = t - br.randrange(1, 10) * DAY_MS
            kind = "ROOM_UPGRADE" if k % 2 == 0 else "SI_TOPUP"
            self.planted_changes.append(PolicyChange(commit, effective, kind, a.policy, seq=1_000_000 + k))
            out.setdefault((a.admitted_at - w.anchor_ms) // DAY_MS, []).append(a)

    # ------------------------------------------------------------ organic admissions of one day
    def day_admissions(self, day: int, period: range, keep_from_ms: int | None = None) -> list[Admission]:
        """Organic admissions of one day plus the planned campaign admissions that start on it.

        With ``keep_from_ms``, organic admissions discharged before that time are skipped after drawing only
        their clinical choice and length of stay (the warm-up census at high intensity needs millions of
        draws; most of those stays have ended before the window opens).
        """
        w, f = self.w, self.w.profile.fraud
        out: list[Admission] = []
        per_pattern = {
            "upcoding": f.upcoding,
            "room_inflation": f.room_inflation,
            "unbundling": f.unbundling,
            "phantom": f.phantom,
        }
        wd = self.weekday[self.weekday_of(day)]
        for h in range(w.profile.hospitals):
            rng = rng_for(w.seed, "admissions", day, h)
            lam = self.adm_per_day * float(w.hospital_size[h]) * wd
            n = int(rng.poisson(lam))
            if n == 0:
                continue
            times = self._arrivals(rng, day, n)
            bad = bool(w.hospital_bad[h])
            for k in range(n):
                ar = prng(w.seed, "admission", day, h, k)
                pattern = None
                u = ar.random()
                acc = 0.0
                for name, p in per_pattern.items():
                    p_eff = p * (f.bad_hospital_multiplier if bad and name in ("upcoding", "room_inflation") else 1.0)
                    acc += p_eff
                    if u < acc:
                        pattern = name
                        break
                clinical = self.pick_clinical(ar)
                los_h = max(los_hours(ar, clinical[1]), 3.0)
                t_adm = int(times[k])
                if keep_from_ms is not None and t_adm + int(los_h * HOUR_MS) < keep_from_ms:
                    continue
                out.append(self.make_admission(ar, f"A-{day:+04d}-{h:05d}-{k:03d}", h, t_adm, pattern=pattern,
                                               clinical=clinical, los_h=los_h))  # fmt: skip
        out.extend(self.campaigns(period).get(day, []))
        out.sort(key=lambda a: (a.admitted_at, a.admission_id))
        return out

    # ------------------------------------------------------------ policy admin and network changes
    def policy_changes(self, day: int) -> list[PolicyChange]:
        w, pc = self.w, self.w.profile.policy_changes
        rng = rng_for(w.seed, "policy-changes", day)
        d0 = w.day_start_ms(day)
        out: list[PolicyChange] = []
        seq = 0

        def commit() -> int:
            return d0 + int(rng.integers(8 * HOUR_MS, 20 * HOUR_MS))  # office hours, roughly

        for _ in range(int(rng.poisson(pc.endorsements_per_day))):
            c = commit()
            eff = (
                c - int(rng.integers(pc.backdated_days[0], pc.backdated_days[1] + 1)) * DAY_MS
                if rng.random() < pc.backdated_fraction
                else c
            )
            kind = "SI_TOPUP" if rng.random() < 0.6 else "ROOM_UPGRADE"
            out.append(PolicyChange(c, eff, kind, int(rng.integers(0, w.n_policies)), seq=seq))
            seq += 1
        for _ in range(int(rng.poisson(pc.cancellations_per_day))):
            c = commit()
            eff = c - int(rng.integers(0, pc.backdated_days[1] + 1)) * DAY_MS
            out.append(PolicyChange(c, eff, "CANCEL", int(rng.integers(0, w.n_policies)), seq=seq))
            seq += 1
        for _ in range(int(rng.poisson(pc.utilisation_updates_per_day))):
            c = commit()
            p = int(rng.integers(0, w.n_policies))
            amt = int(rng.lognormal(np.log(60_000), 0.6) * 100)
            out.append(PolicyChange(c, c, "UTILISATION", p, amount_paise=amt, seq=seq))
            seq += 1
        # mid-term member additions: members whose coverage starts on this day (world.member_since_day)
        joiners = self.joiners_by_day.get(day, [])
        for m in joiners:
            c = commit()
            backdate = int(rng.integers(0, 4)) * DAY_MS
            out.append(PolicyChange(c, c - backdate, "MEMBER_ADD", int(w.member_policy[m]), member=m, seq=seq))
            seq += 1
        out.sort(key=lambda x: (x.commit_ms, x.seq))
        return out

    @property
    def joiners_by_day(self) -> dict[int, list[int]]:
        if not hasattr(self, "_joiners"):
            w = self.w
            rng = rng_for(w.seed, "joiners")
            per_day = self.w.profile.policy_changes.member_additions_per_day
            j: dict[int, list[int]] = {}
            # a deterministic set of members that join (mid-term additions) on days inside the period
            n = int(per_day * len(self.period))
            members = rng.choice(w.profile.members, size=min(n, w.profile.members // 200), replace=False)
            days = rng.integers(self.period.start, self.period.stop, size=members.size)
            for m, d in zip(members.tolist(), days.tolist(), strict=True):
                j.setdefault(int(d), []).append(int(m))
            self._joiners = j
        return self._joiners

    def joining_day(self, member: int) -> int | None:
        if not hasattr(self, "_join_index"):
            self._join_index = {m: d for d, ms in self.joiners_by_day.items() for m in ms}
        return self._join_index.get(member)

    def provider_changes(self, day: int) -> list[ProviderChange]:
        w, pv = self.w, self.w.profile.provider
        rng = rng_for(w.seed, "provider", day)
        out: list[ProviderChange] = []
        for i in range(int(rng.poisson(pv.suspensions_per_day))):
            h = int(rng.integers(0, w.profile.hospitals))
            t = w.day_start_ms(day) + int(rng.integers(6 * HOUR_MS, 18 * HOUR_MS))
            back = t + int(rng.uniform(*pv.reinstate_after_hours) * HOUR_MS)
            out.append(ProviderChange(t, h, "SUSPENDED", "SYN-AUDIT-FINDING", seq=2 * i))
            out.append(ProviderChange(back, h, "ACTIVE", "SYN-REINSTATED", seq=2 * i + 1))
        return out

    def outage(self, day: int, hospital: int) -> tuple[int, int] | None:
        m = self.w.profile.messiness
        rng = rng_for(self.w.seed, "outage", day, hospital)
        if rng.random() >= m.outage_probability_per_hospital_day:
            return None
        start = self.w.day_start_ms(day) + int(rng.integers(0, DAY_MS))
        return start, start + int(rng.uniform(*m.outage_hours) * HOUR_MS)
