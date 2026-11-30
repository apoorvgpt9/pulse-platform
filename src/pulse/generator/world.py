"""The synthetic world: hospitals, doctors, policies and members. A pure function of (profile, seed).

Large populations (2 M members in `dev`) are numpy arrays; string identities are derived on demand.
Personal data is visibly fake (PLAN.md rule 10): phone numbers start +91-00000, e-mails are @example.com,
hospital names end with "(synthetic)".
"""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property

import numpy as np

from pulse.common.tokens import LOCAL_TOKENISER, Tokeniser
from pulse.generator import catalog
from pulse.generator.profile import RateProfile
from pulse.generator.rng import rng_for

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
MINUTE_MS = 60_000

_ADJ = ("Amber", "Banyan", "Cedar", "Delta", "Emerald", "Fern", "Garnet", "Harbour", "Indigo", "Jasmine",
        "Kestrel", "Lotus", "Maple", "Neem", "Opal", "Peacock", "Quartz", "River", "Saffron", "Teak")  # fmt: skip
_NOUN = ("Care", "Life", "Health", "Cure", "Wellness", "Mercy", "Hope", "Sunrise", "Valley", "Crest")
_SYL = ("an", "ra", "vi", "sh", "ka", "ni", "de", "ma", "ri", "ta", "ya", "lo", "su", "pa", "ve", "mi")


def _name(i: int, salt: int) -> str:
    r = np.random.Generator(np.random.PCG64([i, salt]))
    first = "".join(_SYL[k] for k in r.integers(0, len(_SYL), 3)).capitalize()
    last = "".join(_SYL[k] for k in r.integers(0, len(_SYL), 3)).capitalize()
    return f"{first} {last}"


@dataclass
class World:
    profile: RateProfile
    seed: int
    anchor_ms: int  # day 0 of the generated period (local midnight, as UTC epoch ms)
    tokeniser: Tokeniser = field(default=LOCAL_TOKENISER)

    # ----------------------------------------------------------------- hospitals and doctors
    @cached_property
    def hospital_city(self) -> np.ndarray:
        r = rng_for(self.seed, "hospital-city")
        w = np.array([c.weight for c in catalog.CITIES])
        return r.choice(len(catalog.CITIES), size=self.profile.hospitals, p=w / w.sum())

    @cached_property
    def hospital_size(self) -> np.ndarray:
        """Relative admission volume. A lognormal gives a few very busy hospitals (hot keys, ADR 0021)."""
        r = rng_for(self.seed, "hospital-size")
        s = r.lognormal(mean=0.0, sigma=0.8, size=self.profile.hospitals)
        return s / s.sum()

    @cached_property
    def hospital_skew_ms(self) -> np.ndarray:
        """Each hospital system's clock offset, fixed for the run (+/- clock_skew_max_seconds)."""
        r = rng_for(self.seed, "hospital-skew")
        m = self.profile.messiness.clock_skew_max_seconds * 1000
        return r.integers(-m, m + 1, size=self.profile.hospitals)

    @cached_property
    def hospital_bad(self) -> np.ndarray:
        r = rng_for(self.seed, "hospital-bad")
        return r.random(self.profile.hospitals) < self.profile.fraud.bad_hospital_fraction

    def hospital_id(self, h: int) -> str:
        return f"H{h + 1:05d}"

    def hospital_name(self, h: int) -> str:
        return f"{_ADJ[h % len(_ADJ)]} {_NOUN[(h // len(_ADJ)) % len(_NOUN)]} Hospital {h + 1} (synthetic)"

    def doctor_id(self, h: int, k: int) -> str:
        return f"D{h + 1:05d}{k:02d}"

    @cached_property
    def hospitals_by_city(self) -> list[np.ndarray]:
        return [np.flatnonzero(self.hospital_city == c) for c in range(len(catalog.CITIES))]

    # ----------------------------------------------------------------- policies and members
    @cached_property
    def _policy_layout(self) -> tuple[np.ndarray, np.ndarray]:
        """member -> policy index, and each policy's first member index."""
        r = rng_for(self.seed, "policy-sizes")
        sizes_p = np.array([0.45, 0.20, 0.15, 0.15, 0.05])
        n = self.profile.members
        est = int(n / self.profile.avg_members_per_policy * 1.2) + 10
        sizes = r.choice(np.arange(1, 6), size=est, p=sizes_p)
        cum = np.cumsum(sizes)
        n_pol = int(np.searchsorted(cum, n) + 1)
        sizes = sizes[:n_pol]
        sizes[-1] -= int(cum[n_pol - 1] - n)
        member_policy = np.repeat(np.arange(n_pol), sizes)
        first = np.concatenate([[0], np.cumsum(sizes)[:-1]])
        return member_policy, first

    @property
    def member_policy(self) -> np.ndarray:
        return self._policy_layout[0]

    @property
    def n_policies(self) -> int:
        return int(self._policy_layout[1].shape[0])

    @cached_property
    def policy_city(self) -> np.ndarray:
        r = rng_for(self.seed, "policy-city")
        w = np.array([c.weight for c in catalog.CITIES])
        return r.choice(len(catalog.CITIES), size=self.n_policies, p=w / w.sum())

    @cached_property
    def policy_start_day(self) -> np.ndarray:
        """Policy inception, in days relative to the anchor (renewals keep the original inception).

        Tenure mix (synthetic): 70% older than 3 years, 26% between 31 days and 3 years, 4% in the last
        30 days (so initial, disease-specific and pre-existing-disease waiting periods all occur, but rarely).
        """
        r = rng_for(self.seed, "policy-start")
        u = r.random(self.n_policies)
        days = np.where(
            u < 0.70,
            -r.integers(1095, 3650, size=self.n_policies),
            np.where(u < 0.96, -r.integers(31, 1095, size=self.n_policies), -r.integers(1, 31, size=self.n_policies)),
        )
        return days.astype(np.int64)

    @cached_property
    def policy_sum_insured_paise(self) -> np.ndarray:
        r = rng_for(self.seed, "policy-si")
        si = np.array(catalog.PLANS_SUM_INSURED_INR, dtype=np.int64) * 100
        return si[r.choice(len(si), size=self.n_policies, p=np.array(catalog.PLAN_WEIGHTS))]

    @cached_property
    def policy_room_cap(self) -> np.ndarray:
        r = rng_for(self.seed, "policy-room")
        caps = np.array([int(c) for c in catalog.ROOM_CAPS])
        return caps[r.choice(len(caps), size=self.n_policies, p=np.array(catalog.ROOM_CAP_WEIGHTS))]

    @cached_property
    def policy_utilised_paise(self) -> np.ndarray:
        """Sum insured already used this policy year (claims settled before the anchor)."""
        r = rng_for(self.seed, "policy-util")
        frac = np.where(r.random(self.n_policies) < 0.15, r.uniform(0.1, 0.95, self.n_policies), 0.0)
        return (self.policy_sum_insured_paise * frac).astype(np.int64)

    def policy_id(self, p: int) -> str:
        return f"P{p + 1:08d}"

    @cached_property
    def member_city(self) -> np.ndarray:
        return np.asarray(self.policy_city[self.member_policy])

    @cached_property
    def member_since_day(self) -> np.ndarray:
        """Coverage start of each member; ~6% joined mid-term (after the policy started)."""
        r = rng_for(self.seed, "member-since")
        start = self.policy_start_day[self.member_policy]
        late = r.random(self.profile.members) < 0.06
        offset = (r.random(self.profile.members) * np.maximum(-start, 1)).astype(np.int64)
        return np.asarray(np.where(late, start + offset, start), dtype=np.int64)

    @cached_property
    def member_ped(self) -> np.ndarray:
        """Pre-existing disease flags: bit i = chronic diagnosis i (catalog order) declared at enrolment."""
        r = rng_for(self.seed, "member-ped")
        chronic = [i for i, d in enumerate(catalog.DIAGNOSES) if d.chronic]
        flags = np.zeros(self.profile.members, dtype=np.int64)
        for i in chronic:
            flags |= (r.random(self.profile.members) < 0.04).astype(np.int64) << i
        return flags

    @cached_property
    def member_propensity(self) -> np.ndarray:
        """How often a member is admitted (gamma: most rarely, a few often)."""
        r = rng_for(self.seed, "member-propensity")
        return r.gamma(shape=0.5, scale=2.0, size=self.profile.members)

    @cached_property
    def member_age_band(self) -> np.ndarray:
        r = rng_for(self.seed, "member-age")
        return r.choice(6, size=self.profile.members, p=[0.18, 0.17, 0.2, 0.18, 0.15, 0.12])

    @cached_property
    def member_gender(self) -> np.ndarray:
        r = rng_for(self.seed, "member-gender")
        return r.choice(2, size=self.profile.members)

    AGE_BANDS = ("0-17", "18-30", "31-45", "46-60", "61-75", "76+")
    GENDERS = ("F", "M")

    @cached_property
    def members_by_city(self) -> list[tuple[np.ndarray, np.ndarray]]:
        """Per city: member indices and the cumulative propensity used to pick admitted members."""
        out = []
        for c in range(len(catalog.CITIES)):
            idx = np.flatnonzero(self.member_city == c)
            out.append((idx, np.cumsum(self.member_propensity[idx])))
        return out

    def member_id(self, m: int) -> str:
        return f"M{m + 1:09d}"

    def member_token(self, m: int) -> str:
        return self.tokeniser.member(self.member_id(m))

    def member_phone(self, m: int) -> str:
        return f"+91-00000-{m % 100000:05d}"  # visibly fake; collisions across 100k members are intended noise

    def member_address(self, m: int) -> str:
        city = catalog.CITIES[int(self.member_city[m])].name
        return f"{m % 997 + 1} Synthetic Lane, Block {m % 89 + 1}, {city} (synthetic)"

    def pii_row(self, m: int) -> dict[str, str]:
        return {
            "member_token": self.member_token(m),
            "member_id": self.member_id(m),
            "full_name": _name(m, self.seed) + " (synthetic)",
            "phone": self.member_phone(m),
            "email": f"m{m + 1:09d}@example.com",
            "address": self.member_address(m),
        }

    # ----------------------------------------------------------------- helpers
    def day_start_ms(self, day: int) -> int:
        return self.anchor_ms + day * DAY_MS
