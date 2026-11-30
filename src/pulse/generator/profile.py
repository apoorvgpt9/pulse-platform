"""Rate profiles (config/rates/*.yaml) as validated models."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

CONFIG_DIR = Path(__file__).resolve().parents[3] / "config"


class Curve(BaseModel):
    model_config = ConfigDict(extra="forbid")
    timezone: str = "Asia/Kolkata"
    hourly: list[float] = Field(min_length=24, max_length=24)
    weekday: list[float] = Field(min_length=7, max_length=7)

    def hourly_norm(self) -> list[float]:
        m = sum(self.hourly) / 24
        return [h / m for h in self.hourly]

    def weekday_norm(self) -> list[float]:
        m = sum(self.weekday) / 7
        return [w / m for w in self.weekday]

    def peak_factor(self) -> float:
        """Busiest hour of the week divided by the average hour."""
        return max(self.hourly_norm()) * max(self.weekday_norm())


class Fraud(BaseModel):
    model_config = ConfigDict(extra="forbid")
    upcoding: float
    room_inflation: float
    unbundling: float
    phantom: float
    overlap: float
    velocity: float
    ring: float
    bad_hospital_fraction: float
    bad_hospital_multiplier: float
    ring_count: int
    ring_size: tuple[int, int]

    def total(self) -> float:
        return (
            self.upcoding
            + self.room_inflation
            + self.unbundling
            + self.phantom
            + self.overlap
            + self.velocity
            + self.ring
        )


class Messiness(BaseModel):
    model_config = ConfigDict(extra="forbid")
    clock_skew_max_seconds: int
    duplicate_probability: float
    duplicate_max_extra_copies: int
    reorder_probability: float
    reorder_max_delay_seconds: int
    delivery_latency_ms_median: int
    outage_probability_per_hospital_day: float
    outage_hours: tuple[float, float]


class Labels(BaseModel):
    model_config = ConfigDict(extra="forbid")
    investigated_fraud_probability: float
    investigated_clean_probability: float
    inconclusive_probability: float
    delay_days: tuple[int, int]


class PolicyChanges(BaseModel):
    model_config = ConfigDict(extra="forbid")
    endorsements_per_day: float
    backdated_fraction: float
    backdated_days: tuple[int, int]
    member_additions_per_day: float
    cancellations_per_day: float
    utilisation_updates_per_day: float


class Provider(BaseModel):
    model_config = ConfigDict(extra="forbid")
    suspensions_per_day: float
    reinstate_after_hours: tuple[float, float]


class Ramp(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start_multiplier: float
    step_multiplier: float
    step_seconds: int
    max_multiplier: float
    stop_when_p99_ms_above: float
    stop_when_lag_growth_s_above: float


class RateProfile(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    description: str
    seed_default: int
    hospitals: int = Field(gt=0)
    doctors_per_hospital: int = Field(gt=0)
    members: int = Field(gt=0)
    avg_members_per_policy: float = Field(ge=1)
    preauths_per_day: float = Field(gt=0)
    stay_events_per_day: float = Field(ge=0)
    enhancement_probability: float = Field(ge=0, le=1)
    curve: Curve
    fraud: Fraud
    messiness: Messiness
    labels: Labels
    policy_changes: PolicyChanges
    provider: Provider
    ramp: Ramp | None = None
    executable: bool = True

    @field_validator("name")
    @classmethod
    def _known(cls, v: str) -> str:
        if not v.isidentifier():
            raise ValueError("profile name must be an identifier")
        return v

    def admissions_per_day(self) -> float:
        """Every admission has an INITIAL and a DISCHARGE request, plus optional ENHANCEMENTs."""
        requests_per_admission = 2.0 + self.enhancement_probability + 2.5 * self.fraud.unbundling
        return self.preauths_per_day / requests_per_admission


def load_profile(name_or_path: str) -> RateProfile:
    p = Path(name_or_path)
    if not p.suffix:
        p = CONFIG_DIR / "rates" / f"{name_or_path}.yaml"
    return RateProfile.model_validate(yaml.safe_load(p.read_text()))
