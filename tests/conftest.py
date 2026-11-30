"""Shared fixtures: a tiny rate profile so generator tests run in seconds."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from pulse.generator.profile import RateProfile, load_profile

IST = timezone(timedelta(hours=5, minutes=30))
ANCHOR_MS = int(datetime(2026, 11, 2, tzinfo=IST).timestamp() * 1000)  # a Monday


def tiny_profile(**overrides: object) -> RateProfile:
    base = load_profile("fast").model_dump()
    base.update({"name": "tiny", "hospitals": 8, "members": 4000, "preauths_per_day": 400, "stay_events_per_day": 6000})
    base["messiness"]["outage_probability_per_hospital_day"] = 0.15  # make outages common enough to test
    base["fraud"]["ring_count"] = 1
    base.update(overrides)
    return RateProfile.model_validate(base)


@pytest.fixture
def tiny() -> RateProfile:
    return tiny_profile()


@pytest.fixture
def anchor_ms() -> int:
    return ANCHOR_MS
