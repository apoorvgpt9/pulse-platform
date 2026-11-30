"""PLAN.md Phase 1 DoD: the same seed gives an identical event multiset."""

from __future__ import annotations

import hashlib
import json
from collections import Counter

import pytest

from pulse.generator.engine import Engine, Window
from pulse.generator.profile import RateProfile, load_profile
from pulse.generator.world import World
from tests.conftest import ANCHOR_MS


def _multiset(profile: RateProfile, seed: int, days: int = 2) -> Counter[str]:
    e = Engine(World(profile, seed, ANCHOR_MS), Window(0, days, warm_days=5))
    c: Counter[str] = Counter()
    for m in e.messages():
        c[json.dumps([m.stream, m.key, m.value, m.deliver_at, m.copy], sort_keys=True)] += 1
    return c


def _digest(c: Counter[str]) -> str:
    return hashlib.sha256("\n".join(f"{k}\t{v}" for k, v in sorted(c.items())).encode()).hexdigest()


def test_same_seed_identical_multiset(tiny: RateProfile) -> None:
    a, b = _multiset(tiny, 42), _multiset(tiny, 42)
    assert sum(a.values()) > 5000
    assert a == b
    assert _digest(a) == _digest(b)


def test_different_seed_differs(tiny: RateProfile) -> None:
    assert _digest(_multiset(tiny, 42)) != _digest(_multiset(tiny, 43))


def test_order_is_deterministic_too(tiny: RateProfile) -> None:
    def seq(seed: int) -> list[tuple[int, str, str, int]]:
        e = Engine(World(tiny, seed, ANCHOR_MS), Window(0, 1, warm_days=3))
        return [(m.deliver_at, m.stream, m.event_id, m.copy) for m in e.messages()]

    assert seq(7) == seq(7)


@pytest.mark.slow
def test_fast_profile_day_is_deterministic() -> None:
    p = load_profile("fast")
    assert _digest(_multiset(p, p.seed_default, days=1)) == _digest(_multiset(p, p.seed_default, days=1))
