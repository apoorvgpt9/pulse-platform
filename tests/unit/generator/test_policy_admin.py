"""Bitemporal policy versions: a backdated endorsement restates later versions (generator/policy_admin.py)."""

from __future__ import annotations

from pulse.generator import catalog
from pulse.generator.policy_admin import PolicyAdmin, PolicyVersion, as_of
from pulse.generator.profile import RateProfile
from pulse.generator.scenario import PolicyChange
from pulse.generator.world import DAY_MS, World
from tests.conftest import ANCHOR_MS


def _admin(tiny: RateProfile) -> tuple[World, PolicyAdmin, int]:
    w = World(tiny, 1, ANCHOR_MS)
    pa = PolicyAdmin(w, joiners={})
    p = 0
    return w, pa, p


def test_backdated_endorsement_restates_later_versions(tiny: RateProfile) -> None:
    _w, pa, p = _admin(tiny)
    base = pa.base_policy(p)
    d = lambda n: ANCHOR_MS + n * DAY_MS  # noqa: E731
    # A: sum-insured top-up, effective day 5, recorded day 5
    pa.apply(PolicyChange(commit_ms=d(5), effective_ms=d(5), kind="SI_TOPUP", policy=p))
    # B: room-cap upgrade backdated to day 2, recorded day 10 (after A)
    pa.apply(PolicyChange(commit_ms=d(10), effective_ms=d(2), kind="ROOM_UPGRADE", policy=p))
    vs = pa.policy_versions(p)
    final_day3 = as_of(vs, d(3))
    final_day6 = as_of(vs, d(6))
    assert isinstance(final_day3, PolicyVersion) and isinstance(final_day6, PolicyVersion)
    assert final_day3.sum_insured_paise == base.sum_insured_paise  # the top-up was not valid yet on day 3
    assert final_day3.room_cap == min(base.room_cap + 1, int(catalog.Room.SUITE))
    assert final_day6.sum_insured_paise > base.sum_insured_paise  # both changes hold from day 5
    assert final_day6.room_cap == final_day3.room_cap
    # what was KNOWN on day 9 (before B was recorded): day 6 had the top-up but the old room cap
    known_day9 = as_of([v for v in vs if v.recorded_ms <= d(9)], d(6))
    assert isinstance(known_day9, PolicyVersion)
    assert known_day9.room_cap == base.room_cap
    assert known_day9.sum_insured_paise == final_day6.sum_insured_paise
    # restatement inserted rows; nothing was updated in place
    assert [r[1] for r in pa.emitted] == ["policy_versions"] * len(pa.emitted)
    assert len({(v.version_no) for v in vs}) == len(vs)


def test_change_before_inception_is_clamped(tiny: RateProfile) -> None:
    _, pa, p = _admin(tiny)
    start = pa.base_policy(p).start_ms
    pa.apply(PolicyChange(commit_ms=ANCHOR_MS, effective_ms=start - 400 * DAY_MS, kind="CANCEL", policy=p))
    assert min(v.effective_ms for v in pa.policy_versions(p)) == start
