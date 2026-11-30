"""The feature definitions load identically for Python (and the Java tests check the same file)."""

from __future__ import annotations

import pytest

from pulse.features import definitions, offline, windows

H = 3_600_000
T0 = 1_793_557_800_000  # an IST midnight


def test_durations() -> None:
    assert definitions.millis("250ms") == 250
    assert definitions.millis("5h30m") == 19_800_000
    with pytest.raises(ValueError, match="bad duration"):
        definitions.millis("7 minutes")


def test_core_definitions() -> None:
    fs = definitions.load()
    assert fs.id == "core@1"
    assert len({f.name for f in fs.features}) == len(fs.features)
    assert fs.visibility["decisions"].lag_ms == 30_000
    assert fs.window("hospital_requests_1h").offset_ms(fs.timezone_offset_ms) == 30 * 60_000
    assert {w.kind for w in fs.windows} == {"tumbling", "sliding", "session"}


def _rec(rid: str, ingest: int, et: int, member: str = "m", typ: str = "INITIAL", part: int = 0) -> offline.Rec:
    f = {"request_id": rid, "member_token": member, "admission_id": "A-" + rid, "hospital_id": "H1",
         "hospital_city": "Pune", "procedure_code": "P", "request_type": typ, "contact_phone_token": "ph",
         "contact_address_token": "ad", "room_category": "GENERAL", "room_cap": "PRIVATE", "policy_found": True,
         "sum_insured_paise": 10_000_000, "si_utilised_paise": 0, "policy_start_date": et - 86_400_000,
         "member_covered_from": et - 86_400_000}  # fmt: skip
    return offline.Rec(0, ingest, part, ingest, ingest + 1000, 2, et, f, 1_000_000)


def test_point_in_time_visibility() -> None:
    fs = definitions.load()
    old = _rec("a", T0, T0 - 3_600_000)
    recent = _rec("b", T0 + 9_500, T0 - 3_600_000)  # ingested 0.5 s before q: not yet visible (lag 1 s)
    q = _rec("q", T0 + 10_000, T0)
    ref = offline.compute(fs, [old, recent, q], [], [])
    assert ref.vectors["q"]["member_requests_24h"] == 1.0
    assert ref.vectors["q"]["member_admissions_30d"] == 1.0
    assert ref.vectors["q"]["ring_phone_other_members_90d"] == 0.0
    assert ref.vectors["q"]["member_days_since_policy_start"] == 1.0
    assert ref.vectors["a"]["member_requests_24h"] == 0.0


def test_median_tolerance() -> None:
    vals = list(range(0, 1001))
    assert offline.median_within_tolerance(5.0, vals, 0.01, 0.02)
    assert not offline.median_within_tolerance(5.3, vals, 0.01, 0.02)
    assert offline.median_within_tolerance(None, [], 0.01, 0.02)


def test_batch_windows_match_flink_semantics() -> None:
    fs = definitions.load()
    w = fs.window("hospital_requests_1h")
    recs = [{"hospital_id": "H1", "event_time": T0 + 10}, {"hospital_id": "H1", "event_time": T0 + 31 * 60_000}]
    got = windows.batch(w, fs, recs)
    # IST hours start at :30 UTC; T0 is an IST midnight, so both fall in [T0, T0 + 1 h)
    assert got == {f"hospital_requests_1h|H1|{T0}|{T0 + H}": (2, 0)}
    s = fs.window("admission_stay_session")
    evs = [{"admission_id": "A", "event_time": T0}, {"admission_id": "A", "event_time": T0 + s.gap_ms},
           {"admission_id": "A", "event_time": T0 + 3 * s.gap_ms}]  # fmt: skip
    sessions = windows.batch(s, fs, evs)
    assert sorted(v for v in sessions.values()) == [(1, 0), (2, 0)]  # touching windows merge
