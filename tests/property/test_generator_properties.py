"""Property tests: invariants of the generated stream hold for any seed (hypothesis)."""

from __future__ import annotations

from collections import defaultdict

from hypothesis import given, settings
from hypothesis import strategies as st

from pulse.generator.engine import Engine, Message, Window
from pulse.generator.world import HOUR_MS, World
from tests.conftest import ANCHOR_MS, tiny_profile

PROFILE = tiny_profile()


def _run(seed: int) -> tuple[Engine, list[Message]]:
    e = Engine(World(PROFILE, seed, ANCHOR_MS), Window(0, 2, warm_days=4))
    return e, list(e.messages())


@settings(max_examples=6, deadline=None)
@given(seed=st.integers(min_value=0, max_value=2**31 - 1))
def test_stream_invariants(seed: int) -> None:
    e, msgs = _run(seed)
    w = e.w
    hid_index = {w.hospital_id(h): h for h in range(w.profile.hospitals)}
    skew_max = w.profile.messiness.clock_skew_max_seconds * 1000
    last = -1
    originals: dict[str, dict[str, object]] = {}
    copies: dict[str, int] = defaultdict(int)
    for m in msgs:
        assert m.deliver_at >= last, "stream must be ordered by delivery time"
        last = m.deliver_at
        assert m.deliver_at >= m.true_time, "nothing is delivered before it happens"
        assert e.start_ms <= m.deliver_at < e.end_ms, "clipped to the window"
        if m.stream in ("preauth.requested", "stay.events"):
            h = hid_index[str(m.value["hospital_id"])]
            skew = int(m.value["event_time"]) - m.true_time
            assert skew == int(w.hospital_skew_ms[h]), "producer clock = true time + the hospital's fixed skew"
            assert abs(skew) <= skew_max
            late = m.deliver_at - m.true_time
            if late > HOUR_MS:  # only an outage holds a message back that long
                assert e._outage_end(h, m.true_time) is not None
        if m.stream == "preauth.requested":
            rid = str(m.value["request_id"])
            copies[rid] += 1
            if m.copy == 0:
                originals[rid] = m.value
            elif rid in originals:
                assert m.value == originals[rid], "a retry re-sends the identical message"
    truth = e.truth.requests
    assert set(truth) == set(copies)
    for rid, n in copies.items():
        assert truth[rid]["deliveries"] == n


@settings(max_examples=4, deadline=None)
@given(seed=st.integers(min_value=0, max_value=2**31 - 1))
def test_stays_respect_admission_and_phantoms_have_none(seed: int) -> None:
    e, msgs = _run(seed)
    adm = e.truth.admissions  # admissions whose INITIAL request is in the window
    checked = 0
    for m in msgs:
        if m.stream != "stay.events":
            continue
        a = adm.get(str(m.value["admission_id"]))
        if a is None:  # a warm-up admission (its INITIAL was before the window)
            continue
        assert a["has_stay_events"], "phantom admissions produce no stay events"
        assert a["admitted_at"] <= m.true_time < a["discharged_at"]
        checked += 1
    assert checked > 0


@settings(max_examples=4, deadline=None)
@given(seed=st.integers(min_value=0, max_value=2**31 - 1))
def test_ground_truth_outcomes_are_consistent(seed: int) -> None:
    e, _ = _run(seed)
    for r in e.truth.requests.values():
        if r["expected_rule_outcome"] == "ELIGIBLE":
            assert r["member_covered"] and r["policy_active"] and r["hospital_in_network"]
            assert r["initial_waiting_ok"] and r["ped_waiting_ok"] and r["specific_waiting_ok"]
        assert r["is_fraud"] == (r["pattern"] is not None)
