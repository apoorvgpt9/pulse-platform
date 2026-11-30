"""The offline point-in-time reference equals a brute-force evaluation, whatever the relation between the clocks.

Regression (Phase 7, B4 at 30 days): the reference pruned inputs in *visibility* order assuming ingest time >=
event time - 5 min. In a compressed replay whose simulated dates run past the wall clock, records are ingested
before their event time, so it pruned real inputs and reported 810 false skews. These tests generate worlds where
ingest and event times are independent and compare against no pruning at all.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from pulse.features import definitions, offline
from pulse.features.definitions import Feature
from pulse.features.offline import Rec

H, D = 3_600_000, 86_400_000
FS = replace(
    definitions.load(),
    features=(
        Feature("h_count_1h", 1, "hospital", "count", source="preauth.validated", window_ms=H),
        Feature(
            "h_sum_24h",
            1,
            "hospital",
            "sum",
            source="preauth.validated",
            field="estimated_cost_paise",
            scale=0.01,
            window_ms=D,
        ),
        Feature(
            "h_mean_24h",
            1,
            "hospital",
            "mean",
            source="preauth.validated",
            field="estimated_cost_paise",
            scale=0.01,
            window_ms=D,
        ),
        Feature("h_stays_24h", 1, "hospital", "count", source="stay.events", window_ms=D),
        Feature("h_others_24h", 1, "hospital", "distinct_others", source="preauth.validated", window_ms=D),
        Feature("m_count_all", 1, "member", "count", source="preauth.validated", window_ms=0),
    ),
)
LAG = 1000


def _rec(src: int, i: int, ingest: int, event: int, hospital: str, member: str, partition: int) -> Rec:
    f: dict[str, Any] = {"request_id": f"R-{i}", "hospital_id": hospital, "member_token": member,
                         "estimated_cost_paise": 1000 * (i + 1), "amount_paise": 10 * i,
                         "request_type": "INITIAL", "admission_id": f"A-{i}"}  # fmt: skip
    return Rec(src, ingest, partition, i, ingest + LAG, src, event, f, 1000 * (i + 1))


def _brute(fs: Any, requests: list[Rec], inputs: list[Rec]) -> dict[str, dict[str, float | None]]:
    out: dict[str, dict[str, float | None]] = {}
    for q in requests:
        qk = (q.ingest, q.rank, q.partition, q.offset)
        vec: dict[str, float | None] = {}
        for f in fs.features:
            k = offline.entity_key(f.entity, q)
            visible = [x for x in inputs if offline.entity_key(f.entity, x) == k and x.vis_key() < qk]
            vec[f.name] = offline.eval_feature(f, q, visible)
        out[q.f["request_id"]] = vec
    return out


world = st.lists(
    st.tuples(
        st.integers(0, 1),
        st.integers(0, 3 * D),
        st.integers(0, 3 * D),
        st.sampled_from(["H1", "H2"]),
        st.sampled_from(["m1", "m2", "m3"]),
        st.integers(0, 2),
    ),
    min_size=1,
    max_size=40,
)


@settings(max_examples=150, deadline=None)
@given(world)
def test_reference_equals_brute_force_with_independent_clocks(items: list[tuple[int, int, int, str, str, int]]) -> None:
    recs = [_rec(src, i, ingest, event, h, m, p) for i, (src, ingest, event, h, m, p) in enumerate(items)]
    validated = [r for r in recs if r.src == 0]
    stays = [r for r in recs if r.src == 1]
    ref = offline.compute(FS, validated, stays, [])
    assert ref.vectors == _brute(FS, offline.dedupe_requests(validated), [*offline.dedupe_requests(validated), *stays])


def test_records_ingested_before_their_event_time_are_not_pruned() -> None:
    # simulated dates two days after the wall clock: everything is ingested "before" it happens
    t0 = 10 * D
    inputs = [_rec(0, i, 1_000 + 10 * i, t0 + 2 * D + 60_000 * i, "H1", f"m{i}", 0) for i in range(5)]
    q = _rec(0, 9, 5_000, t0 + 2 * D + 30 * 60_000, "H1", "m9", 0)
    ref = offline.compute(FS, [*inputs, q], [], [])
    assert ref.vectors["R-9"]["h_count_1h"] == 5.0
    assert ref.vectors["R-9"]["h_others_24h"] == 5.0
