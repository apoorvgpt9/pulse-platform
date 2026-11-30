"""Batch references: recompute, from the generated files alone, what the streaming jobs must produce.

``temporal_reference`` is the Phase 3 reference: every de-duplicated request joined with the policy,
member and network state as of its event time, *with full knowledge* (all versions). After all corrections
the temporal-policy job's latest revision of each request must equal it field by field.
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

FIELDS = (
    "policy_found", "policy_version_no", "policy_status", "policy_start_date", "sum_insured_paise",
    "si_utilised_paise", "room_cap", "member_found", "member_version_no", "member_status",
    "member_covered_from", "member_ped_codes", "member_age_band", "member_gender", "hospital_network_status",
)  # fmt: skip


def _as_of(versions: list[dict[str, Any]], t: int) -> dict[str, Any] | None:
    best = None
    for v in versions:
        if v["effective_from"] <= t and (
            best is None
            or (v["effective_from"], v["recorded_at"], v["version_no"])
            > (best["effective_from"], best["recorded_at"], best["version_no"])
        ):
            best = v
    return best


def _versions(dirpath: Path) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]]]:
    pol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    mem: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in pq.read_table(dirpath / "policy_versions_seed.parquet").to_pylist():
        pol[r["policy_id"]].append(r)
    for r in pq.read_table(dirpath / "member_versions_seed.parquet").to_pylist():
        mem[r["member_token"]].append(r)
    ch = dirpath / "policy.changes.parquet"
    if ch.exists():
        for c in pq.read_table(ch).to_pylist():
            row = json.loads(c["row"])
            (pol[row["policy_id"]] if c["table"] == "policy_versions" else mem[row["member_token"]]).append(row)
    return pol, mem


def temporal_reference(dirpath: Path) -> dict[str, dict[str, Any]]:
    pol, mem = _versions(dirpath)
    providers: dict[str, list[tuple[int, str]]] = defaultdict(list)
    ps = dirpath / "provider.status.parquet"
    if ps.exists():
        for r in pq.read_table(ps).to_pylist():
            providers[r["hospital_id"]].append((int(r["effective_from"]), str(r["status"])))
    out: dict[str, dict[str, Any]] = {}
    for r in pq.read_table(dirpath / "preauth.requested.parquet").to_pylist():
        rid = r["request_id"]
        if rid in out:
            continue  # a retry of an already-seen request
        t = int(r["event_time"])
        versions = pol.get(r["policy_id"], [])
        pv = _as_of(versions, t) or (min(versions, key=lambda v: v["effective_from"]) if versions else None)
        mv = _as_of(mem.get(r["member_token"], []), t)
        net = "ACTIVE"
        best = None
        for eff, status in providers.get(r["hospital_id"], []):
            if eff <= t and (best is None or eff >= best):
                best, net = eff, status
        out[rid] = {
            "policy_found": pv is not None,
            "policy_version_no": pv["version_no"] if pv else None,
            "policy_status": pv["status"] if pv else None,
            "policy_start_date": pv["start_date"] if pv else None,
            "sum_insured_paise": pv["sum_insured_paise"] if pv else None,
            "si_utilised_paise": pv["si_utilised_paise"] if pv else None,
            "room_cap": pv["room_cap"] if pv else None,
            "member_found": mv is not None,
            "member_version_no": mv["version_no"] if mv else None,
            "member_status": mv["status"] if mv else None,
            "member_covered_from": mv["covered_from"] if mv else None,
            "member_ped_codes": mv["ped_codes"] if mv else None,
            "member_age_band": mv["age_band"] if mv else None,
            "member_gender": mv["gender"] if mv else None,
            "hospital_network_status": net,
        }
    return out
