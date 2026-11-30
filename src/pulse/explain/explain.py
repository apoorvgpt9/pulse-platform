"""Explain any decision (B7): one record that says what the decision saw, how it was reached, and by whom.

The explanation is assembled from what was *recorded* at decision time, never recomputed from current state:

- the decision records (Postgres ``decisions``: the Avro bytes as produced, and the logged explanation);
- the input coordinates: the ``preauth.requested`` partition and offset the request came from, the
  ``preauth.enriched`` record the decision consumed, and the policy and member versions the temporal join used;
- the feature vector with feature versions, the rules that fired, the score, the model name, version and
  SHA-256, and the top SHAP contributions;
- the human side: the review case, every reviewer and SLA timer action (applied or lost), the final decision;
- the latency per hop from the recorded timestamps (LogAppendTime of each topic, ClickHouse ``pulse.hops``;
  decision time) and a link to the request's trace;
- a reproduction: the logged vector re-scored with the logged model version must give the logged score
  bit for bit (S7), and the model file must still match its SHA-256.
"""

from __future__ import annotations

import hashlib
import itertools
from typing import Any

import psycopg
from psycopg.rows import dict_row

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision.model import ModelStore, Scorer

HOPS = ("preauth.requested", "preauth.validated", "preauth.enriched", "decisions")


def _decisions(conn: psycopg.Connection[Any], request_id: str) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            "SELECT decision_version, decision_id, record, explanation, published FROM decisions"
            " WHERE request_id = %s ORDER BY decision_version",
            (request_id,),
        ).fetchall()


def _review(conn: psycopg.Connection[Any], request_id: str) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    with conn.cursor(row_factory=dict_row) as cur:
        case = cur.execute(
            "SELECT status, version, reason_codes, high_risk, opened_at, sla_deadline, escalated_at, supervisor_at,"
            " decided_by, final_action, final_amount_paise, actor, winning_action_id, decided_at"
            " FROM review_cases WHERE request_id = %s",
            (request_id,),
        ).fetchone()
        actions = cur.execute(
            "SELECT action_id, source, actor, action, expected_version, result, detail, created_at, published_at"
            " FROM review_actions WHERE request_id = %s ORDER BY created_at, action_id",
            (request_id,),
        ).fetchall()
    return case, actions


def _iso(v: Any) -> Any:
    return v.isoformat() if hasattr(v, "isoformat") else v


def hops_from_clickhouse(request_id: str) -> dict[str, int] | None:
    """LogAppendTime (ms) of the request's record on each topic, from ClickHouse ``pulse.hops``."""
    try:
        from pulse.analytics.store import ClickHouse  # noqa: PLC0415 (optional dependency at runtime)

        ch = ClickHouse()
        try:
            rows = ch.rows(
                "SELECT topic, toUnixTimestamp64Milli(min(ingest_time)) AS t FROM pulse.hops"
                " WHERE request_id = {rid:String} GROUP BY topic",
                param_rid=request_id,
            )
        finally:
            ch.close()
    except Exception:  # ClickHouse is optional for an explanation; the hops are then partial
        return None
    return {str(r["topic"]): int(r["t"]) for r in rows}


def latency_per_hop(record: dict[str, Any], hops: dict[str, int] | None) -> dict[str, Any]:
    """Durations between consecutive recorded instants on the automated path (milliseconds)."""
    t: dict[str, int] = {"preauth.requested": int(record["request_ingest_time"])}
    if hops:
        t.update({k: v for k, v in hops.items() if k in HOPS})
    t["decided"] = int(record["decided_at"])
    order = ["preauth.requested", "preauth.validated", "preauth.enriched", "decided", "decisions"]
    seen = [(k, t[k]) for k in order if k in t]
    labels = {
        ("preauth.requested", "preauth.validated"): "temporal policy join (Flink)",
        ("preauth.validated", "preauth.enriched"): "request features (Flink)",
        ("preauth.enriched", "decided"): "rules + model (decision service)",
        ("decided", "decisions"): "Kafka transaction commit",
    }
    steps: list[dict[str, Any]] = [
        {"from": a, "to": b, "ms": tb - ta, "hop": labels.get((a, b), f"{a} -> {b}")}
        for (a, ta), (b, tb) in itertools.pairwise(seen)
    ]
    total = seen[-1][1] - seen[0][1] if len(seen) > 1 else 0
    return {"instants_ms": dict(seen), "hops": steps, "end_to_end_ms": total,
            "source": "Kafka LogAppendTime per topic (ClickHouse pulse.hops) and the decision time"
            if hops else "request ingest time and decision time only (ClickHouse unavailable)"}  # fmt: skip


def trace_link(trace_id: str) -> str:
    tpl = str(profile().get("tracing", {}).get("trace_url", "http://127.0.0.1:16686/trace/{trace_id}"))
    return tpl.replace("{trace_id}", trace_id)


def reproduce(record: dict[str, Any], store: ModelStore | None = None) -> dict[str, Any]:
    """Re-score the logged vector with the logged model version (S7) and re-check the model's SHA-256."""
    if record["fraud_score"] is None:
        return {"scored": False, "reason": "decided by rules alone (no model score)"}
    store = store or ModelStore()
    name, version = str(record["model_name"]), str(record["model_version"])
    text = store.model_text(name, version)
    sha = hashlib.sha256(text.encode()).hexdigest()
    score, top = Scorer(store, name, version).score({f["name"]: f["value"] for f in record["features"]})
    logged_top = [(c["feature"], c["contribution"]) for c in record["shap_top"]]
    return {"scored": True, "model_sha256_matches": sha == record["model_sha256"],
            "logged_score": record["fraud_score"], "rescored": score, "bit_identical": score == record["fraud_score"],
            "shap_top_identical": [(n, c) for n, c in top] == logged_top}  # fmt: skip


def explain(request_id: str, *, dsn: str | None = None, with_hops: bool = True) -> dict[str, Any] | None:
    cfg = profile()
    serde = AvroSerde(RegistryClient(cfg["registry"]["url"]), "decisions", load_schema("decisions"))
    with psycopg.connect(dsn or cfg["postgres"]["pulse_dsn"], autocommit=True) as conn:
        rows = _decisions(conn, request_id)
        if not rows:
            return None
        case, actions = _review(conn, request_id)
    records = [serde.deserialize(bytes(r["record"])) for r in rows]
    v0, x0 = records[0], rows[0]["explanation"]
    final = next((rec for rec in records if rec["is_final"]), None)
    hops = hops_from_clickhouse(request_id) if with_hops else None
    return {
        "request_id": request_id,
        "trace_id": v0["trace_id"],
        "trace_link": trace_link(str(v0["trace_id"])),
        "request": {"type": v0["request_type"], "hospital_id": v0["hospital_id"], "member_token": v0["member_token"],
                    "policy_id": v0["policy_id"], "event_time": v0["request_event_time"],
                    "ingest_time": v0["request_ingest_time"], "sla_deadline": v0["sla_deadline"]},
        "inputs": {
            "preauth.requested": {"partition": x0["validated"]["topic_partition"],
                                  "offset": x0["validated"]["source_offset"]},
            "preauth.enriched": x0["input"],
            "validated_revision": x0["validated"]["revision"],
            "late_visibility_exceptions": x0.get("late_visibility_exceptions", 0),
        },
        "features": {"feature_set": v0["feature_set"], "vector": v0["features"]},
        "rules": {"version": x0.get("rules_version"), "fired": v0["rules_fired"]},
        "model": None if v0["fraud_score"] is None else {
            "name": v0["model_name"], "version": v0["model_version"], "sha256": v0["model_sha256"],
            "scorer": v0["scorer_version"], "score": v0["fraud_score"], "shap_top": v0["shap_top"],
            "challenger": {"version": v0["challenger_version"], "score": v0["challenger_score"]},
        },
        "decisions": [{"version": rec["decision_version"], "decision_id": rec["decision_id"],
                       "outcome": rec["outcome"], "is_final": rec["is_final"], "decided_by": rec["decided_by"],
                       "reason_codes": rec["reason_codes"], "flags": rec["flags"],
                       "approved_amount_paise": rec["approved_amount_paise"], "decided_at": rec["decided_at"],
                       "input": {"topic": rec["input_topic"], "partition": rec["input_partition"],
                                 "offset": rec["input_offset"]}, "published": row["published"],
                       "resolution": row["explanation"].get("resolution")}
                      for rec, row in zip(records, rows, strict=True)],
        "final": None if final is None else {"version": final["decision_version"], "outcome": final["outcome"],
                                             "decided_by": final["decided_by"]},
        "review": None if case is None else {"case": {k: _iso(v) for k, v in case.items()},
                                             "actions": [{k: _iso(v) for k, v in a.items()} for a in actions]},
        "latency": latency_per_hop(v0, hops),
        "reproduction": reproduce(v0),
    }  # fmt: skip
