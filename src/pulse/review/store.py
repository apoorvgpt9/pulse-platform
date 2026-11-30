"""The review queue's store (Postgres, ADR 0023): one case per PEND decision, and every action attempt.

Concurrency rule: **the first action wins.** A reviewer action names the case version it saw; it applies only
if the case is still at that version and undecided, in one ``UPDATE ... WHERE version = %s`` (the row lock
serialises concurrent attempts, so exactly one of two simultaneous actions at the same version applies). The
loser gets a :class:`Conflict` naming the winner. SLA timer actions do not know the case version (the timer job
only sees decisions); they apply only while the case is undecided, so they lose to any reviewer who decided
first, and a reviewer loses to an SLA action that committed first.

Every attempt is recorded in ``review_actions`` (the audit trail), applied or not. An applied reviewer action
also carries its ``reviewer.actions`` Avro record, which the relay publishes (an outbox: the action and its
record commit in one transaction, so a crash can neither lose a decided action nor publish an undecided one).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg.rows import dict_row

FINAL_ACTIONS = ("APPROVE", "REJECT")
REVIEWER_ACTIONS = ("APPROVE", "REJECT", "ESCALATE")
CASE_COLUMNS = (
    "request_id, member_token, hospital_id, request_type, status, version, reason_codes, fraud_score, high_risk,"
    " estimated_cost_paise, approvable_amount_paise, opened_at, sla_deadline, escalated_at, supervisor_at,"
    " decided_by, final_action, final_amount_paise, actor, winning_action_id, decided_at, trace_id"
)


def reviewer_action_id(request_id: str, reviewer_id: str, expected_version: int, action: str) -> str:
    """Deterministic: a retried HTTP request (same reviewer, same version, same action) is the same action."""
    h = hashlib.sha256(f"{request_id}|{reviewer_id}|{expected_version}|{action}".encode()).hexdigest()[:24]
    return f"A-{h}"


@dataclass(frozen=True)
class Applied:
    action_id: str
    version: int  # the case version after the action
    status: str
    replayed: bool = False  # the same action was already applied (an idempotent retry)


@dataclass(frozen=True)
class Conflict:
    """The action lost: the case moved on (another action applied first) or was already decided."""

    action_id: str
    current_version: int
    status: str
    decided_by: str | None
    actor: str | None
    final_action: str | None


@dataclass(frozen=True)
class NotFound:
    request_id: str


Result = Applied | Conflict | NotFound


def open_case(conn: psycopg.Connection[Any], d: dict[str, Any], estimated_cost_paise: int,
              approvable_amount_paise: int | None, high_risk: bool) -> None:  # fmt: skip
    """Open the review case of a PEND decision ``d`` (inside the decision service's transaction; idempotent)."""
    conn.execute(
        """INSERT INTO review_cases (request_id, member_token, hospital_id, request_type, status, version,
               reason_codes, fraud_score, high_risk, estimated_cost_paise, approvable_amount_paise, opened_at,
               sla_deadline, trace_id)
           VALUES (%s, %s, %s, %s, 'OPEN', 0, %s, %s, %s, %s, %s, to_timestamp(%s / 1000.0),
                   to_timestamp(%s / 1000.0), %s)
           ON CONFLICT (request_id) DO NOTHING""",
        (d["request_id"], d["member_token"], d["hospital_id"], d["request_type"], d["reason_codes"],
         d["fraud_score"], high_risk, estimated_cost_paise, approvable_amount_paise, d["decided_at"],
         d["sla_deadline"], d["trace_id"]),
    )  # fmt: skip


def _record(conn: psycopg.Connection[Any], *, action_id: str, request_id: str, source: str, actor: str, action: str,
            expected_version: int, result: str, detail: str | None, record: bytes | None) -> bool:  # fmt: skip
    cur = conn.execute(
        """INSERT INTO review_actions (action_id, request_id, source, actor, action, expected_version, result,
               detail, record) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (action_id) DO NOTHING""",
        (action_id, request_id, source, actor, action, expected_version, result, detail, record),
    )
    return cur.rowcount == 1


def case(conn: psycopg.Connection[Any], request_id: str) -> dict[str, Any] | None:
    with conn.cursor(row_factory=dict_row) as cur:
        sql = f"SELECT {CASE_COLUMNS} FROM review_cases WHERE request_id = %s"  # noqa: S608 (constant columns)
        return cur.execute(sql, (request_id,)).fetchone()


def queue(conn: psycopg.Connection[Any], status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
    """Undecided cases (or one status), most urgent first: escalated, then by deadline."""
    where = "status <> 'DECIDED'" if status is None else "status = %s"
    params: tuple[Any, ...] = (limit,) if status is None else (status, limit)
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(
            f"SELECT {CASE_COLUMNS} FROM review_cases WHERE {where}"  # noqa: S608 (fixed fragments only)
            " ORDER BY escalated_at IS NULL, sla_deadline, request_id LIMIT %s",
            params,
        ).fetchall()


def _conflict(conn: psycopg.Connection[Any], action_id: str, request_id: str) -> Conflict | NotFound:
    c = case(conn, request_id)
    if c is None:
        return NotFound(request_id)
    return Conflict(action_id, int(c["version"]), str(c["status"]), c["decided_by"], c["actor"], c["final_action"])


def apply_reviewer_action(conn: psycopg.Connection[Any], *, request_id: str, reviewer_id: str, action: str,
                          expected_version: int, approved_amount_paise: int | None, now_ms: int,
                          encode: Any) -> Result:  # fmt: skip
    """Apply a reviewer's action with an optimistic version check, in one transaction.

    ``encode(action_dict) -> bytes`` builds the reviewer.actions record (stored with the action, published by
    the relay). APPROVE and REJECT decide the case; ESCALATE hands it to a supervisor (still undecided)."""
    if action not in REVIEWER_ACTIONS:
        raise ValueError(f"unknown reviewer action {action!r}")
    action_id = reviewer_action_id(request_id, reviewer_id, expected_version, action)
    with conn.transaction():
        prior = conn.execute("SELECT result FROM review_actions WHERE action_id = %s", (action_id,)).fetchone()
        if prior is not None and prior[0] == "APPLIED":  # an HTTP retry of an action that already won
            c = case(conn, request_id)
            assert c is not None
            return Applied(action_id, int(c["version"]), str(c["status"]), replayed=True)
        final = action in FINAL_ACTIONS
        row = conn.execute(
            """UPDATE review_cases SET version = version + 1,
                   status = CASE WHEN %(final)s THEN 'DECIDED' ELSE 'SUPERVISOR' END,
                   supervisor_at = CASE WHEN %(final)s THEN supervisor_at ELSE to_timestamp(%(now)s / 1000.0) END,
                   decided_by = CASE WHEN %(final)s THEN 'REVIEWER' END,
                   final_action = CASE WHEN %(final)s THEN %(action)s END,
                   final_amount_paise = CASE WHEN %(action)s = 'APPROVE'
                       THEN coalesce(%(amount)s, approvable_amount_paise) END,
                   actor = %(reviewer)s,
                   winning_action_id = CASE WHEN %(final)s THEN %(action_id)s END,
                   decided_at = CASE WHEN %(final)s THEN to_timestamp(%(now)s / 1000.0) END
               WHERE request_id = %(rid)s AND version = %(expected)s AND status <> 'DECIDED'
                 AND (%(final)s OR status = 'OPEN')
               RETURNING version, status, member_token, final_amount_paise, trace_id""",
            {"final": final, "now": now_ms, "action": action, "amount": approved_amount_paise,
             "reviewer": reviewer_id, "action_id": action_id, "rid": request_id, "expected": expected_version},
        ).fetchone()  # fmt: skip
        if row is None:
            lost = _conflict(conn, action_id, request_id)
            if isinstance(lost, Conflict):
                _record(conn, action_id=action_id, request_id=request_id, source="REVIEWER", actor=reviewer_id,
                        action=action, expected_version=expected_version, result="CONFLICT",
                        detail=f"case at version {lost.current_version}, {lost.status}", record=None)  # fmt: skip
            return lost
        version, status, member_token, amount, trace_id = row
        record = encode({
            "action_id": action_id, "request_id": request_id, "member_token": member_token,
            "reviewer_id": reviewer_id, "action": action, "approved_amount_paise": amount,
            "expected_version": expected_version, "event_time": now_ms, "trace_id": trace_id,
        })  # fmt: skip
        _record(conn, action_id=action_id, request_id=request_id, source="REVIEWER", actor=reviewer_id,
                action=action, expected_version=expected_version, result="APPLIED", detail=None,
                record=record)  # fmt: skip
        return Applied(action_id, int(version), str(status))


def apply_sla_action(conn: psycopg.Connection[Any], a: dict[str, Any], now_ms: int) -> Result:
    """Apply an SLA timer action (inside the decision service's batch transaction; idempotent on re-processing).

    ESCALATE marks an undecided case escalated (priority only; the version is unchanged). AUTO_APPROVE decides an
    OPEN case; SUPERVISOR hands an OPEN case to a supervisor. Both lose to any reviewer action that came first."""
    kind, rid, action_id = str(a["kind"]), str(a["request_id"]), str(a["action_id"])
    expected = int(a["expected_version"])
    if kind == "ESCALATE":
        row = conn.execute(
            "UPDATE review_cases SET escalated_at = to_timestamp(%s / 1000.0)"
            " WHERE request_id = %s AND status <> 'DECIDED' AND escalated_at IS NULL RETURNING version, status",
            (now_ms, rid),
        ).fetchone()
    elif kind == "AUTO_APPROVE":
        row = conn.execute(
            """UPDATE review_cases SET version = version + 1, status = 'DECIDED', decided_by = 'SLA_TIMER',
                   final_action = 'APPROVE', final_amount_paise = approvable_amount_paise, actor = 'sla-timer',
                   winning_action_id = %s, decided_at = to_timestamp(%s / 1000.0)
               WHERE request_id = %s AND status = 'OPEN' AND NOT high_risk RETURNING version, status""",
            (action_id, now_ms, rid),
        ).fetchone()
        if row is None:
            c = case(conn, rid)
            if c is not None and c["status"] == "OPEN" and c["high_risk"]:
                # never auto-approve what the model flagged, whatever the timer job's parameters (ADR 0028)
                row = _to_supervisor(conn, rid, now_ms)
    elif kind == "SUPERVISOR":
        row = _to_supervisor(conn, rid, now_ms)
    else:
        raise ValueError(f"unknown SLA action {kind!r}")
    if row is None:
        lost = _conflict(conn, action_id, rid)
        if isinstance(lost, Conflict):
            _record(conn, action_id=action_id, request_id=rid, source="SLA_TIMER", actor="sla-timer", action=kind,
                    expected_version=expected, result="CONFLICT",
                    detail=f"case at version {lost.current_version}, {lost.status}", record=None)  # fmt: skip
        return lost
    _record(conn, action_id=action_id, request_id=rid, source="SLA_TIMER", actor="sla-timer", action=kind,
            expected_version=expected, result="APPLIED", detail=None, record=None)  # fmt: skip
    return Applied(action_id, int(row[0]), str(row[1]))


def _to_supervisor(conn: psycopg.Connection[Any], rid: str, now_ms: int) -> Any:
    return conn.execute(
        "UPDATE review_cases SET version = version + 1, status = 'SUPERVISOR', actor = 'sla-timer',"
        " supervisor_at = to_timestamp(%s / 1000.0)"
        " WHERE request_id = %s AND status = 'OPEN' RETURNING version, status",
        (now_ms, rid),
    ).fetchone()


def winning_action(conn: psycopg.Connection[Any], request_id: str) -> str | None:
    row = conn.execute("SELECT winning_action_id FROM review_cases WHERE request_id = %s", (request_id,)).fetchone()
    return None if row is None else row[0]


def unpublished_actions(conn: psycopg.Connection[Any], limit: int = 500) -> list[tuple[str, str, bytes, str]]:
    """Applied reviewer actions not yet relayed: (action_id, member_token, record, trace_id)."""
    rows = conn.execute(
        """SELECT a.action_id, c.member_token, a.record, c.trace_id FROM review_actions a
           JOIN review_cases c USING (request_id)
           WHERE a.record IS NOT NULL AND a.published_at IS NULL ORDER BY a.created_at, a.action_id LIMIT %s""",
        (limit,),
    ).fetchall()
    return [(str(r[0]), str(r[1]), bytes(r[2]), str(r[3])) for r in rows]


def mark_published(conn: psycopg.Connection[Any], action_ids: list[str]) -> None:
    if action_ids:
        conn.execute("UPDATE review_actions SET published_at = now() WHERE action_id = ANY(%s)", (action_ids,))
