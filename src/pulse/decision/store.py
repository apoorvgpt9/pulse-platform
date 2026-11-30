"""The decision store (Postgres): decisions keyed by (request_id, decision_version), plus the outbox (ADR 0013).

All writes are idempotent: inserts use ON CONFLICT DO NOTHING on the natural keys, so a batch that is
re-processed after a crash cannot create a second decision, a second outbox row or a second final decision
(the partial unique index ``decisions_one_final`` enforces S1 in the database itself).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

DDL = Path(__file__).resolve().parents[3] / "infra" / "local" / "postgres" / "pulse.sql"


def init_db(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(DDL.read_text())  # trusted: the repository's own DDL file


def reset(dsn: str) -> None:
    """Empty the decision tables (tests and demos only)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("TRUNCATE decisions, outbox, hospital_inbox, review_cases, review_actions")


@dataclass(frozen=True)
class Stored:
    decision_id: str
    record: bytes
    published: bool


class DecisionStore:
    """One connection in autocommit mode; ``with store.transaction():`` groups writes into one transaction."""

    def __init__(self, dsn: str) -> None:
        self.conn = psycopg.connect(dsn, autocommit=True)

    def transaction(self) -> Any:
        return self.conn.transaction()

    def by_input(self, topic: str, partition: int, offset: int) -> Stored | None:
        """The decision an input record produced, if any (one input produces at most one decision: a request
        its automated decision v0, a reviewer or SLA action the final decision v1)."""
        row = self.conn.execute(
            "SELECT decision_id, record, published FROM decisions"
            " WHERE input_topic = %s AND input_partition = %s AND input_offset = %s",
            (topic, partition, offset),
        ).fetchone()
        return None if row is None else Stored(row[0], bytes(row[1]), bool(row[2]))

    def has_decision(self, request_id: str, version: int = 0) -> bool:
        return (
            self.conn.execute(
                "SELECT 1 FROM decisions WHERE request_id = %s AND decision_version = %s", (request_id, version)
            ).fetchone()
            is not None
        )

    def record(self, request_id: str, version: int) -> bytes | None:
        row = self.conn.execute(
            "SELECT record FROM decisions WHERE request_id = %s AND decision_version = %s", (request_id, version)
        ).fetchone()
        return None if row is None else bytes(row[0])

    def insert(self, d: dict[str, Any], record: bytes, explanation: dict[str, Any], outbox: dict[str, Any]) -> bool:
        """Insert a decision and its outbox row; False if the decision already existed (nothing written)."""
        cur = self.conn.execute(
            """INSERT INTO decisions (request_id, decision_version, decision_id, member_token, hospital_id, outcome,
                   is_final, approved_amount_paise, reason_codes, decided_by, fraud_score, model_name, model_version,
                   model_sha256, feature_set, input_topic, input_partition, input_offset, decided_at, record,
                   explanation)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                       to_timestamp(%s / 1000.0), %s, %s)
               ON CONFLICT DO NOTHING""",
            (d["request_id"], d["decision_version"], d["decision_id"], d["member_token"], d["hospital_id"],
             d["outcome"], d["is_final"], d["approved_amount_paise"], d["reason_codes"], d["decided_by"],
             d["fraud_score"], d["model_name"], d["model_version"], d["model_sha256"], d["feature_set"],
             d["input_topic"], d["input_partition"], d["input_offset"], d["decided_at"], record,
             json.dumps(explanation)),
        )  # fmt: skip
        if cur.rowcount != 1:
            return False
        self.conn.execute(
            """INSERT INTO outbox (notification_id, request_id, decision_id, hospital_id, payload)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
            (outbox["notification_id"], d["request_id"], d["decision_id"], d["hospital_id"], json.dumps(outbox)),
        )
        return True

    def mark_published(self, decision_ids: list[str]) -> None:
        if decision_ids:
            with self.conn.transaction():
                self.conn.execute("UPDATE decisions SET published = true WHERE decision_id = ANY(%s)", (decision_ids,))

    def close(self) -> None:
        self.conn.close()
