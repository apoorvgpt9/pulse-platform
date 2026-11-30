"""The hospital notifier simulator: the hospital side of a decision notification, with idempotent receipt.

``POST /notifications`` with an ``Idempotency-Key`` header stores the notification once; a repeated key only
increments its delivery count (so tests can prove redeliveries happened and were absorbed). Synthetic
stand-in for the hospitals' systems; the data lives in the ``hospital_inbox`` table of the Tier A database.
"""

from __future__ import annotations

import json
from typing import Any

import psycopg
from fastapi import FastAPI, Header, HTTPException

from pulse.common.config import profile


def create_app(dsn: str | None = None) -> FastAPI:
    app = FastAPI(title="PULSE hospital notifier simulator (synthetic)")
    conn_str = dsn or profile()["postgres"]["pulse_dsn"]

    @app.post("/notifications")
    def receive(body: dict[str, Any], idempotency_key: str | None = Header(default=None)) -> dict[str, Any]:
        if not idempotency_key:
            raise HTTPException(status_code=400, detail="Idempotency-Key header required")
        with psycopg.connect(conn_str, autocommit=True) as conn:
            row = conn.execute(
                """INSERT INTO hospital_inbox (notification_id, hospital_id, payload) VALUES (%s, %s, %s)
                   ON CONFLICT (notification_id) DO UPDATE SET deliveries = hospital_inbox.deliveries + 1
                   RETURNING deliveries""",
                (idempotency_key, body.get("hospital_id", ""), json.dumps(body.get("payload"))),
            ).fetchone()
        deliveries = int(row[0]) if row else 1
        return {"notification_id": idempotency_key, "duplicate": deliveries > 1, "deliveries": deliveries}

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    return app
