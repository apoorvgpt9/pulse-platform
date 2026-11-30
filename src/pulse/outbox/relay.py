"""The transactional outbox relay (ADR 0013): delivers decision notifications to hospitals, at least once.

Rows are written in the same Postgres transaction as their decision, so a decision exists iff its
notification is queued. The relay claims pending rows (``FOR UPDATE SKIP LOCKED``, so several relays can run),
POSTs each with its ``notification_id`` as the ``Idempotency-Key`` header, and marks it delivered. A crash
between the POST and the mark re-sends it; the receiver de-duplicates by the key, so the hospital sees each
notification once (S5).
"""

from __future__ import annotations

import time
from typing import Any

import httpx
import psycopg
import structlog

log = structlog.get_logger("pulse.outbox")


def relay(dsn: str, endpoint: str, *, batch: int = 100, idle_exit_s: float | None = None,
          crash_after: int | None = None) -> dict[str, int]:  # fmt: skip
    """Deliver until idle for ``idle_exit_s`` (None: forever). ``crash_after`` (tests) exits after N POSTs
    without marking the last one delivered: the redelivery case."""
    sent = delivered = 0
    idle_since = time.monotonic()
    with psycopg.connect(dsn, autocommit=True) as conn, httpx.Client(timeout=10) as http:
        while True:
            with conn.transaction():
                rows: list[Any] = conn.execute(
                    """SELECT notification_id, hospital_id, payload FROM outbox
                       WHERE delivered_at IS NULL ORDER BY created_at, notification_id
                       LIMIT %s FOR UPDATE SKIP LOCKED""",
                    (batch,),
                ).fetchall()
                for nid, hospital, payload in rows:
                    r = http.post(endpoint, json={"hospital_id": hospital, "payload": payload},
                                  headers={"Idempotency-Key": nid})  # fmt: skip
                    sent += 1
                    if crash_after is not None and sent >= crash_after:
                        raise SystemExit(137)  # the transaction rolls back: nothing is marked delivered
                    r.raise_for_status()
                    conn.execute(
                        "UPDATE outbox SET delivered_at = now(), attempts = attempts + 1 WHERE notification_id = %s",
                        (nid,),
                    )
                    delivered += 1
            if rows:
                idle_since = time.monotonic()
                continue
            if idle_exit_s is not None and time.monotonic() - idle_since > idle_exit_s:
                return {"sent": sent, "delivered": delivered}
            time.sleep(0.2)
