"""The reviewer.actions relay: publishes applied reviewer actions from the review_actions outbox (ADR 0023).

An applied action and its Avro record commit in one Postgres transaction (``store.apply_reviewer_action``), so
the relay only has to deliver them at least once: produce with an idempotent producer, wait for the broker's
acknowledgement, then stamp ``published_at``. A crash in between publishes the action again; the decision
service makes at most one final decision per request (and only from the case's winning action), so a duplicate
changes nothing.
"""

from __future__ import annotations

import threading
import time

import psycopg
import structlog
from confluent_kafka import Producer

from pulse.common.kafka import producer_config
from pulse.observability.tracing import HEADER, Tracing
from pulse.review import store

log = structlog.get_logger("pulse.review.relay")
TOPIC = "reviewer.actions"


def relay_once(conn: psycopg.Connection[object], producer: Producer, batch: int = 500) -> int:
    rows = store.unpublished_actions(conn, batch)
    if not rows:
        return 0
    errors: list[str] = []

    def ack(err: object, _msg: object) -> None:
        if err is not None:
            errors.append(str(err))

    for _action_id, member_token, record, trace_id in rows:
        # the action joins its request's trace (the decision service's "decide.review" span hangs under it)
        headers: list[tuple[str, str | bytes | None]] | None = (
            [(HEADER, Tracing.root_header(trace_id).encode())] if len(trace_id) == 32 else None
        )
        producer.produce(TOPIC, key=member_token.encode(), value=record, headers=headers, on_delivery=ack)
    left = producer.flush(30)
    if left or errors:
        raise RuntimeError(f"reviewer.actions delivery failed ({left} unacknowledged): {errors[:3]}")
    with conn.transaction():
        store.mark_published(conn, [r[0] for r in rows])
    return len(rows)


def run(dsn: str, *, stop: threading.Event | None = None, idle_exit_s: float | None = None,
        poll_s: float = 0.1) -> int:  # fmt: skip
    """Relay until ``stop`` is set or idle for ``idle_exit_s``; returns the number of actions published."""
    producer = Producer(producer_config("review-relay"))
    published = 0
    idle_since = time.monotonic()
    with psycopg.connect(dsn, autocommit=True) as conn:
        while stop is None or not stop.is_set():
            try:
                n = relay_once(conn, producer)
            except RuntimeError as e:
                log.warning("relay batch failed; retrying", error=str(e))
                time.sleep(1)
                continue
            published += n
            if n:
                idle_since = time.monotonic()
                continue
            if idle_exit_s is not None and time.monotonic() - idle_since > idle_exit_s:
                break
            time.sleep(poll_s)
    return published
