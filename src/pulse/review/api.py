"""The review API and its one-page UI (Phase 8, ADR 0023).

- ``GET /api/cases``: the queue (undecided cases, escalated first, then by SLA deadline);
- ``GET /api/cases/{request_id}``: one case, its action history and the PEND decision's explanation;
- ``POST /api/cases/{request_id}/actions``: ``{reviewer_id, action, expected_version, approved_amount_paise?}``.
  200 if the action applied, **409** if another action got there first (the body names the winner), 404 if
  there is no such case. A retried request (same reviewer, version and action) returns the first result;
- ``GET /``: a small HTML page over the same endpoints (synthetic data only).

Applied reviewer actions reach the decision service through the ``reviewer.actions`` relay, which this app runs
in a background thread (``relay=False`` turns it off for tests that drive it themselves).
"""

from __future__ import annotations

import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.review import relay as relay_mod
from pulse.review import store

PAGE = Path(__file__).with_name("page.html")


class ActionIn(BaseModel):
    reviewer_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    action: Literal["APPROVE", "REJECT", "ESCALATE"]
    expected_version: int = Field(ge=0)
    approved_amount_paise: int | None = Field(default=None, ge=0)


def _jsonable(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in row.items():
        out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    return out


def create_app(dsn: str | None = None, *, relay: bool = True, pool_size: int = 8) -> FastAPI:
    cfg = profile()
    conn_str = dsn or cfg["postgres"]["pulse_dsn"]
    serde = AvroSerde(RegistryClient(cfg["registry"]["url"]), "reviewer.actions", load_schema("reviewer.actions"))
    pool = ConnectionPool(conn_str, min_size=1, max_size=pool_size, kwargs={"autocommit": True}, open=False)
    stop = threading.Event()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        pool.open(wait=True)
        worker = None
        if relay:
            worker = threading.Thread(target=relay_mod.run, args=(conn_str,), kwargs={"stop": stop},
                                      name="reviewer-actions-relay", daemon=True)  # fmt: skip
            worker.start()
        try:
            yield
        finally:
            stop.set()
            if worker is not None:
                worker.join(timeout=10)
            pool.close()

    app = FastAPI(title="PULSE review queue (synthetic data)", lifespan=lifespan)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/cases")
    def cases(status: Literal["OPEN", "SUPERVISOR", "DECIDED"] | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with pool.connection() as conn:
            return [_jsonable(r) for r in store.queue(conn, status, min(max(limit, 1), 500))]

    @app.get("/api/cases/{request_id}")
    def one(request_id: str) -> dict[str, Any]:
        with pool.connection() as conn:
            c = store.case(conn, request_id)
            if c is None:
                raise HTTPException(status_code=404, detail="no such case")
            with conn.cursor(row_factory=dict_row) as cur:
                actions = cur.execute(
                    "SELECT action_id, source, actor, action, expected_version, result, detail, created_at,"
                    " published_at FROM review_actions WHERE request_id = %s ORDER BY created_at, action_id",
                    (request_id,),
                ).fetchall()
                pend = cur.execute(
                    "SELECT explanation FROM decisions WHERE request_id = %s AND decision_version = 0",
                    (request_id,),
                ).fetchone()
        return {"case": _jsonable(c), "actions": [_jsonable(a) for a in actions],
                "explanation": pend["explanation"] if pend else None}  # fmt: skip

    @app.post("/api/cases/{request_id}/actions")
    def act(request_id: str, body: ActionIn) -> JSONResponse:
        now = int(time.time() * 1000)
        try:
            with pool.connection() as conn:
                res = store.apply_reviewer_action(
                    conn, request_id=request_id, reviewer_id=body.reviewer_id, action=body.action,
                    expected_version=body.expected_version, approved_amount_paise=body.approved_amount_paise,
                    now_ms=now, encode=serde.serialize,
                )  # fmt: skip
        except psycopg.Error as e:
            raise HTTPException(status_code=503, detail=f"store unavailable: {type(e).__name__}") from e
        if isinstance(res, store.NotFound):
            raise HTTPException(status_code=404, detail="no such case")
        if isinstance(res, store.Conflict):
            return JSONResponse(status_code=409, content={
                "error": "conflict", "action_id": res.action_id, "current_version": res.current_version,
                "status": res.status, "decided_by": res.decided_by, "actor": res.actor,
                "final_action": res.final_action,
            })  # fmt: skip
        return JSONResponse(status_code=200, content={"action_id": res.action_id, "version": res.version,
                                                      "status": res.status, "replayed": res.replayed})  # fmt: skip

    @app.get("/api/explain/{request_id}")
    def explain(request_id: str, hops: bool = True) -> dict[str, Any]:
        """B7: the full explanation of a decision (``pulse explain`` prints the same record)."""
        from pulse.explain.explain import explain as build  # noqa: PLC0415 (loads the model store lazily)

        out = build(request_id, dsn=conn_str, with_hops=hops)
        if out is None:
            raise HTTPException(status_code=404, detail="no decision for this request")
        return out

    @app.get("/", response_class=HTMLResponse)
    def page() -> str:
        return PAGE.read_text()

    app.state.pool = pool
    return app
