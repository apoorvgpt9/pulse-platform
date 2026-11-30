"""The explain API (B7): ``GET /api/explain/{request_id}``, mounted on the operations API (``pulse review serve``)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException


def router(dsn: str) -> APIRouter:
    r = APIRouter()

    @r.get("/api/explain/{request_id}")
    def explain(request_id: str, hops: bool = True) -> dict[str, Any]:
        """The full explanation of a decision (``pulse explain`` prints the same record)."""
        from pulse.explain.explain import explain as build  # noqa: PLC0415 (loads the model store lazily)

        out = build(request_id, dsn=dsn, with_hops=hops)
        if out is None:
            raise HTTPException(status_code=404, detail="no decision for this request")
        return out

    return r
