"""遥测册、隔离廊、链路窗、现行基线与齐套看板。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from pulsegrid.http.deps import get_principal
from pulsegrid.pipeline.suite import decorate
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


@router.get("/telemetry")
def telemetry(
    request: Request,
    bay: str = "",
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_telemetry(limit=limit, bay=bay.strip())}


@router.get("/current")
def current_telemetry(
    request: Request,
    principal: Principal = Depends(get_principal),
) -> dict:
    """每个 (公共地址, IOA) 一条现行正式值 —— 调度屏实时基线。"""
    del principal
    return {"rows": request.app.state.store.list_current_telemetry()}


@router.get("/quarantine")
def quarantine(
    request: Request,
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_quarantine(limit=limit)}


@router.get("/link-board")
def link_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    return {"rows": request.app.state.store.list_link_board()}


@router.get("/suite-board")
def suite_board(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    principal: Principal = Depends(get_principal),
) -> dict:
    """齐套看板：批次账实计数 + 唯一裁定；迟到拒覆批次不得标成功。"""
    del principal
    rows = [decorate(row) for row in request.app.state.store.list_batch_suite(limit=limit)]
    latest = rows[0] if rows else None
    return {"rows": rows, "latest": latest}
