"""Health and readiness endpoints."""

from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from api.dependencies import get_redis
from db.connection import get_session
from sqlalchemy.ext.asyncio import AsyncSession

router = APIRouter(tags=["health"])


@router.get("/health", status_code=200)
async def health() -> dict:
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}


@router.get("/readyz", status_code=200)
async def readyz(request: Request, db: AsyncSession = Depends(get_session)) -> JSONResponse:
    db_ok = redis_ok = True
    try:
        await db.execute(text("SELECT 1"))
    except Exception:
        db_ok = False
    try:
        redis = get_redis(request)
        if redis is not None:
            await redis.ping()
        else:
            redis_ok = False
    except Exception:
        redis_ok = False

    body = {"db": "ok" if db_ok else "down", "redis": "ok" if redis_ok else "down"}
    return JSONResponse(content=body, status_code=200 if db_ok and redis_ok else 503)
