"""Unified FastAPI host wiring api.py, auth.py (single-owner JWT), and rate_limiter.py (Redis)."""

from __future__ import annotations

import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict

from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.engine import make_url

BASE_DIR = Path(__file__).resolve().parent


def _ensure_backend_path() -> None:
    """Allow importing sibling Backend modules regardless of working directory."""
    for candidate in (BASE_DIR, BASE_DIR / "Backend", BASE_DIR / "backend"):
        if candidate.is_dir() and str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))


_ensure_backend_path()

import api as video_api  # type: ignore[import-not-found]
import auth as auth_module  # type: ignore[import-not-found]
import rate_limiter as rate_limiter_module  # type: ignore[import-not-found]


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Initialize PostgreSQL (api + auth) and Redis (rate_limiter), and clean up on shutdown."""
    video_api.init_db()
    auth_module.init_auth_db()
    if rate_limiter_module.default_limiter.enabled:
        try:
            rate_limiter_module.get_redis_client().ping()
        except (RedisError, OSError):
            if not rate_limiter_module.default_limiter.fail_open:
                raise
    try:
        yield
    finally:
        video_api.dispose_database()
        auth_module.dispose_database()
        rate_limiter_module.close_redis()


app = FastAPI(
    title="StreamFlow Unified API",
    version="2.0.0",
    lifespan=lifespan,
)

video_api.register_exception_handlers(app)

# LIFO middleware order: CORS (outer) -> Redis RateLimitMiddleware -> RequestTimeoutMiddleware (inner)
app.add_middleware(video_api.RequestTimeoutMiddleware)
app.add_middleware(
    rate_limiter_module.RateLimitMiddleware,
    limiter=rate_limiter_module.default_limiter,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=video_api.CORS_ALLOW_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=video_api.CORS_EXPOSED_HEADERS,
)


@app.get("/", tags=["host"])
def root() -> Dict[str, Any]:
    """Host status and wired subsystem routes."""
    return {
        "service": "StreamFlow Host",
        "mounted_api": video_api.app.title,
        "auth": "jwt-single-owner",
        "rate_limiter": "redis",
        "endpoints": {
            "home_list": "/api/videos",
            "upload_post": "/api/videos",
            "watch_detail": "/api/videos/{video_id}",
            "video_stream": "/api/videos/{video_id}/stream",
            "profile": "/api/profile",
            "auth_register": "/auth/register",
            "auth_login": "/auth/login",
            "auth_me": "/auth/me",
            "rate_limits": "/rate-limit/limits",
            "docs": "/docs",
            "health": "/health",
        },
    }


@app.get("/health", tags=["host"], operation_id="unified_health_check")
def health_check() -> Dict[str, str]:
    """Check PostgreSQL (video API + auth) and Redis (rate limiter) health."""
    with video_api.get_db() as db:
        db.execute(text("SELECT 1")).scalar_one()
    with auth_module.get_db() as auth_db:
        auth_db.execute(text("SELECT 1")).scalar_one()

    redis_status = "disabled"
    if rate_limiter_module.default_limiter.enabled:
        try:
            pong = rate_limiter_module.get_redis_client().ping()
            redis_status = "ok" if pong else "error"
        except (RedisError, OSError) as exc:
            if not rate_limiter_module.default_limiter.fail_open:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Redis rate limiter backend is unavailable.",
                ) from exc
            redis_status = "unavailable (fail-open)"

    db_name = make_url(video_api._normalize_database_url(video_api.DATABASE_URL)).database or "streamflow"
    return {
        "status": "ok",
        "database": db_name,
        "dialect": "postgresql",
        "redis": redis_status,
        "auth": "jwt-single-owner",
    }


@app.put(
    "/rate-limit/limits/{task}",
    tags=["rate-limit"],
    dependencies=[Depends(auth_module.require_owner)],
)
def owner_configure_task_limit(
    task: str, payload: rate_limiter_module.UpdateTaskLimitRequest
) -> Dict[str, Any]:
    """Allow only the single owner to update runtime rate-limit thresholds."""
    return rate_limiter_module.configure_task_limit_endpoint(task, payload)


app.include_router(auth_module.router)
app.include_router(auth_module.api_auth_router)
app.include_router(rate_limiter_module.router)
app.include_router(video_api.router)


def main() -> None:
    import uvicorn

    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(
        "main:app",
        host=host,
        port=port,
        reload=True,
        timeout_keep_alive=video_api.UVICORN_KEEP_ALIVE_TIMEOUT,
        timeout_graceful_shutdown=video_api.UVICORN_GRACEFUL_SHUTDOWN_TIMEOUT,
    )


if __name__ == "__main__":
    main()
