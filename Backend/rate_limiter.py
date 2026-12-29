"""Redis-backed rate limiter with fixed-window login and sliding-window per-task limits.

Supports:
- Fixed-window limiting (``algorithm="fixed_window"``) for ``auth_login`` (5 req / 60s).
- Sliding-window limiting (``algorithm="sliding_window"``) for all remaining tasks:
  * 1-minute (60s) windows for comments, votes/engagement, auth register/decode,
    reads, streaming, profile updates, and deletes.
  * 1-hour (3600s) window for video uploads (``POST /api/videos`` -> 10 req / 3600s)
    to prevent disk-fill abuse.
- Configurable via Python or ``RATE_LIMIT_<TASK>_MAX`` / ``_WINDOW`` / ``_ALGORITHM``
  environment variables.
- Atomic Redis Lua scripts for both fixed-window and sliding-window enforcement.
"""

from __future__ import annotations

import math
import os
import re
import threading
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Callable, Dict, Literal, Optional, Tuple

import redis
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from redis.exceptions import RedisError
from starlette.middleware.base import BaseHTTPMiddleware

# ---------- Configuration ----------

DEFAULT_REDIS_URL = "redis://localhost:6379/0"
DEFAULT_KEY_PREFIX = "streamflow:rl"

REDIS_URL = os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)
KEY_PREFIX = os.environ.get("RATE_LIMIT_PREFIX", DEFAULT_KEY_PREFIX)
REDIS_CONNECT_TIMEOUT = max(0.1, float(os.environ.get("REDIS_CONNECT_TIMEOUT", "1.5")))
REDIS_SOCKET_TIMEOUT = max(0.1, float(os.environ.get("REDIS_SOCKET_TIMEOUT", "1.5")))
RATE_LIMIT_ENABLED = os.environ.get("RATE_LIMIT_ENABLED", "true").strip().lower() not in {
    "0",
    "false",
    "no",
    "off",
}
# Fail-open by default: if Redis is unavailable, accept every request instead of failing closed.
RATE_LIMIT_FAIL_OPEN = os.environ.get("RATE_LIMIT_FAIL_OPEN", "true").strip().lower() not in {
    "0",
    "false",
    "no",
    "off",
}

EXEMPT_PATHS = {"/health", "/docs", "/redoc", "/openapi.json"}


@dataclass(frozen=True)
class RateLimitRule:
    """Rate limit configuration for a specific task."""

    task: str
    max_requests: int
    window_seconds: int
    algorithm: Literal["fixed_window", "sliding_window"] = "sliding_window"
    scope: Literal["client_or_ip", "ip"] = "client_or_ip"
    description: str = ""

    def __post_init__(self) -> None:
        if self.max_requests < 0:
            raise ValueError("max_requests must be >= 0")
        if self.window_seconds <= 0:
            raise ValueError("window_seconds must be > 0")


# Per-task default limits (tuned for each endpoint's cost & abuse profile)
BASE_TASK_LIMITS: Dict[str, RateLimitRule] = {
    "auth_login": RateLimitRule(
        task="auth_login",
        max_requests=5,
        window_seconds=60,
        algorithm="fixed_window",
        scope="ip",
        description="Login attempts per IP (5 req / 60s fixed window)",
    ),
    "auth_register": RateLimitRule(
        task="auth_register",
        max_requests=5,
        window_seconds=60,
        algorithm="sliding_window",
        scope="ip",
        description="Account registration attempts per IP (5 req / 60s sliding window)",
    ),
    "auth_decode": RateLimitRule(
        task="auth_decode",
        max_requests=30,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="JWT verification/access checks (30 req / 60s sliding window)",
    ),
    "video_upload": RateLimitRule(
        task="video_upload",
        max_requests=10,
        window_seconds=3600,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Multipart video uploads (10 uploads / 3600s 1-hour sliding window)",
    ),
    "video_upload_chunk": RateLimitRule(
        task="video_upload_chunk",
        max_requests=1000,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Chunked upload segments for multi-GB files (1000 chunks / 60s sliding window)",
    ),
    "video_stream": RateLimitRule(
        task="video_stream",
        max_requests=300,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="HTTP 206 byte-range media streaming (300 req / 60s sliding window)",
    ),
    "video_read": RateLimitRule(
        task="video_read",
        max_requests=120,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Feed, watch, thumbnail, and profile reads (120 req / 60s sliding window)",
    ),
    "comment_create": RateLimitRule(
        task="comment_create",
        max_requests=20,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Posting comments (20 req / 60s sliding window)",
    ),
    "engagement_write": RateLimitRule(
        task="engagement_write",
        max_requests=40,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Likes, votes, subscriptions, and Watch Later saves (40 req / 60s sliding window)",
    ),
    "profile_write": RateLimitRule(
        task="profile_write",
        max_requests=15,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Profile updates and resets (15 req / 60s sliding window)",
    ),
    "delete_action": RateLimitRule(
        task="delete_action",
        max_requests=15,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Deleting videos, comments, or user accounts (15 req / 60s sliding window)",
    ),
    "default": RateLimitRule(
        task="default",
        max_requests=60,
        window_seconds=60,
        algorithm="sliding_window",
        scope="client_or_ip",
        description="Fallback rate limit (60 req / 60s sliding window)",
    ),
}


def load_task_limits_from_env(
    base_rules: Optional[Dict[str, RateLimitRule]] = None,
) -> Dict[str, RateLimitRule]:
    """Load per-task limits and apply RATE_LIMIT_<TASK>_MAX / _WINDOW / _ALGORITHM overrides."""
    source = base_rules or BASE_TASK_LIMITS
    resolved: Dict[str, RateLimitRule] = {}
    for task_name, rule in source.items():
        env_prefix = f"RATE_LIMIT_{task_name.upper()}"
        max_env = os.environ.get(f"{env_prefix}_MAX")
        win_env = os.environ.get(f"{env_prefix}_WINDOW")
        algo_env = os.environ.get(f"{env_prefix}_ALGORITHM")
        max_reqs = int(max_env) if max_env is not None else rule.max_requests
        window_sec = int(win_env) if win_env is not None else rule.window_seconds
        algo = (
            algo_env.strip().lower()
            if algo_env is not None and algo_env.strip().lower() in {"fixed_window", "sliding_window"}
            else rule.algorithm
        )
        resolved[task_name] = RateLimitRule(
            task=task_name,
            max_requests=max_reqs,
            window_seconds=window_sec,
            algorithm=algo,  # type: ignore[arg-type]
            scope=rule.scope,
            description=rule.description,
        )
    return resolved


TASK_LIMITS: Dict[str, RateLimitRule] = load_task_limits_from_env()


# ---------- Atomic Redis Lua Scripts (Fixed Window & Sliding Window) ----------

FIXED_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

local bucket_end_ms = (math.floor(now_ms / window_ms) + 1) * window_ms
local reset_ms = math.max(1, bucket_end_ms - now_ms)

local current = tonumber(redis.call("GET", key) or "0")
if current >= limit then
    return {0, current, 0, reset_ms, reset_ms}
end

local new_count = redis.call("INCR", key)
if new_count == 1 or redis.call("PTTL", key) < 0 then
    redis.call("PEXPIRE", key, reset_ms)
end
local remaining = math.max(0, limit - new_count)
return {1, new_count, remaining, 0, reset_ms}
"""

SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

local cutoff = now_ms - window_ms
redis.call("ZREMRANGEBYSCORE", key, "-inf", cutoff)

local current = redis.call("ZCARD", key)
if current >= limit then
    local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
    local retry_ms = window_ms
    if #oldest >= 2 then
        local oldest_score = tonumber(oldest[2])
        retry_ms = math.max(1, (oldest_score + window_ms) - now_ms)
    end
    local ttl_ms = redis.call("PTTL", key)
    if ttl_ms < 0 then
        ttl_ms = retry_ms
    end
    return {0, current, 0, retry_ms, ttl_ms}
end

redis.call("ZADD", key, now_ms, member)
redis.call("PEXPIRE", key, window_ms)

local new_count = current + 1
local remaining = math.max(0, limit - new_count)
local oldest_after = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
local reset_ms = window_ms
if #oldest_after >= 2 then
    reset_ms = math.max(1, (tonumber(oldest_after[2]) + window_ms) - now_ms)
end
return {1, new_count, remaining, 0, reset_ms}
"""


# ---------- Redis Client Lifecycle ----------

_redis_lock = threading.Lock()
_redis_client: Optional[redis.Redis] = None
_active_redis_url: Optional[str] = None


def configure_redis(
    redis_url: Optional[str] = None,
    key_prefix: Optional[str] = None,
) -> redis.Redis:
    """Configure or reconfigure the shared Redis client."""
    global REDIS_URL, KEY_PREFIX, _redis_client, _active_redis_url

    target_url = (redis_url or REDIS_URL).strip()
    with _redis_lock:
        if _redis_client is not None:
            _redis_client.close()
        REDIS_URL = target_url
        if key_prefix is not None:
            KEY_PREFIX = key_prefix.strip(":")
        _active_redis_url = target_url
        _redis_client = redis.Redis.from_url(
            target_url,
            decode_responses=True,
            socket_connect_timeout=REDIS_CONNECT_TIMEOUT,
            socket_timeout=REDIS_SOCKET_TIMEOUT,
        )
        return _redis_client


def close_redis() -> None:
    """Close the active Redis connection pool."""
    global _redis_client, _active_redis_url

    with _redis_lock:
        if _redis_client is not None:
            _redis_client.close()
        _redis_client = None
        _active_redis_url = None


def get_redis_client() -> redis.Redis:
    """Return the active Redis client, rebuilding it if REDIS_URL changed."""
    global _redis_client, _active_redis_url

    target_url = REDIS_URL.strip()
    with _redis_lock:
        if _redis_client is None or _active_redis_url != target_url:
            if _redis_client is not None:
                _redis_client.close()
            _active_redis_url = target_url
            _redis_client = redis.Redis.from_url(
                target_url,
                decode_responses=True,
                socket_connect_timeout=REDIS_CONNECT_TIMEOUT,
                socket_timeout=REDIS_SOCKET_TIMEOUT,
            )
        return _redis_client


# ---------- Core Limiter Class & Result ----------


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    task: str
    identifier: str
    algorithm: Literal["fixed_window", "sliding_window"]
    limit: int
    window_seconds: int
    current_count: int
    remaining: int
    retry_after_seconds: int
    reset_after_seconds: int

    def to_headers(self) -> Dict[str, str]:
        headers = {
            "X-RateLimit-Task": self.task,
            "X-RateLimit-Algorithm": self.algorithm,
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(self.remaining),
            "X-RateLimit-Reset": str(self.reset_after_seconds),
        }
        if not self.allowed:
            headers["Retry-After"] = str(max(1, self.retry_after_seconds))
        return headers


class RedisRateLimiter:
    """Per-task Redis rate limiter supporting fixed-window and sliding-window rules."""

    def __init__(
        self,
        redis_client: Optional[redis.Redis] = None,
        rules: Optional[Dict[str, RateLimitRule]] = None,
        key_prefix: Optional[str] = None,
        enabled: Optional[bool] = None,
        fail_open: Optional[bool] = None,
    ) -> None:
        self._explicit_client = redis_client
        self.rules: Dict[str, RateLimitRule] = dict(rules or TASK_LIMITS)
        self.key_prefix = (key_prefix or KEY_PREFIX).strip(":")
        self.enabled = RATE_LIMIT_ENABLED if enabled is None else enabled
        self.fail_open = RATE_LIMIT_FAIL_OPEN if fail_open is None else fail_open

    @property
    def client(self) -> redis.Redis:
        return self._explicit_client if self._explicit_client is not None else get_redis_client()

    def get_rule(self, task: str) -> RateLimitRule:
        return self.rules.get(task) or self.rules.get("default") or BASE_TASK_LIMITS["default"]

    def set_rule(
        self,
        task: str,
        max_requests: int,
        window_seconds: int,
        algorithm: Literal["fixed_window", "sliding_window"] = "sliding_window",
        scope: Literal["client_or_ip", "ip"] = "client_or_ip",
        description: str = "",
    ) -> RateLimitRule:
        rule = RateLimitRule(
            task=task,
            max_requests=max_requests,
            window_seconds=window_seconds,
            algorithm=algorithm,
            scope=scope,
            description=description,
        )
        self.rules[task] = rule
        return rule

    def _make_key(
        self,
        task: str,
        identifier: str,
        *,
        algorithm: Literal["fixed_window", "sliding_window"] = "sliding_window",
        now_ms: Optional[int] = None,
        window_ms: Optional[int] = None,
    ) -> str:
        safe_id = identifier.strip() or "anonymous"
        base = f"{self.key_prefix}:{task}:{safe_id}"
        if algorithm == "fixed_window":
            assert now_ms is not None and window_ms is not None
            bucket = now_ms // window_ms
            return f"{base}:fw:{bucket}"
        return base

    def _run_lua(
        self,
        client: redis.Redis,
        rule: RateLimitRule,
        key: str,
        now_ms: int,
        window_ms: int,
    ):
        if rule.algorithm == "fixed_window":
            script = client.register_script(FIXED_WINDOW_LUA)
            return script(keys=[key], args=[now_ms, window_ms, rule.max_requests])
        script = client.register_script(SLIDING_WINDOW_LUA)
        member = f"{now_ms}:{uuid.uuid4().hex}"
        return script(keys=[key], args=[now_ms, window_ms, rule.max_requests, member])

    def check(
        self,
        task: str,
        identifier: str,
        *,
        now_ms: Optional[int] = None,
    ) -> RateLimitResult:
        """Consume 1 unit for ``task`` and ``identifier`` if under limit."""
        rule = self.get_rule(task)
        if not self.enabled:
            return RateLimitResult(
                allowed=True,
                task=rule.task,
                identifier=identifier,
                algorithm=rule.algorithm,
                limit=rule.max_requests,
                window_seconds=rule.window_seconds,
                current_count=0,
                remaining=rule.max_requests,
                retry_after_seconds=0,
                reset_after_seconds=rule.window_seconds,
            )

        ts_ms = int(time.time() * 1000) if now_ms is None else now_ms
        window_ms = rule.window_seconds * 1000
        key = self._make_key(
            rule.task,
            identifier,
            algorithm=rule.algorithm,
            now_ms=ts_ms,
            window_ms=window_ms,
        )

        try:
            allowed_int, current_count, remaining, retry_ms, reset_ms = self._run_lua(
                self.client, rule, key, ts_ms, window_ms
            )
        except (RedisError, OSError) as exc:
            if self.fail_open:
                return RateLimitResult(
                    allowed=True,
                    task=rule.task,
                    identifier=identifier,
                    algorithm=rule.algorithm,
                    limit=rule.max_requests,
                    window_seconds=rule.window_seconds,
                    current_count=0,
                    remaining=rule.max_requests,
                    retry_after_seconds=0,
                    reset_after_seconds=rule.window_seconds,
                )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Rate limiter Redis backend is unavailable.",
            ) from exc

        retry_sec = math.ceil(int(retry_ms) / 1000) if int(retry_ms) > 0 else 0
        reset_sec = max(1, math.ceil(int(reset_ms) / 1000)) if int(reset_ms) > 0 else rule.window_seconds

        return RateLimitResult(
            allowed=bool(int(allowed_int)),
            task=rule.task,
            identifier=identifier,
            algorithm=rule.algorithm,
            limit=rule.max_requests,
            window_seconds=rule.window_seconds,
            current_count=int(current_count),
            remaining=int(remaining),
            retry_after_seconds=retry_sec,
            reset_after_seconds=reset_sec,
        )

    def enforce(
        self,
        task: str,
        identifier: str,
        *,
        now_ms: Optional[int] = None,
    ) -> RateLimitResult:
        """Check rate limit and raise HTTP 429 Too Many Requests when exceeded."""
        result = self.check(task, identifier, now_ms=now_ms)
        if not result.allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=(
                    f"Rate limit exceeded for task '{result.task}' "
                    f"({result.limit} requests per {result.window_seconds}s)."
                ),
                headers=result.to_headers(),
            )
        return result

    def reset(self, task: Optional[str] = None, identifier: Optional[str] = None) -> int:
        """Delete rate-limit keys in Redis for a task/identifier or entire prefix."""
        if task is not None and identifier is not None:
            base = self._make_key(task, identifier, algorithm="sliding_window")
            deleted = int(self.client.delete(base))
            pattern = f"{base}:fw:*"
        elif task is not None:
            deleted = 0
            pattern = f"{self.key_prefix}:{task}:*"
        else:
            deleted = 0
            pattern = f"{self.key_prefix}:*"

        batch: list[str] = []
        for key in self.client.scan_iter(match=pattern, count=200):
            batch.append(key)
            if len(batch) >= 200:
                deleted += int(self.client.delete(*batch))
                batch.clear()
        if batch:
            deleted += int(self.client.delete(*batch))
        return deleted


default_limiter = RedisRateLimiter()


def set_task_limit(
    task: str,
    max_requests: int,
    window_seconds: int,
    algorithm: Literal["fixed_window", "sliding_window"] = "sliding_window",
    scope: Literal["client_or_ip", "ip"] = "client_or_ip",
    description: str = "",
) -> RateLimitRule:
    """Update or register a specific task's rate limit on the default limiter."""
    TASK_LIMITS[task] = default_limiter.set_rule(
        task=task,
        max_requests=max_requests,
        window_seconds=window_seconds,
        algorithm=algorithm,
        scope=scope,
        description=description,
    )
    return TASK_LIMITS[task]


# ---------- Request Task & Identifier Resolution ----------

_STREAM_PATH_RE = re.compile(r"^/api/videos/[^/]+/stream/?$")
_AUDIO_TRACK_PATH_RE = re.compile(r"^/api/videos/[^/]+/audio-tracks/?$")
_UPLOAD_CHUNK_PATH_RE = re.compile(r"^/api/uploads/[^/]+/chunks/\d+/?$")
_UPLOAD_COMPLETE_PATH_RE = re.compile(r"^/api/uploads/[^/]+/complete/?$")
_COMMENT_PATH_RE = re.compile(r"^/api/videos/[^/]+/comments/?$")
_ENGAGEMENT_PATH_RE = re.compile(
    r"^(/api/videos/[^/]+/(vote|save)|/api/subscriptions)/?$"
)
_PROFILE_PATH_RE = re.compile(r"^/api/profile/?$")


def resolve_task_for_request(method: str, path: str) -> str:
    """Map an HTTP method + path to its corresponding rate-limit task name."""
    verb = method.upper()
    clean_path = path.rstrip("/") or "/"

    if verb == "POST" and clean_path == "/auth/login":
        return "auth_login"
    if verb == "POST" and clean_path == "/auth/register":
        return "auth_register"
    if verb == "POST" and clean_path in {"/auth/decode", "/auth/check-access"}:
        return "auth_decode"
    if verb == "POST" and clean_path in {"/api/videos", "/api/uploads/init"}:
        return "video_upload"
    if verb in {"PUT", "POST"} and _UPLOAD_CHUNK_PATH_RE.match(clean_path):
        return "video_upload_chunk"
    if verb == "POST" and _UPLOAD_COMPLETE_PATH_RE.match(clean_path):
        return "engagement_write"
    if verb in {"GET", "HEAD"} and _STREAM_PATH_RE.match(clean_path):
        return "video_stream"
    if verb == "POST" and _AUDIO_TRACK_PATH_RE.match(clean_path):
        return "profile_write"
    if verb == "POST" and _COMMENT_PATH_RE.match(clean_path):
        return "comment_create"
    if verb == "POST" and _ENGAGEMENT_PATH_RE.match(clean_path):
        return "engagement_write"
    if verb in {"POST", "PUT", "PATCH", "DELETE"} and clean_path in {
        "/auth/me/avatar",
        "/api/auth/me/avatar",
    }:
        return "profile_write"
    if verb in {"PUT", "PATCH", "DELETE"} and _PROFILE_PATH_RE.match(clean_path):
        return "profile_write"
    if verb == "DELETE":
        return "delete_action"
    if verb in {"GET", "HEAD"} and (clean_path.startswith("/api/") or clean_path.startswith("/auth/")):
        return "video_read"
    return "default"


def extract_client_identifier(
    request: Request, scope: Literal["client_or_ip", "ip"] = "client_or_ip"
) -> str:
    """Determine the rate-limit bucket key for a FastAPI Request."""
    if scope == "client_or_ip":
        client_id = (request.headers.get("x-client-id") or "").strip()
        if client_id:
            return f"client:{client_id[:128]}"

    forwarded = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    if forwarded:
        return f"ip:{forwarded}"

    host = request.client.host if request.client else "unknown"
    return f"ip:{host}"


# ---------- FastAPI Dependency & Middleware ----------


def rate_limit(
    task: str,
    *,
    limiter: Optional[RedisRateLimiter] = None,
    identifier_fn: Optional[Callable[[Request], str]] = None,
) -> Callable[..., RateLimitResult]:
    """FastAPI dependency factory enforcing a specific task's Redis rate limit."""
    active_limiter = limiter or default_limiter

    def _dependency(request: Request, response: Response) -> RateLimitResult:
        rule = active_limiter.get_rule(task)
        identifier = (
            identifier_fn(request)
            if identifier_fn is not None
            else extract_client_identifier(request, scope=rule.scope)
        )
        result = active_limiter.enforce(task, identifier)
        for header_name, header_val in result.to_headers().items():
            response.headers[header_name] = header_val
        return result

    return _dependency


class RateLimitMiddleware(BaseHTTPMiddleware):
    """ASGI middleware automatically applying per-task Redis rate limits."""

    def __init__(
        self,
        app: Any,
        limiter: Optional[RedisRateLimiter] = None,
        task_resolver: Callable[[str, str], str] = resolve_task_for_request,
    ) -> None:
        super().__init__(app)
        self.limiter = limiter or default_limiter
        self.task_resolver = task_resolver

    async def dispatch(self, request: Request, call_next: Callable[[Request], Any]):
        if request.method.upper() == "OPTIONS" or request.url.path in EXEMPT_PATHS:
            return await call_next(request)

        task = self.task_resolver(request.method, request.url.path)
        rule = self.limiter.get_rule(task)
        identifier = extract_client_identifier(request, scope=rule.scope)

        try:
            result = self.limiter.check(task, identifier)
        except (RedisError, OSError):
            if self.limiter.fail_open:
                return await call_next(request)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"detail": "Rate limiter Redis backend is unavailable."},
            )
        except HTTPException as exc:
            if self.limiter.fail_open:
                return await call_next(request)
            return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

        if not result.allowed:
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": (
                        f"Rate limit exceeded for task '{result.task}' "
                        f"({result.limit} requests per {result.window_seconds}s)."
                    ),
                    "task": result.task,
                    "algorithm": result.algorithm,
                    "limit": result.limit,
                    "windowSeconds": result.window_seconds,
                    "retryAfter": result.retry_after_seconds,
                },
                headers=result.to_headers(),
            )

        response = await call_next(request)
        if "x-ratelimit-task" not in response.headers:
            for header_name, header_val in result.to_headers().items():
                response.headers[header_name] = header_val
        return response


# ---------- Optional Router & Standalone FastAPI App ----------


class LimitCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task: str = Field(default="default", min_length=1, max_length=64)
    identifier: Optional[str] = None


class UpdateTaskLimitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    maxRequests: int = Field(ge=0)
    windowSeconds: int = Field(gt=0)
    algorithm: Literal["fixed_window", "sliding_window"] = "sliding_window"
    scope: Literal["client_or_ip", "ip"] = "client_or_ip"
    description: str = ""


router = APIRouter(prefix="/rate-limit", tags=["rate-limit"])


@router.get("/limits")
def list_task_limits() -> Dict[str, Dict[str, Any]]:
    """Inspect all configured per-task limits."""
    return {
        name: {
            "task": rule.task,
            "maxRequests": rule.max_requests,
            "windowSeconds": rule.window_seconds,
            "algorithm": rule.algorithm,
            "scope": rule.scope,
            "description": rule.description,
        }
        for name, rule in default_limiter.rules.items()
    }


@router.put("/limits/{task}")
def configure_task_limit_endpoint(
    task: str, payload: UpdateTaskLimitRequest
) -> Dict[str, Any]:
    """Update a specific task's request threshold and window at runtime."""
    rule = set_task_limit(
        task=task,
        max_requests=payload.maxRequests,
        window_seconds=payload.windowSeconds,
        algorithm=payload.algorithm,
        scope=payload.scope,
        description=payload.description,
    )
    return {
        "task": rule.task,
        "maxRequests": rule.max_requests,
        "windowSeconds": rule.window_seconds,
        "algorithm": rule.algorithm,
        "scope": rule.scope,
        "description": rule.description,
    }


@router.post("/check")
def check_task_limit_endpoint(
    payload: LimitCheckRequest, request: Request, response: Response
) -> Dict[str, Any]:
    """Check and consume 1 request for a task using Redis."""
    rule = default_limiter.get_rule(payload.task)
    identifier = (
        payload.identifier.strip()
        if payload.identifier and payload.identifier.strip()
        else extract_client_identifier(request, scope=rule.scope)
    )
    result = default_limiter.enforce(payload.task, identifier)
    for header_name, header_val in result.to_headers().items():
        response.headers[header_name] = header_val
    return {
        "allowed": result.allowed,
        "task": result.task,
        "identifier": result.identifier,
        "algorithm": result.algorithm,
        "limit": result.limit,
        "windowSeconds": result.window_seconds,
        "currentCount": result.current_count,
        "remaining": result.remaining,
        "resetAfterSeconds": result.reset_after_seconds,
    }


@asynccontextmanager
async def lifespan(_: FastAPI):
    if default_limiter.enabled:
        try:
            get_redis_client().ping()
        except (RedisError, OSError):
            if not default_limiter.fail_open:
                raise
    try:
        yield
    finally:
        close_redis()


app = FastAPI(title="StreamFlow Rate Limiter", version="1.0.0", lifespan=lifespan)
app.include_router(router)


@app.get("/health")
def rate_limiter_health() -> Dict[str, str]:
    redis_state = "ok"
    if not default_limiter.enabled:
        redis_state = "disabled"
    else:
        try:
            pong = get_redis_client().ping()
            if not pong:
                raise HTTPException(status_code=503, detail="Redis ping failed")
        except (RedisError, OSError) as exc:
            if not default_limiter.fail_open:
                raise HTTPException(status_code=503, detail="Redis ping failed") from exc
            redis_state = "unavailable (fail-open)"
    return {
        "status": "ok",
        "service": "rate-limiter",
        "backend": "redis",
        "redis": redis_state,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("rate_limiter:app", host="0.0.0.0", port=8002, reload=True)
