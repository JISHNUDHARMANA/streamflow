"""Tests for Redis-backed per-task sliding-window rate limiting in Backend/rate_limiter.py."""

from __future__ import annotations

import os
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import redis
from fastapi import Depends, FastAPI, HTTPException
from fastapi.testclient import TestClient

_BACKEND_DIR = Path(__file__).resolve().parent.parent / "Backend"
if _BACKEND_DIR.is_dir() and str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

import rate_limiter

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL") or os.environ.get(
    "REDIS_URL", rate_limiter.DEFAULT_REDIS_URL
)


@contextmanager
def _isolated_limiter() -> Iterator[rate_limiter.RedisRateLimiter]:
    prefix = f"streamflow:test_rl:{uuid.uuid4().hex[:12]}"
    client = redis.Redis.from_url(TEST_REDIS_URL, decode_responses=True)
    limiter = rate_limiter.RedisRateLimiter(redis_client=client, key_prefix=prefix)
    try:
        yield limiter
    finally:
        try:
            limiter.reset()
        finally:
            client.close()


def test_per_task_limits_and_sliding_window() -> None:
    with _isolated_limiter() as limiter:
        # Align t0 to an exact 60s fixed-window boundary
        bucket_start = 1_700_000_040_000  # divisible by 60_000
        assert bucket_start % 60_000 == 0

        # 1) auth_login uses FIXED WINDOW (5 req / 60s)
        # Send 5 requests 55 seconds into the current minute bucket
        for idx in range(5):
            res = limiter.enforce("auth_login", "ip:10.0.0.1", now_ms=bucket_start + 55_000 + idx * 100)
            assert res.allowed is True
            assert res.algorithm == "fixed_window"
            assert res.limit == 5
            assert res.window_seconds == 60
            assert res.remaining == 4 - idx

        blocked = limiter.check("auth_login", "ip:10.0.0.1", now_ms=bucket_start + 58_000)
        assert blocked.allowed is False
        assert blocked.algorithm == "fixed_window"
        assert blocked.remaining == 0
        assert blocked.retry_after_seconds == 2

        try:
            limiter.enforce("auth_login", "ip:10.0.0.1", now_ms=bucket_start + 58_000)
            raise AssertionError("Expected HTTP 429 on 6th auth_login request")
        except HTTPException as exc:
            assert exc.status_code == 429
            assert "Retry-After" in (exc.headers or {})

        # Fixed window resets immediately at the next minute boundary (only 5s after first request)
        next_bucket = limiter.check("auth_login", "ip:10.0.0.1", now_ms=bucket_start + 60_000)
        assert next_bucket.allowed is True
        assert next_bucket.remaining == 4

        # Another IP stays independent
        assert limiter.check("auth_login", "ip:10.0.0.2", now_ms=bucket_start + 58_000).allowed is True

        # 2) video_upload uses SLIDING WINDOW (10 uploads / 3600s = 1 hour)
        t0 = bucket_start + 100_000
        for idx in range(10):
            up_res = limiter.enforce("video_upload", "client:u-upload", now_ms=t0 + idx * 100)
            assert up_res.allowed is True
            assert up_res.algorithm == "sliding_window"
            assert up_res.limit == 10
            assert up_res.window_seconds == 3600

        # Still blocked 30 minutes later (within the 1-hour sliding window)
        mid_block = limiter.check("video_upload", "client:u-upload", now_ms=t0 + 1_800_000)
        assert mid_block.allowed is False
        assert mid_block.retry_after_seconds > 1700

        # Allowed again after 1 hour (3600s) slides past the oldest upload
        recovered_upload = limiter.check("video_upload", "client:u-upload", now_ms=t0 + 3_600_001)
        assert recovered_upload.allowed is True

        # 3) comment_create & engagement_write use 60s SLIDING WINDOW
        c_rule = limiter.get_rule("comment_create")
        e_rule = limiter.get_rule("engagement_write")
        assert c_rule.algorithm == "sliding_window" and c_rule.window_seconds == 60
        assert e_rule.algorithm == "sliding_window" and e_rule.window_seconds == 60

        # Verify reset clears both fixed_window and sliding_window keys for an identifier
        assert limiter.reset("auth_login", "ip:10.0.0.1") >= 1
        assert limiter.check("auth_login", "ip:10.0.0.1", now_ms=bucket_start + 60_500).remaining == 4


def test_middleware_and_route_dependency() -> None:
    with _isolated_limiter() as limiter:
        demo_app = FastAPI()
        demo_app.add_middleware(rate_limiter.RateLimitMiddleware, limiter=limiter)

        @demo_app.get("/health")
        def health():
            return {"status": "ok"}

        @demo_app.post("/auth/login")
        def login():
            return {"ok": True}

        @demo_app.post("/api/videos")
        def upload():
            return {"uploaded": True}

        @demo_app.post(
            "/custom-comment",
            dependencies=[Depends(rate_limiter.rate_limit("comment_create", limiter=limiter))],
        )
        def custom_comment():
            return {"commented": True}

        # Override comment_create limit for this test to verify configurable thresholds
        limiter.set_rule("comment_create", max_requests=2, window_seconds=60)

        with TestClient(demo_app) as client:
            # auth_login is IP-scoped fixed_window: rotating X-Client-Id cannot bypass 5 req/min
            for idx in range(5):
                resp = client.post("/auth/login", headers={"X-Client-Id": f"spoof-{idx}"})
                assert resp.status_code == 200
                assert resp.headers["x-ratelimit-task"] == "auth_login"
                assert resp.headers["x-ratelimit-algorithm"] == "fixed_window"
                assert resp.headers["x-ratelimit-limit"] == "5"
                assert resp.headers["x-ratelimit-remaining"] == str(4 - idx)

            blocked_login = client.post("/auth/login", headers={"X-Client-Id": "spoof-99"})
            assert blocked_login.status_code == 429
            assert blocked_login.json()["task"] == "auth_login"
            assert blocked_login.json()["algorithm"] == "fixed_window"
            assert int(blocked_login.headers["retry-after"]) >= 1

            # /health is exempt even after limits are reached
            assert client.get("/health").status_code == 200

            # video_upload has its own 10-request/hour sliding-window budget
            for _ in range(10):
                up = client.post("/api/videos", headers={"X-Client-Id": "u1"})
                assert up.status_code == 200
                assert up.headers["x-ratelimit-algorithm"] == "sliding_window"
            assert client.post("/api/videos", headers={"X-Client-Id": "u1"}).status_code == 429

            # Direct Depends(rate_limit("comment_create")) enforces custom limit of 2
            assert client.post("/custom-comment", headers={"X-Client-Id": "u2"}).status_code == 200
            assert client.post("/custom-comment", headers={"X-Client-Id": "u2"}).status_code == 200
            blocked_comment = client.post("/custom-comment", headers={"X-Client-Id": "u2"})
            assert blocked_comment.status_code == 429
            assert blocked_comment.headers["x-ratelimit-task"] == "comment_create"


def test_standalone_rate_limiter_app_and_fail_modes() -> None:
    prefix = f"streamflow:test_rl_app:{uuid.uuid4().hex[:12]}"
    orig_url = rate_limiter.REDIS_URL
    orig_prefix = rate_limiter.KEY_PREFIX
    rate_limiter.configure_redis(TEST_REDIS_URL, key_prefix=prefix)
    rate_limiter.default_limiter.key_prefix = prefix

    try:
        with TestClient(rate_limiter.app) as client:
            health = client.get("/health")
            assert health.status_code == 200, health.text
            assert health.json()["backend"] == "redis"

            limits_resp = client.get("/rate-limit/limits")
            assert limits_resp.status_code == 200
            limits_json = limits_resp.json()
            assert limits_json["auth_login"]["maxRequests"] == 5
            assert limits_json["auth_login"]["windowSeconds"] == 60
            assert limits_json["auth_login"]["algorithm"] == "fixed_window"
            assert limits_json["video_upload"]["maxRequests"] == 10
            assert limits_json["video_upload"]["windowSeconds"] == 3600
            assert limits_json["video_upload"]["algorithm"] == "sliding_window"
            assert limits_json["comment_create"]["windowSeconds"] == 60
            assert limits_json["comment_create"]["algorithm"] == "sliding_window"
            assert limits_json["engagement_write"]["windowSeconds"] == 60
            assert limits_json["engagement_write"]["algorithm"] == "sliding_window"
            assert limits_json["video_stream"]["maxRequests"] == 300

            # Configure a specific task limit dynamically via API
            upd = client.put(
                "/rate-limit/limits/custom_export",
                json={"maxRequests": 2, "windowSeconds": 30, "description": "Export task"},
            )
            assert upd.status_code == 200
            assert upd.json()["maxRequests"] == 2

            for expected_rem in (1, 0):
                chk = client.post(
                    "/rate-limit/check",
                    json={"task": "custom_export", "identifier": "tester-1"},
                )
                assert chk.status_code == 200
                assert chk.json()["remaining"] == expected_rem

            blocked = client.post(
                "/rate-limit/check",
                json={"task": "custom_export", "identifier": "tester-1"},
            )
            assert blocked.status_code == 429
    finally:
        rate_limiter.default_limiter.reset()
        rate_limiter.default_limiter.rules.pop("custom_export", None)
        rate_limiter.TASK_LIMITS.pop("custom_export", None)
        rate_limiter.close_redis()
        rate_limiter.REDIS_URL = orig_url
        rate_limiter.KEY_PREFIX = orig_prefix
        rate_limiter.default_limiter.key_prefix = orig_prefix

    # Verify default fail-open policy and fail-closed (503) vs fail-open (allowed=True)
    assert rate_limiter.RATE_LIMIT_FAIL_OPEN is True
    assert rate_limiter.default_limiter.fail_open is True

    unreachable = redis.Redis.from_url(
        "redis://127.0.0.1:6399/0", decode_responses=True, socket_connect_timeout=0.2
    )
    try:
        fail_closed = rate_limiter.RedisRateLimiter(redis_client=unreachable, fail_open=False)
        try:
            fail_closed.check("auth_login", "ip:1.2.3.4")
            raise AssertionError("Expected HTTP 503 when Redis is unreachable and fail_open=False")
        except HTTPException as exc:
            assert exc.status_code == 503

        default_fail_open = rate_limiter.RedisRateLimiter(redis_client=unreachable)
        assert default_fail_open.fail_open is True
        for _ in range(10):
            assert default_fail_open.check("auth_login", "ip:1.2.3.4").allowed is True
    finally:
        unreachable.close()


if __name__ == "__main__":
    for test_fn in (
        test_per_task_limits_and_sliding_window,
        test_middleware_and_route_dependency,
        test_standalone_rate_limiter_app_and_fail_modes,
    ):
        test_fn()
        print(f"PASS: {test_fn.__name__}")
    print("ALL RATE LIMITER TESTS PASSED")
