"""End-to-end integration tests for unified FastAPI app in Backend/main.py."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text

_BACKEND_DIR = Path(__file__).resolve().parent.parent / "Backend"
if _BACKEND_DIR.is_dir() and str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

import api as video_api
import auth as auth_module
import main
import rate_limiter as rate_limiter_module

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL") or os.environ.get(
    "DATABASE_URL", video_api.DEFAULT_DATABASE_URL
)
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL") or os.environ.get(
    "REDIS_URL", rate_limiter_module.REDIS_URL
)


@contextmanager
def _isolated_main_client() -> Iterator[TestClient]:
    """Run main.app against an isolated PostgreSQL schema, temp media dir, and Redis key prefix."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="streamflow_main_test_"))
    test_schema = f"streamflow_main_test_{uuid.uuid4().hex[:12]}"
    test_prefix = f"sf_main_test:{uuid.uuid4().hex[:12]}"

    orig_api_url = video_api.DATABASE_URL
    orig_auth_url = auth_module.DATABASE_URL
    orig_media_dir = video_api.MEDIA_DIR
    orig_videos_dir = video_api.VIDEOS_DIR
    orig_thumbnails_dir = video_api.THUMBNAILS_DIR
    orig_avatars_dir = auth_module.AVATARS_DIR
    orig_redis_url = rate_limiter_module.REDIS_URL
    orig_prefix = rate_limiter_module.default_limiter.key_prefix
    orig_rules = dict(rate_limiter_module.default_limiter.rules)

    video_api.MEDIA_DIR = tmp_dir / "media"
    video_api.VIDEOS_DIR = video_api.MEDIA_DIR / "videos"
    video_api.THUMBNAILS_DIR = video_api.MEDIA_DIR / "thumbnails"
    auth_module.AVATARS_DIR = video_api.MEDIA_DIR / "avatars"

    video_api.configure_database(TEST_DATABASE_URL, schema=test_schema)
    rate_limiter_module.configure_redis(TEST_REDIS_URL)
    rate_limiter_module.default_limiter.key_prefix = test_prefix
    rate_limiter_module.default_limiter.rules = dict(orig_rules)

    try:
        with TestClient(main.app) as client:
            yield client
    finally:
        # Clean up Redis keys under the isolated prefix
        try:
            r_client = rate_limiter_module.get_redis_client()
            keys = list(r_client.scan_iter(f"{test_prefix}*"))
            if keys:
                r_client.delete(*keys)
        finally:
            rate_limiter_module.close_redis()

        rate_limiter_module.default_limiter.key_prefix = orig_prefix
        rate_limiter_module.default_limiter.rules = orig_rules
        rate_limiter_module.REDIS_URL = orig_redis_url

        # Drop isolated PostgreSQL schema and restore DB config
        video_api.dispose_database()
        cleanup_engine = create_engine(
            video_api._normalize_database_url(TEST_DATABASE_URL), future=True
        )
        try:
            with cleanup_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{test_schema}" CASCADE'))
        finally:
            cleanup_engine.dispose()

        video_api.DATABASE_URL = orig_api_url
        auth_module.DATABASE_URL = orig_auth_url
        video_api.MEDIA_DIR = orig_media_dir
        video_api.VIDEOS_DIR = orig_videos_dir
        video_api.THUMBNAILS_DIR = orig_thumbnails_dir
        auth_module.AVATARS_DIR = orig_avatars_dir
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _bearer(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_unified_root_health_and_openapi_docs() -> None:
    with _isolated_main_client() as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200, root_resp.text
        root_data = root_resp.json()
        assert root_data["service"] == "StreamFlow Host"
        assert root_data["mounted_api"] == "StreamFlow Video API"
        assert root_data["auth"] == "jwt-single-owner"
        assert root_data["rate_limiter"] == "redis"

        assert root_data["endpoints"]["docs"] == "/docs"
        assert root_data["endpoints"]["health"] == "/health"

        health_resp = client.get("/health")
        assert health_resp.status_code == 200, health_resp.text
        health = health_resp.json()
        assert health["status"] == "ok"
        assert health["dialect"] == "postgresql"
        assert health["redis"] == "ok"
        assert health["auth"] == "jwt-single-owner"

        docs_resp = client.get("/docs")
        assert docs_resp.status_code == 200

        openapi_resp = client.get("/openapi.json")
        assert openapi_resp.status_code == 200, openapi_resp.text
        paths = openapi_resp.json()["paths"]
        assert "/auth/register" in paths
        assert "/auth/login" in paths
        assert "/api/auth/me/avatar" in paths
        assert "/api/videos" in paths
        assert "/api/profile" in paths
        assert "/rate-limit/limits/{task}" in paths


def test_unified_auth_video_engagement_profile_and_owner_control() -> None:
    with _isolated_main_client() as client:
        # 1) Register Alice and Bob, and sign in as the sole Owner
        alice_reg = client.post(
            "/auth/register",
            json={
                "username": "alice",
                "email": "alice@example.com",
                "password": "alicepassword",
            },
        )
        assert alice_reg.status_code == 201, alice_reg.text
        alice_token = alice_reg.json()["access_token"]
        alice_user = alice_reg.json()["user"]
        assert alice_user["role"] == "user"

        bob_reg = client.post(
            "/auth/register",
            json={
                "username": "bob",
                "email": "bob@example.com",
                "password": "bobpassword",
            },
        )
        assert bob_reg.status_code == 201, bob_reg.text
        bob_token = bob_reg.json()["access_token"]
        assert bob_reg.json()["user"]["role"] == "user"

        owner_login = client.post(
            "/auth/login",
            json={
                "username": auth_module.OWNER_USERNAME,
                "password": auth_module.OWNER_PASSWORD,
            },
        )
        assert owner_login.status_code == 200, owner_login.text
        owner_token = owner_login.json()["access_token"]
        assert owner_login.json()["user"]["role"] == "owner"

        # 2) Verify /auth/me and owner-only /auth/users
        assert client.get("/auth/me", headers=_bearer(alice_token)).status_code == 200
        assert client.get("/auth/me").status_code == 401
        assert client.get("/auth/users", headers=_bearer(alice_token)).status_code == 403
        users_resp = client.get("/auth/users", headers=_bearer(owner_token))
        assert users_resp.status_code == 200, users_resp.text
        assert len(users_resp.json()) >= 3

        # 3) Alice uploads a video; public reads & byte-range streaming stay open
        up_resp = client.post(
            "/api/videos",
            data={
                "title": "Unified Main Clip",
                "channel": "Alice Studio",
                "category": "Tech",
                "duration": "00:30",
            },
            files={"video": ("clip.mp4", b"0123456789ABCDEF", "video/mp4")},
            headers=_bearer(alice_token),
        )
        assert up_resp.status_code == 201, up_resp.text
        video_data = up_resp.json()
        video_id = video_data["id"]
        assert video_data["ownerClientId"] == alice_user["id"]

        list_resp = client.get("/api/videos")
        assert list_resp.status_code == 200 and list_resp.json()["count"] == 1

        watch_resp = client.get(f"/api/videos/{video_id}")
        assert watch_resp.status_code == 200 and watch_resp.json()["views"] == 1

        stream_resp = client.get(
            f"/api/videos/{video_id}/stream", headers={"Range": "bytes=0-3"}
        )
        assert stream_resp.status_code == 206
        assert stream_resp.content == b"0123"

        # 4) Alice likes, saves, comments, subscribes, and updates her profile
        vote_resp = client.post(
            f"/api/videos/{video_id}/vote",
            json={"action": "like"},
            headers=_bearer(alice_token),
        )
        assert vote_resp.status_code == 200
        assert vote_resp.json() == {"likes": 1, "userVote": "like"}

        comment_resp = client.post(
            f"/api/videos/{video_id}/comments",
            json={"author": "alice", "text": "Integration works end-to-end!"},
            headers=_bearer(alice_token),
        )
        assert comment_resp.status_code == 201, comment_resp.text
        comment_id = comment_resp.json()["id"]

        save_resp = client.post(
            f"/api/videos/{video_id}/save",
            json={"action": "save"},
            headers=_bearer(alice_token),
        )
        assert save_resp.status_code == 200 and save_resp.json()["saved"] is True

        prof_put = client.put(
            "/api/profile",
            json={"displayName": "Alice Studio", "bio": "Full stack streaming"},
            headers=_bearer(alice_token),
        )
        assert prof_put.status_code == 200, prof_put.text
        prof_data = prof_put.json()
        assert prof_data["displayName"] == "Alice Studio"
        assert [v["id"] for v in prof_data["likedVideos"]] == [video_id]
        assert [v["id"] for v in prof_data["savedVideos"]] == [video_id]

        # Alice uploads a profile picture via POST /api/auth/me/avatar
        avatar_bytes = b"\x89PNG\r\n\x1a\nALICE_AVATAR"
        av_resp = client.post(
            "/api/auth/me/avatar",
            files={"file": ("alice.png", avatar_bytes, "image/png")},
            headers=_bearer(alice_token),
        )
        assert av_resp.status_code == 200, av_resp.text
        av_url = av_resp.json()["avatarUrl"]
        assert av_url
        assert client.get("/api/profile", headers=_bearer(alice_token)).json()["avatarUrl"] == av_url
        assert client.get(f"/api/auth/users/{alice_user['id']}/avatar").content == avatar_bytes

        # Forwarded HTTPS tunnel headers + CORS headers work cleanly end-to-end
        tunnel_profile = client.get(
            "/api/profile",
            headers={
                **_bearer(alice_token),
                "Origin": "https://stream.example.com",
                "X-Forwarded-Proto": "https",
                "X-Forwarded-Host": "stream.example.com",
            },
        )
        assert tunnel_profile.status_code == 200, tunnel_profile.text
        tunnel_data = tunnel_profile.json()
        assert tunnel_data["avatarUrl"].startswith("https://stream.example.com/api/auth/users/")
        assert tunnel_data["videos"][0]["streamUrl"] == f"https://stream.example.com/api/videos/{video_id}/stream"
        assert tunnel_profile.headers.get("access-control-allow-origin") == "*"
        exposed = {
            h.strip().lower()
            for h in (tunnel_profile.headers.get("access-control-expose-headers") or "").split(",")
        }
        assert {"accept-ranges", "content-range", "content-length"}.issubset(exposed)

        preflight = client.options(
            f"/api/videos/{video_id}/stream",
            headers={
                "Origin": "https://stream.example.com",
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "Range, Authorization",
            },
        )
        assert preflight.status_code == 200
        assert preflight.headers.get("access-control-allow-origin") == "*"

        # 5) Bob gets 403 trying to mutate Alice's data or owner-only rate-limit config
        assert (
            client.delete(
                f"/api/videos/{video_id}/comments/{comment_id}",
                headers=_bearer(bob_token),
            ).status_code
            == 403
        )
        assert (
            client.delete(f"/api/videos/{video_id}", headers=_bearer(bob_token)).status_code
            == 403
        )
        assert (
            client.put(
                f"/api/profile?user_id={alice_user['id']}",
                json={"displayName": "Hacked"},
                headers=_bearer(bob_token),
            ).status_code
            == 403
        )
        assert (
            client.put(
                "/rate-limit/limits/comment_create",
                json={"algorithm": "sliding_window", "maxRequests": 99, "windowSeconds": 60},
                headers=_bearer(bob_token),
            ).status_code
            == 403
        )

        # 6) Owner CAN configure rate limits and delete Alice's comment & video
        rl_upd = client.put(
            "/rate-limit/limits/comment_create",
            json={"algorithm": "sliding_window", "maxRequests": 25, "windowSeconds": 60},
            headers=_bearer(owner_token),
        )
        assert rl_upd.status_code == 200, rl_upd.text

        assert (
            client.delete(
                f"/api/videos/{video_id}/comments/{comment_id}",
                headers=_bearer(owner_token),
            ).status_code
            == 200
        )
        assert (
            client.delete(
                f"/api/videos/{video_id}", headers=_bearer(owner_token)
            ).status_code
            == 200
        )
        assert client.get(f"/api/videos/{video_id}").status_code == 404


def test_unified_rate_limit_middleware_through_main_app() -> None:
    with _isolated_main_client() as client:
        # 5 login attempts per 60s allowed via fixed_window; 6th returns 429
        for _ in range(5):
            resp = client.post(
                "/auth/login",
                json={"username": auth_module.OWNER_USERNAME, "password": "wrong-password"},
            )
            assert resp.status_code == 401, resp.text
            assert resp.headers.get("X-RateLimit-Limit") == "5"

        blocked = client.post(
            "/auth/login",
            json={"username": auth_module.OWNER_USERNAME, "password": "wrong-password"},
        )
        assert blocked.status_code == 429, blocked.text
        assert blocked.headers.get("X-RateLimit-Remaining") == "0"
        assert int(blocked.headers.get("Retry-After", "0")) >= 1
        detail = blocked.json()
        assert detail.get("task") == "auth_login"
        assert detail.get("algorithm") == "fixed_window"

        # Registering a new user returns a token directly and non-login tasks use sliding_window
        reg = client.post(
            "/auth/register",
            json={
                "username": "ratelimiter_user",
                "email": "rl@example.com",
                "password": "password123",
            },
        )
        assert reg.status_code == 201, reg.text
        token = reg.json()["access_token"]

        prof_resp = client.get("/api/profile", headers=_bearer(token))
        assert prof_resp.status_code == 200, prof_resp.text
        assert int(prof_resp.headers.get("X-RateLimit-Limit", "0")) > 0

        # Chunked upload uses video_upload_chunk (1000 req/min), so >10 chunks succeed without hitting video_upload 10/hour cap
        chunk_bytes = b"Z" * 1024
        init_res = client.post(
            "/api/uploads/init",
            data={
                "title": "Many Chunks RL Test",
                "filename": "big.mp4",
                "fileSize": str(12 * 1024),
                "chunkSize": "1024",
            },
            headers=_bearer(token),
        )
        assert init_res.status_code == 201, init_res.text
        up_id = init_res.json()["uploadId"]
        for c_idx in range(12):
            c_res = client.put(
                f"/api/uploads/{up_id}/chunks/{c_idx}",
                content=chunk_bytes,
                headers={**_bearer(token), "Content-Type": "application/octet-stream"},
            )
            assert c_res.status_code == 200, c_res.text
            assert c_res.headers.get("X-RateLimit-Task") == "video_upload_chunk"
        comp_res = client.post(f"/api/uploads/{up_id}/complete", headers=_bearer(token))
        assert comp_res.status_code == 202, comp_res.text
        assert comp_res.json()["status"] == "assembling"
        status_res = client.get(f"/api/uploads/{up_id}", headers=_bearer(token))
        assert status_res.status_code == 200, status_res.text
        assert status_res.json()["status"] == "completed"
        assert status_res.json()["videoId"]


def test_unified_app_accepts_every_request_when_redis_fails() -> None:
    """When Redis is down/unreachable, fail-open is enabled by default and every request succeeds."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="streamflow_main_failopen_"))
    test_schema = f"streamflow_main_failopen_{uuid.uuid4().hex[:12]}"

    orig_api_url = video_api.DATABASE_URL
    orig_auth_url = auth_module.DATABASE_URL
    orig_media_dir = video_api.MEDIA_DIR
    orig_videos_dir = video_api.VIDEOS_DIR
    orig_thumbnails_dir = video_api.THUMBNAILS_DIR
    orig_avatars_dir = auth_module.AVATARS_DIR
    orig_redis_url = rate_limiter_module.REDIS_URL
    orig_connect_timeout = rate_limiter_module.REDIS_CONNECT_TIMEOUT
    orig_socket_timeout = rate_limiter_module.REDIS_SOCKET_TIMEOUT

    assert rate_limiter_module.default_limiter.fail_open is True

    video_api.MEDIA_DIR = tmp_dir / "media"
    video_api.VIDEOS_DIR = video_api.MEDIA_DIR / "videos"
    video_api.THUMBNAILS_DIR = video_api.MEDIA_DIR / "thumbnails"
    auth_module.AVATARS_DIR = video_api.MEDIA_DIR / "avatars"
    video_api.configure_database(TEST_DATABASE_URL, schema=test_schema)

    rate_limiter_module.REDIS_CONNECT_TIMEOUT = 0.2
    rate_limiter_module.REDIS_SOCKET_TIMEOUT = 0.2
    rate_limiter_module.configure_redis("redis://127.0.0.1:6399/0")

    try:
        with TestClient(main.app) as client:
            health = client.get("/health")
            assert health.status_code == 200, health.text
            assert health.json()["status"] == "ok"
            assert health.json()["redis"] == "unavailable (fail-open)"

            assert client.get("/api/videos").status_code == 200

            # Exceed auth_login limit (5 req/60s); none are blocked with 429 or 503
            for _ in range(7):
                login_resp = client.post(
                    "/auth/login",
                    json={"username": auth_module.OWNER_USERNAME, "password": "wrong-password"},
                )
                assert login_resp.status_code == 401, login_resp.text

            reg = client.post(
                "/auth/register",
                json={
                    "username": "failopen_user",
                    "email": "failopen@example.com",
                    "password": "password123",
                },
            )
            assert reg.status_code == 201, reg.text
            token = reg.json()["access_token"]

            up_resp = client.post(
                "/api/videos",
                data={
                    "title": "Fail Open Video",
                    "channel": "FailOpen Studio",
                    "streamUrl": "https://cdn.example.com/failopen.mp4",
                },
                headers=_bearer(token),
            )
            assert up_resp.status_code == 201, up_resp.text
    finally:
        rate_limiter_module.close_redis()
        rate_limiter_module.REDIS_CONNECT_TIMEOUT = orig_connect_timeout
        rate_limiter_module.REDIS_SOCKET_TIMEOUT = orig_socket_timeout
        rate_limiter_module.REDIS_URL = orig_redis_url

        video_api.dispose_database()
        cleanup_engine = create_engine(
            video_api._normalize_database_url(TEST_DATABASE_URL), future=True
        )
        try:
            with cleanup_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{test_schema}" CASCADE'))
        finally:
            cleanup_engine.dispose()

        video_api.DATABASE_URL = orig_api_url
        auth_module.DATABASE_URL = orig_auth_url
        video_api.MEDIA_DIR = orig_media_dir
        video_api.VIDEOS_DIR = orig_videos_dir
        video_api.THUMBNAILS_DIR = orig_thumbnails_dir
        auth_module.AVATARS_DIR = orig_avatars_dir
        shutil.rmtree(tmp_dir, ignore_errors=True)


if __name__ == "__main__":
    tests = [
        test_unified_root_health_and_openapi_docs,
        test_unified_auth_video_engagement_profile_and_owner_control,
        test_unified_rate_limit_middleware_through_main_app,
        test_unified_app_accepts_every_request_when_redis_fails,
    ]
    for test_fn in tests:
        test_fn()
        print(f"PASS: {test_fn.__name__}")
    print("ALL MAIN INTEGRATION TESTS PASSED")
