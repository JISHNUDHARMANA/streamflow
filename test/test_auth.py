"""Tests for single-owner JWT authentication and ownership authorization in Backend/auth.py."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

_BACKEND_DIR = Path(__file__).resolve().parent.parent / "Backend"
if _BACKEND_DIR.is_dir() and str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

import auth

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL") or os.environ.get(
    "DATABASE_URL", auth.DEFAULT_DATABASE_URL
)


@contextmanager
def _isolated_auth_client() -> Iterator[TestClient]:
    """Run auth.app against a temporary PostgreSQL schema and clean it up afterward."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="streamflow_auth_test_"))
    test_schema = f"streamflow_auth_test_{uuid.uuid4().hex[:12]}"
    orig_url = auth.DATABASE_URL
    orig_avatars_dir = auth.AVATARS_DIR
    auth.AVATARS_DIR = tmp_dir / "avatars"
    auth.configure_database(TEST_DATABASE_URL, schema=test_schema)

    try:
        with TestClient(auth.app) as client:
            yield client
    finally:
        auth.dispose_database()
        cleanup_engine = create_engine(auth._normalize_database_url(TEST_DATABASE_URL), future=True)
        try:
            with cleanup_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{test_schema}" CASCADE'))
        finally:
            cleanup_engine.dispose()
        auth.DATABASE_URL = orig_url
        auth.AVATARS_DIR = orig_avatars_dir
        shutil.rmtree(tmp_dir, ignore_errors=True)


def test_single_owner_invariant_and_postgresql_constraint() -> None:
    with _isolated_auth_client() as client:
        assert client.get("/health").status_code == 200

        # Login as the sole seeded owner
        login_resp = client.post(
            "/auth/login",
            json={"username": auth.OWNER_USERNAME, "password": auth.OWNER_PASSWORD},
        )
        assert login_resp.status_code == 200, login_resp.text
        owner_data = login_resp.json()
        assert owner_data["user"]["role"] == "owner"

        # Repeated init_auth_db() does not create a second owner
        auth.init_auth_db()

        # create_user rejects creating a second owner
        with auth.get_db() as db:
            try:
                auth.create_user(
                    db,
                    username="second_owner",
                    email="second@streamflow.local",
                    password="password123",
                    role="owner",
                )
                raise AssertionError("Expected HTTPException when creating a second owner")
            except HTTPException as exc:
                assert exc.status_code == 409

        # Database partial unique index uq_auth_single_owner also rejects raw SQL second owner
        try:
            with auth.get_db() as db:
                db.execute(
                    text(
                        """
                        INSERT INTO auth_users (id, username, email, password_hash, role, is_active, created_at)
                        VALUES ('usr-bad-owner', 'rogue', 'rogue@streamflow.local', 'hash', 'owner', true, :ts)
                        """
                    ),
                    {"ts": int(time.time() * 1000)},
                )
            raise AssertionError("Expected IntegrityError from uq_auth_single_owner")
        except IntegrityError:
            pass

        # Registration payload cannot pass a role field (extra="forbid" -> 422)
        bad_reg = client.post(
            "/auth/register",
            json={
                "username": "intruder",
                "email": "intruder@example.com",
                "password": "password123",
                "role": "owner",
            },
        )
        assert bad_reg.status_code == 422


def test_jwt_encode_and_decode_for_login() -> None:
    with _isolated_auth_client() as client:
        # Owner logs in by email too and gets a valid JWT
        login_resp = client.post(
            "/auth/login",
            json={"username": auth.OWNER_EMAIL, "password": auth.OWNER_PASSWORD},
        )
        assert login_resp.status_code == 200, login_resp.text
        token = login_resp.json()["access_token"]
        assert login_resp.json()["token_type"] == "bearer"

        # Decode directly via helper and /auth/decode endpoint
        claims = auth.decode_access_token(token)
        assert claims.username == auth.OWNER_USERNAME
        assert claims.role == "owner"

        decode_resp = client.post("/auth/decode", json={"token": token})
        assert decode_resp.status_code == 200
        assert decode_resp.json()["sub"] == claims.sub
        assert decode_resp.json()["role"] == "owner"

        # /auth/me validates Bearer JWT and loads user from PostgreSQL
        me_resp = client.get("/auth/me", headers={"Authorization": f"Bearer {token}"})
        assert me_resp.status_code == 200
        assert me_resp.json()["role"] == "owner"

        # Wrong password -> 401
        bad_login = client.post(
            "/auth/login",
            json={"username": auth.OWNER_USERNAME, "password": "wrong-password"},
        )
        assert bad_login.status_code == 401

        # Expired JWT -> 401
        expired_token = auth.encode_access_token(
            {"id": claims.sub, "username": claims.username, "role": "owner"},
            expires_minutes=-1,
        )
        assert (
            client.get("/auth/me", headers={"Authorization": f"Bearer {expired_token}"}).status_code
            == 401
        )

        # Tampered/wrong-secret JWT -> 401
        forged_token = auth.encode_access_token(
            {"id": claims.sub, "username": claims.username, "role": "owner"},
            secret_key="wrong-secret-key-at-least-32-bytes-long",
        )
        assert (
            client.get("/auth/me", headers={"Authorization": f"Bearer {forged_token}"}).status_code
            == 401
        )


def test_owner_controls_all_and_users_only_control_own_data() -> None:
    with _isolated_auth_client() as client:
        owner_login = client.post(
            "/auth/login",
            json={"username": auth.OWNER_USERNAME, "password": auth.OWNER_PASSWORD},
        ).json()
        owner_id = owner_login["user"]["id"]
        owner_headers = {"Authorization": f"Bearer {owner_login['access_token']}"}

        alice_reg = client.post(
            "/auth/register",
            json={"username": "alice", "email": "alice@example.com", "password": "alicepass123"},
        )
        bob_reg = client.post(
            "/auth/register",
            json={"username": "bob", "email": "bob@example.com", "password": "bobpass123"},
        )
        assert alice_reg.status_code == 201 and bob_reg.status_code == 201
        alice = alice_reg.json()
        bob = bob_reg.json()
        assert alice["user"]["role"] == "user"
        assert bob["user"]["role"] == "user"

        alice_id = alice["user"]["id"]
        bob_id = bob["user"]["id"]
        alice_headers = {"Authorization": f"Bearer {alice['access_token']}"}
        bob_headers = {"Authorization": f"Bearer {bob['access_token']}"}

        # Unauthenticated calls fail with 401
        assert client.get("/auth/users").status_code == 401
        assert client.post("/auth/check-access", json={"ownerId": alice_id}).status_code == 401

        # Owner-only /auth/users endpoint allows owner, forbids Alice/Bob
        users_resp = client.get("/auth/users", headers=owner_headers)
        assert users_resp.status_code == 200
        assert len(users_resp.json()) == 3
        assert client.get("/auth/users", headers=alice_headers).status_code == 403
        assert client.get("/auth/users", headers=bob_headers).status_code == 403

        # Owner can control everyone's data (own, Alice's, Bob's, and unassigned)
        for target_id in (owner_id, alice_id, bob_id, None):
            chk = client.post(
                "/auth/check-access",
                json={"ownerId": target_id, "resource": "video"},
                headers=owner_headers,
            )
            assert chk.status_code == 200, chk.text
            assert chk.json()["allowed"] is True

        # Alice can control ONLY Alice's data; forbidden on Bob's, owner's, or unassigned data
        assert (
            client.post("/auth/check-access", json={"ownerId": alice_id}, headers=alice_headers).status_code
            == 200
        )
        for forbidden_id in (bob_id, owner_id, None):
            assert (
                client.post(
                    "/auth/check-access",
                    json={"ownerId": forbidden_id},
                    headers=alice_headers,
                ).status_code
                == 403
            )

        # Bob cannot delete Alice's account (403); owner can delete Bob's (200); Alice can delete own (200)
        assert client.delete(f"/auth/users/{alice_id}", headers=bob_headers).status_code == 403
        assert client.delete(f"/auth/users/{owner_id}", headers=owner_headers).status_code == 400
        assert client.delete(f"/auth/users/{bob_id}", headers=owner_headers).status_code == 200
        assert client.delete(f"/auth/users/{alice_id}", headers=alice_headers).status_code == 200

        # Deleted user's JWT is rejected on /auth/me
        assert client.get("/auth/me", headers=alice_headers).status_code == 401


def test_profile_avatar_upload_persistence_and_delete() -> None:
    with _isolated_auth_client() as client:
        # Unauthenticated upload fails with 401
        unauth = client.post(
            "/api/auth/me/avatar",
            files={"file": ("avatar.png", b"\x89PNG\r\n\x1a\nFAKEPNG", "image/png")},
        )
        assert unauth.status_code == 401

        reg = client.post(
            "/auth/register",
            json={"username": "photouser", "email": "photo@example.com", "password": "password123"},
        )
        assert reg.status_code == 201, reg.text
        user_id = reg.json()["user"]["id"]
        assert reg.json()["user"]["avatarUrl"] is None
        headers = {"Authorization": f"Bearer {reg.json()['access_token']}"}

        # Bad extension or empty file is rejected with 400
        assert (
            client.post(
                "/api/auth/me/avatar",
                files={"file": ("bad.exe", b"MZ", "application/octet-stream")},
                headers=headers,
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/auth/me/avatar",
                files={"file": ("empty.png", b"", "image/png")},
                headers=headers,
            ).status_code
            == 400
        )

        # Valid PNG upload persists avatar_url in PostgreSQL and serves bytes cleanly
        png_bytes = b"\x89PNG\r\n\x1a\nAVATAR_TEST_BYTES"
        up_resp = client.post(
            "/api/auth/me/avatar",
            files={"file": ("avatar.png", png_bytes, "image/png")},
            headers=headers,
        )
        assert up_resp.status_code == 200, up_resp.text
        avatar_url = up_resp.json()["avatarUrl"]
        assert avatar_url and f"/api/auth/users/{user_id}/avatar" in avatar_url

        # PostgreSQL auth_users.avatar_url column is persisted directly in DB
        with auth.get_db() as db:
            db_avatar_url = db.scalar(
                text("SELECT avatar_url FROM auth_users WHERE id = :uid"), {"uid": user_id}
            )
        assert db_avatar_url and db_avatar_url.startswith(f"/api/auth/users/{user_id}/avatar")

        # /auth/me and /auth/login return the persisted avatarUrl (and honor X-Forwarded-* headers)
        assert client.get("/auth/me", headers=headers).json()["avatarUrl"] == avatar_url
        proxied_me = client.get(
            "/auth/me",
            headers={
                **headers,
                "X-Forwarded-Proto": "https",
                "X-Forwarded-Host": "stream.example.com",
            },
        )
        assert proxied_me.status_code == 200
        assert proxied_me.json()["avatarUrl"].startswith(
            f"https://stream.example.com/api/auth/users/{user_id}/avatar"
        )
        login_resp = client.post(
            "/auth/login", json={"username": "photouser", "password": "password123"}
        )
        assert login_resp.status_code == 200
        assert login_resp.json()["user"]["avatarUrl"] == avatar_url

        # Served image returns exact uploaded bytes
        img_resp = client.get(f"/api/auth/users/{user_id}/avatar")
        assert img_resp.status_code == 200
        assert img_resp.content == png_bytes

        # Replacing with JPG removes previous PNG and serves new JPG bytes
        jpg_bytes = b"\xff\xd8\xff\xe0NEW_JPG_BYTES"
        upd_resp = client.post(
            "/api/auth/me/avatar",
            files={"file": ("new.jpg", jpg_bytes, "image/jpeg")},
            headers=headers,
        )
        assert upd_resp.status_code == 200
        assert client.get(f"/api/auth/users/{user_id}/avatar").content == jpg_bytes
        assert len(list(auth.AVATARS_DIR.glob(f"{user_id}.*"))) == 1

        # Deleting avatar clears PostgreSQL column and unlinks file
        del_resp = client.delete("/api/auth/me/avatar", headers=headers)
        assert del_resp.status_code == 200
        assert del_resp.json()["avatarUrl"] is None
        assert client.get(f"/api/auth/users/{user_id}/avatar").status_code == 404


if __name__ == "__main__":
    for test_fn in (
        test_single_owner_invariant_and_postgresql_constraint,
        test_jwt_encode_and_decode_for_login,
        test_owner_controls_all_and_users_only_control_own_data,
        test_profile_avatar_upload_persistence_and_delete,
    ):
        test_fn()
        print(f"PASS: {test_fn.__name__}")
    print("ALL AUTH TESTS PASSED")
