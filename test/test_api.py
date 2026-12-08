"""Validation and integration tests for StreamFlow PostgreSQL API endpoints in api.py."""

from __future__ import annotations

import os
import re
import shutil
import sys
import tempfile
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Literal, Optional

from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy import create_engine, select, text

_BACKEND_DIR = Path(__file__).resolve().parent.parent / "Backend"
if _BACKEND_DIR.is_dir() and str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

import api
import auth

DURATION_RE = re.compile(r"^\d+:\d{2}(:\d{2})?$")
ALLOWED_VIDEO_EXTS = {".mp4", ".webm", ".mov", ".mkv", ".avi", ".m4v"}
TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL") or os.environ.get(
    "DATABASE_URL", api.DEFAULT_DATABASE_URL
)


# ---------- Input Validation Schemas ----------


class GetVideosInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    search: str = ""
    category: str = "All"
    sort: Literal["newest", "views"] = "newest"


class UploadVideoInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(min_length=1, max_length=120)
    description: str = ""
    category: Literal["Tech", "Education", "Music", "Gaming", "Sports", "Vlogs", "Other"] = "Tech"
    visibility: Literal["Public", "Unlisted", "Private"] = "Public"
    tags: str = ""
    duration: str = "0:00"
    channel: str = Field(default="Your Channel", min_length=1)
    streamUrl: Optional[str] = None
    filename: Optional[str] = None
    content_type: Optional[str] = None
    file_bytes: Optional[bytes] = None

    @field_validator("title", "channel")
    @classmethod
    def must_not_be_blank(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Field cannot be blank")
        return stripped

    @field_validator("duration")
    @classmethod
    def valid_duration_format(cls, value: str) -> str:
        if not DURATION_RE.match(value.strip()):
            raise ValueError("Duration must match M:SS, MM:SS, or H:MM:SS")
        return value.strip()

    @field_validator("streamUrl")
    @classmethod
    def valid_stream_url(cls, value: Optional[str]) -> Optional[str]:
        if value is None or not value.strip():
            return None
        cleaned = value.strip()
        if not (cleaned.startswith("http://") or cleaned.startswith("https://")):
            raise ValueError("streamUrl must start with http:// or https://")
        return cleaned

    @model_validator(mode="after")
    def validate_media_source(self) -> "UploadVideoInput":
        has_file = self.filename is not None and self.file_bytes is not None
        has_url = bool(self.streamUrl)
        if not has_file and not has_url:
            raise ValueError("Either a video file or a streamUrl must be provided")
        if has_file:
            ext = Path(self.filename or "").suffix.lower()
            is_video_mime = (self.content_type or "").startswith("video/")
            if ext not in ALLOWED_VIDEO_EXTS and not is_video_mime:
                raise ValueError(f"Unsupported video file format: {self.filename}")
            if not self.file_bytes:
                raise ValueError("Uploaded video file cannot be empty")
        return self


class GetVideoByIdInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    video_id: str = Field(min_length=1)
    count_view: bool = True

    @field_validator("video_id")
    @classmethod
    def valid_video_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or any(ch.isspace() or ch in "/\\" for ch in cleaned):
            raise ValueError("video_id must be a non-empty identifier without spaces or slashes")
        return cleaned


# ---------- Output Validation Schemas ----------


class CommentOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    author: str = Field(min_length=1)
    text: str = Field(min_length=1)
    createdAt: str = Field(min_length=1)
    likes: int = Field(ge=0)
    ownerClientId: Optional[str] = None


class VideoOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1)
    title: str = Field(min_length=1)
    description: str
    channel: str = Field(min_length=1)
    subscribers: int = Field(ge=0)
    views: int = Field(ge=0)
    createdAt: int = Field(gt=0)
    duration: str
    category: str = Field(min_length=1)
    tags: List[str]
    visibility: Literal["Public", "Unlisted", "Private"]
    thumbnailUrl: str
    accentGradient: str
    streamUrl: str
    likes: int = Field(ge=0)
    ownerClientId: Optional[str] = None
    comments: List[CommentOutput]

    @field_validator("duration")
    @classmethod
    def check_duration(cls, value: str) -> str:
        if not DURATION_RE.match(value):
            raise ValueError(f"Invalid output duration format: {value!r}")
        return value


class ListVideosOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    videos: List[VideoOutput]

    @model_validator(mode="after")
    def check_count_matches_videos(self) -> "ListVideosOutput":
        if self.count != len(self.videos):
            raise ValueError(f"count ({self.count}) does not match len(videos) ({len(self.videos)})")
        return self


class WatchVideoOutput(VideoOutput):
    model_config = ConfigDict(extra="forbid")

    upNext: List[VideoOutput]


# ---------- Reusable Input/Output Validators (Raise ValidationError on Bad Format) ----------


def validate_get_input(params: Dict[str, Any]) -> GetVideosInput:
    return GetVideosInput.model_validate(params)


def validate_post_input(payload: Dict[str, Any]) -> UploadVideoInput:
    return UploadVideoInput.model_validate(payload)


def validate_get_by_id_input(video_id: str, count_view: bool = True) -> GetVideoByIdInput:
    return GetVideoByIdInput.model_validate({"video_id": video_id, "count_view": count_view})


def validate_get_output(data: Dict[str, Any]) -> ListVideosOutput:
    return ListVideosOutput.model_validate(data)


def validate_post_output(data: Dict[str, Any]) -> VideoOutput:
    return VideoOutput.model_validate(data)


def validate_get_by_id_output(data: Dict[str, Any]) -> WatchVideoOutput:
    return WatchVideoOutput.model_validate(data)


# ---------- Isolated PostgreSQL Test Client Helper ----------


@contextmanager
def _isolated_client() -> Iterator[TestClient]:
    """Run TestClient against an isolated temporary PostgreSQL schema and media dir."""
    tmp_dir = Path(tempfile.mkdtemp(prefix="streamflow_test_"))
    test_schema = f"streamflow_test_{uuid.uuid4().hex[:12]}"

    orig_url = api.DATABASE_URL
    orig_auth_url = auth.DATABASE_URL
    orig_media_dir = api.MEDIA_DIR
    orig_videos_dir = api.VIDEOS_DIR
    orig_thumbnails_dir = api.THUMBNAILS_DIR
    orig_avatars_dir = auth.AVATARS_DIR

    api.MEDIA_DIR = tmp_dir / "media"
    api.VIDEOS_DIR = api.MEDIA_DIR / "videos"
    api.THUMBNAILS_DIR = api.MEDIA_DIR / "thumbnails"
    auth.AVATARS_DIR = api.MEDIA_DIR / "avatars"
    api.configure_database(TEST_DATABASE_URL, schema=test_schema)

    try:
        with TestClient(api.app) as client:
            yield client
    finally:
        api.dispose_database()
        cleanup_engine = create_engine(api._normalize_database_url(TEST_DATABASE_URL), future=True)
        try:
            with cleanup_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{test_schema}" CASCADE'))
        finally:
            cleanup_engine.dispose()

        api.DATABASE_URL = orig_url
        auth.DATABASE_URL = orig_auth_url
        api.MEDIA_DIR = orig_media_dir
        api.VIDEOS_DIR = orig_videos_dir
        api.THUMBNAILS_DIR = orig_thumbnails_dir
        auth.AVATARS_DIR = orig_avatars_dir
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _issue_user_headers(
    username: str, role: str = "user", password: str = "password123"
) -> tuple[str, Dict[str, str]]:
    """Create or fetch an AuthUser in the active test schema and return (user_id, auth headers)."""
    with auth.get_db() as db:
        user = db.scalar(select(auth.AuthUser).where(auth.AuthUser.username == username))
        if user is None:
            user = auth.create_user(
                db,
                username=username,
                email=f"{username}@streamflow.test",
                password=password,
                role=role,
            )
        token = auth.encode_access_token(user)
        return user.id, {"Authorization": f"Bearer {token}"}


def _auth_headers(username: str, role: str = "user") -> Dict[str, str]:
    _, headers = _issue_user_headers(username, role=role)
    return headers


def _owner_headers() -> Dict[str, str]:
    _, headers = _issue_user_headers(auth.OWNER_USERNAME, role="owner", password=auth.OWNER_PASSWORD)
    return headers


def _assert_raises_validation_error(fn, *args, **kwargs) -> None:
    try:
        fn(*args, **kwargs)
    except ValidationError:
        return
    raise AssertionError(f"Expected pydantic.ValidationError from {fn.__name__}, but none was raised")


# ---------- Tests ----------


def test_get_videos_input_and_output() -> None:
    with _isolated_client() as client:
        # Empty database returns 0 videos cleanly without authentication
        empty_resp = client.get("/api/videos")
        assert empty_resp.status_code == 200, empty_resp.text
        empty_out = validate_get_output(empty_resp.json())
        assert empty_out.count == 0

        # Unauthenticated upload is rejected with 401
        unauth_upload = client.post(
            "/api/videos",
            data={
                "title": "Blocked Upload",
                "streamUrl": "https://cdn.example.com/blocked.mp4",
            },
        )
        assert unauth_upload.status_code == 401

        creator_headers = _auth_headers("alice")

        # Seed two test videos via authenticated POST /api/videos
        assert (
            client.post(
                "/api/videos",
                data={
                    "title": "Adaptive HLS Pipeline",
                    "category": "Tech",
                    "tags": "streaming, hls",
                    "duration": "10:00",
                    "streamUrl": "https://cdn.example.com/hls.mp4",
                },
                headers=creator_headers,
            ).status_code
            == 201
        )
        assert (
            client.post(
                "/api/videos",
                data={
                    "title": "Midnight Synth Jam",
                    "category": "Music",
                    "tags": "synth, lofi",
                    "duration": "05:30",
                    "streamUrl": "https://cdn.example.com/synth.mp4",
                },
                headers=creator_headers,
            ).status_code
            == 201
        )

        # Valid input -> API call -> valid output
        valid_query = validate_get_input({"search": "", "category": "All", "sort": "newest"})
        resp = client.get("/api/videos", params=valid_query.model_dump())
        assert resp.status_code == 200, resp.text
        parsed_out = validate_get_output(resp.json())
        assert parsed_out.count == 2

        # Filtered query -> valid output
        filtered_query = validate_get_input({"search": "HLS", "category": "Tech", "sort": "views"})
        resp_filtered = client.get("/api/videos", params=filtered_query.model_dump())
        assert resp_filtered.status_code == 200, resp_filtered.text
        filtered_out = validate_get_output(resp_filtered.json())
        assert filtered_out.count == 1

        # LIKE special character escaping (_, %) in search query
        escaped_resp = client.get("/api/videos", params={"search": "100%_unlikely"})
        assert escaped_resp.status_code == 200, escaped_resp.text
        assert validate_get_output(escaped_resp.json()).count == 0

        # Invalid input caught by input validator (raises ValidationError)
        _assert_raises_validation_error(validate_get_input, {"sort": "invalid_sort"})
        _assert_raises_validation_error(validate_get_input, {"unknown_param": 123})

        # Invalid input rejected by FastAPI endpoint (422)
        bad_resp = client.get("/api/videos", params={"sort": "invalid_sort"})
        assert bad_resp.status_code == 422, bad_resp.text

        # Invalid output caught by output validator (raises ValidationError)
        corrupted_out = resp.json()
        corrupted_out["count"] = 999  # mismatches len(videos)
        _assert_raises_validation_error(validate_get_output, corrupted_out)


def test_post_upload_video_input_and_output() -> None:
    with _isolated_client() as client:
        uploader_headers = _auth_headers("uploader")

        # 1) Valid file upload input -> POST -> valid VideoOutput
        file_in = validate_post_input(
            {
                "title": "FastAPI Streaming Test",
                "description": "Uploaded via test_api.py",
                "category": "Tech",
                "visibility": "Public",
                "tags": "fastapi, postgres, test",
                "duration": "01:25",
                "channel": "QA Channel",
                "filename": "sample.mp4",
                "content_type": "video/mp4",
                "file_bytes": b"FAKE_MP4_STREAM_BYTES",
            }
        )
        resp = client.post(
            "/api/videos",
            data={
                "title": file_in.title,
                "description": file_in.description,
                "category": file_in.category,
                "visibility": file_in.visibility,
                "tags": file_in.tags,
                "duration": file_in.duration,
                "channel": file_in.channel,
            },
            files={"video": (file_in.filename, file_in.file_bytes, file_in.content_type)},
            headers=uploader_headers,
        )
        assert resp.status_code == 201, resp.text
        out_video = validate_post_output(resp.json())
        assert out_video.title == "FastAPI Streaming Test"
        assert out_video.tags == ["fastapi", "postgres", "test"]
        assert out_video.streamUrl.endswith(f"/api/videos/{out_video.id}/stream")

        # 2) Valid remote streamUrl input -> POST -> valid VideoOutput
        url_in = validate_post_input(
            {
                "title": "Remote HLS Stream",
                "category": "Education",
                "visibility": "Unlisted",
                "streamUrl": "https://cdn.example.com/live/master.m3u8",
            }
        )
        resp_url = client.post(
            "/api/videos",
            data={
                "title": url_in.title,
                "category": url_in.category,
                "visibility": url_in.visibility,
                "streamUrl": url_in.streamUrl,
            },
            headers=uploader_headers,
        )
        assert resp_url.status_code == 201, resp_url.text
        out_url_video = validate_post_output(resp_url.json())
        assert out_url_video.streamUrl == "https://cdn.example.com/live/master.m3u8"

        # 3) Invalid inputs raise ValidationError
        _assert_raises_validation_error(validate_post_input, {"title": "   ", "streamUrl": "https://a.com/v.mp4"})
        _assert_raises_validation_error(validate_post_input, {"title": "No Source"})
        _assert_raises_validation_error(validate_post_input, {"title": "Bad Dur", "duration": "abc", "streamUrl": "https://a.com/v.mp4"})
        _assert_raises_validation_error(validate_post_input, {"title": "Bad Vis", "visibility": "Hidden", "streamUrl": "https://a.com/v.mp4"})
        _assert_raises_validation_error(
            validate_post_input,
            {
                "title": "Bad File",
                "filename": "payload.exe",
                "content_type": "application/octet-stream",
                "file_bytes": b"MZ",
            },
        )

        # 4) Invalid inputs rejected by FastAPI POST /api/videos
        assert client.post("/api/videos", data={"description": "missing title"}, headers=uploader_headers).status_code == 422
        assert client.post("/api/videos", data={"title": "   ", "streamUrl": "https://a.com/v.mp4"}, headers=uploader_headers).status_code == 400
        assert client.post("/api/videos", data={"title": "No Media"}, headers=uploader_headers).status_code == 400
        assert (
            client.post(
                "/api/videos",
                data={"title": "Bad Ext"},
                files={"video": ("script.exe", b"MZ", "application/octet-stream")},
                headers=uploader_headers,
            ).status_code
            == 400
        )

        # 5) Invalid output caught by output validator (raises ValidationError)
        bad_out = resp.json()
        bad_out["views"] = -5
        _assert_raises_validation_error(validate_post_output, bad_out)


def test_get_video_by_id_input_and_output() -> None:
    with _isolated_client() as client:
        creator_headers = _auth_headers("creator")

        # Upload videos first so we have a known ID to watch plus Up Next suggestions
        assert (
            client.post(
                "/api/videos",
                data={
                    "title": "Up Next Tech",
                    "category": "Tech",
                    "duration": "03:00",
                    "streamUrl": "https://cdn.example.com/upnext1.mp4",
                },
                headers=creator_headers,
            ).status_code
            == 201
        )
        assert (
            client.post(
                "/api/videos",
                data={
                    "title": "Up Next Music",
                    "category": "Music",
                    "duration": "04:00",
                    "streamUrl": "https://cdn.example.com/upnext2.mp4",
                },
                headers=creator_headers,
            ).status_code
            == 201
        )
        create_resp = client.post(
            "/api/videos",
            data={"title": "Watch Target", "category": "Tech", "duration": "02:10"},
            files={"video": ("watch.mp4", b"VIDEO_BYTES", "video/mp4")},
            headers=creator_headers,
        )
        assert create_resp.status_code == 201, create_resp.text
        video_id = validate_post_output(create_resp.json()).id

        # Valid GET {id} input -> API call -> valid WatchVideoOutput
        watch_in = validate_get_by_id_input(video_id, count_view=True)
        resp = client.get(
            f"/api/videos/{watch_in.video_id}",
            params={"count_view": watch_in.count_view},
        )
        assert resp.status_code == 200, resp.text
        watch_out = validate_get_by_id_output(resp.json())
        assert watch_out.id == video_id
        assert watch_out.views == 1
        assert len(watch_out.upNext) >= 2

        # count_view=false preserves views and passes WatchVideoOutput validation
        no_inc_in = validate_get_by_id_input(video_id, count_view=False)
        resp2 = client.get(
            f"/api/videos/{no_inc_in.video_id}",
            params={"count_view": no_inc_in.count_view},
        )
        assert resp2.status_code == 200, resp2.text
        watch_out2 = validate_get_by_id_output(resp2.json())
        assert watch_out2.views == 1

        # Invalid input caught by input validator (raises ValidationError)
        _assert_raises_validation_error(validate_get_by_id_input, "   ")
        _assert_raises_validation_error(validate_get_by_id_input, "bad/id")

        # Non-existent ID returns 404
        missing_resp = client.get("/api/videos/vid-does-not-exist")
        assert missing_resp.status_code == 404, missing_resp.text

        # Invalid output caught by output validator (raises ValidationError)
        bad_watch_out = resp.json()
        del bad_watch_out["upNext"]
        _assert_raises_validation_error(validate_get_by_id_output, bad_watch_out)


def test_health_vote_comment_stream_and_delete() -> None:
    with _isolated_client() as client:
        health_resp = client.get("/health")
        assert health_resp.status_code == 200, health_resp.text
        assert health_resp.json()["status"] == "ok"
        assert health_resp.json()["dialect"] == "postgresql"

        _, headers_alice = _issue_user_headers("alice")
        _, headers_bob = _issue_user_headers("bob")
        headers_owner = _owner_headers()

        create_resp = client.post(
            "/api/videos",
            data={"title": "Range & Vote Test", "category": "Music", "duration": "00:45"},
            files={"video": ("clip.mp4", b"0123456789ABCDEF", "video/mp4")},
            headers=headers_alice,
        )
        assert create_resp.status_code == 201, create_resp.text
        video_id = create_resp.json()["id"]

        # Unauthenticated vote/comment/delete are rejected with 401
        assert client.post(f"/api/videos/{video_id}/vote", json={"action": "like"}).status_code == 401
        assert client.post(f"/api/videos/{video_id}/comments", json={"author": "X", "text": "No"}).status_code == 401
        assert client.delete(f"/api/videos/{video_id}").status_code == 401

        # Authenticated vote like / unlike (including floor at 0 via PostgreSQL GREATEST)
        assert client.post(
            f"/api/videos/{video_id}/vote", json={"action": "like"}, headers=headers_alice
        ).json() == {"likes": 1, "userVote": "like"}
        assert client.post(
            f"/api/videos/{video_id}/vote", json={"action": "unlike"}, headers=headers_alice
        ).json() == {"likes": 0, "userVote": None}
        assert client.post(
            f"/api/videos/{video_id}/vote", json={"action": "unlike"}, headers=headers_alice
        ).json() == {"likes": 0, "userVote": None}

        # Add comment and verify persistence on GET /api/videos/{id}
        comment_resp = client.post(
            f"/api/videos/{video_id}/comments",
            json={"author": "Alice", "text": "PostgreSQL persistence works!"},
            headers=headers_alice,
        )
        assert comment_resp.status_code == 201, comment_resp.text
        comment_id = comment_resp.json()["id"]
        watch_resp = client.get(f"/api/videos/{video_id}", params={"count_view": False})
        assert watch_resp.status_code == 200, watch_resp.text
        assert len(watch_resp.json()["comments"]) == 1
        assert watch_resp.json()["comments"][0]["text"] == "PostgreSQL persistence works!"

        # Single-owner authorization: Bob (non-owner) gets 403 deleting Alice's comment or video
        assert client.delete(
            f"/api/videos/{video_id}/comments/{comment_id}", headers=headers_bob
        ).status_code == 403
        assert client.delete(f"/api/videos/{video_id}", headers=headers_bob).status_code == 403

        # Byte-range stream remains public
        stream_resp = client.get(f"/api/videos/{video_id}/stream", headers={"Range": "bytes=0-3"})
        assert stream_resp.status_code == 206, stream_resp.text
        assert stream_resp.content == b"0123"
        assert stream_resp.headers["content-range"] == "bytes 0-3/16"

        # Single owner CAN delete Alice's comment and Alice's video (cascades comments and cleans up file)
        assert client.delete(
            f"/api/videos/{video_id}/comments/{comment_id}", headers=headers_owner
        ).status_code == 200
        del_resp = client.delete(f"/api/videos/{video_id}", headers=headers_owner)
        assert del_resp.status_code == 200, del_resp.text
        assert del_resp.json() == {"deleted": video_id}
        assert client.get(f"/api/videos/{video_id}").status_code == 404


def test_engagement_likes_comments_subscribes_and_views() -> None:
    with _isolated_client() as client:
        _, headers_a = _issue_user_headers("eng_alice")
        _, headers_b = _issue_user_headers("eng_bob")

        assert client.get("/api/engagement").status_code == 401

        # Upload two videos under the same channel
        v1_resp = client.post(
            "/api/videos",
            data={
                "title": "Postgres Engagement 1",
                "channel": "Creator Hub",
                "streamUrl": "https://cdn.example.com/v1.mp4",
            },
            headers=headers_a,
        )
        v2_resp = client.post(
            "/api/videos",
            data={
                "title": "Postgres Engagement 2",
                "channel": "Creator Hub",
                "streamUrl": "https://cdn.example.com/v2.mp4",
            },
            headers=headers_a,
        )
        assert v1_resp.status_code == 201 and v2_resp.status_code == 201
        v1_id = v1_resp.json()["id"]
        v2_id = v2_resp.json()["id"]

        # Views persist in PostgreSQL on watch
        assert client.get(f"/api/videos/{v1_id}").json()["views"] == 1
        assert client.get(f"/api/videos/{v1_id}").json()["views"] == 2
        listed = client.get("/api/videos", params={"search": "Postgres Engagement 1"}).json()
        assert listed["videos"][0]["views"] == 2

        # Client-tracked votes (like -> duplicate like -> dislike -> second client like -> undislike)
        r1 = client.post(f"/api/videos/{v1_id}/vote", json={"action": "like"}, headers=headers_a)
        assert r1.status_code == 200 and r1.json() == {"likes": 1, "userVote": "like"}

        r2 = client.post(f"/api/videos/{v1_id}/vote", json={"action": "like"}, headers=headers_a)
        assert r2.status_code == 200 and r2.json() == {"likes": 1, "userVote": "like"}

        r3 = client.post(f"/api/videos/{v1_id}/vote", json={"action": "dislike"}, headers=headers_a)
        assert r3.status_code == 200 and r3.json() == {"likes": 0, "userVote": "dislike"}

        r4 = client.post(f"/api/videos/{v1_id}/vote", json={"action": "like"}, headers=headers_b)
        assert r4.status_code == 200 and r4.json() == {"likes": 1, "userVote": "like"}

        # Subscriptions persist and sync across all videos of the channel
        sub_a = client.post(
            "/api/subscriptions",
            json={"channel": "Creator Hub", "action": "subscribe"},
            headers=headers_a,
        )
        assert sub_a.status_code == 200
        assert sub_a.json() == {"channel": "Creator Hub", "subscribers": 1, "subscribed": True}

        # Idempotent repeat subscribe by same client
        sub_a_repeat = client.post(
            "/api/subscriptions",
            json={"channel": "Creator Hub", "action": "subscribe"},
            headers=headers_a,
        )
        assert sub_a_repeat.json()["subscribers"] == 1

        # Second client subscribes
        sub_b = client.post(
            "/api/subscriptions",
            json={"channel": "Creator Hub", "action": "subscribe"},
            headers=headers_b,
        )
        assert sub_b.json() == {"channel": "Creator Hub", "subscribers": 2, "subscribed": True}

        # Newly uploaded video for Creator Hub inherits current channel subscriber count
        v3_resp = client.post(
            "/api/videos",
            data={
                "title": "Postgres Engagement 3",
                "channel": "Creator Hub",
                "streamUrl": "https://cdn.example.com/v3.mp4",
            },
            headers=headers_a,
        )
        assert v3_resp.status_code == 201
        assert v3_resp.json()["subscribers"] == 2

        # Engagement endpoint returns persisted votes and subscriptions per client
        eng_a = client.get("/api/engagement", headers=headers_a).json()
        assert eng_a == {"votes": {v1_id: "dislike"}, "subscriptions": ["Creator Hub"]}
        eng_b = client.get("/api/engagement", headers=headers_b).json()
        assert eng_b == {"votes": {v1_id: "like"}, "subscriptions": ["Creator Hub"]}

        # Undislike and unsubscribe update PostgreSQL accurately
        r5 = client.post(f"/api/videos/{v1_id}/vote", json={"action": "undislike"}, headers=headers_a)
        assert r5.json() == {"likes": 1, "userVote": None}
        unsub_a = client.post(
            "/api/subscriptions",
            json={"channel": "Creator Hub", "action": "unsubscribe"},
            headers=headers_a,
        )
        assert unsub_a.json() == {"channel": "Creator Hub", "subscribers": 1, "subscribed": False}

        # All videos on Creator Hub reflect 1 subscriber in PostgreSQL
        all_creator = client.get("/api/videos", params={"search": "Creator Hub"}).json()["videos"]
        assert {v["id"] for v in all_creator} == {v1_id, v2_id, v3_resp.json()["id"]}
        assert all(v["subscribers"] == 1 for v in all_creator)

        # Comments persist and appear on both list and watch endpoints
        c_resp = client.post(
            f"/api/videos/{v2_id}/comments",
            json={"author": "You", "text": "Saved to Postgres!"},
            headers=headers_a,
        )
        assert c_resp.status_code == 201
        v2_watch = client.get(f"/api/videos/{v2_id}", params={"count_view": False}).json()
        assert len(v2_watch["comments"]) == 1
        assert v2_watch["comments"][0]["text"] == "Saved to Postgres!"


def test_user_profile_and_delete_apis() -> None:
    with _isolated_client() as client:
        assert client.get("/api/profile").status_code == 401

        profile_user_id, headers = _issue_user_headers("profile-user-1")
        _, other_headers = _issue_user_headers("other-user")
        _, follower_headers = _issue_user_headers("follower-1")
        owner_headers = _owner_headers()

        # Default profile auto-provisions in PostgreSQL for the authenticated user
        prof_init = client.get("/api/profile", headers=headers)
        assert prof_init.status_code == 200, prof_init.text
        p0 = prof_init.json()
        assert p0["displayName"] == "profile-user-1"
        assert p0["handle"] == "@profile-user-1"
        assert p0["avatarLetter"] == "P"
        assert p0["subscribers"] == 0
        assert p0["videoCount"] == 0

        # Non-owner cannot inspect another user's profile via ?user_id=, while owner can
        assert client.get(f"/api/profile?user_id={profile_user_id}", headers=other_headers).status_code == 403
        assert client.get(f"/api/profile?user_id={profile_user_id}", headers=owner_headers).status_code == 200

        # Upload a video owned by another channel/client for like/save/subscribe tests
        other_resp = client.post(
            "/api/videos",
            data={
                "title": "Third Party Video",
                "channel": "Creator Channel",
                "duration": "02:00",
                "streamUrl": "https://cdn.example.com/other.mp4",
            },
            headers=other_headers,
        )
        assert other_resp.status_code == 201, other_resp.text
        other_id = other_resp.json()["id"]

        # Upload a video owned by this user
        up_resp = client.post(
            "/api/videos",
            data={
                "title": "Profile Owned Clip",
                "channel": "profile-user-1",
                "duration": "01:05",
            },
            files={"video": ("owned.mp4", b"PROFILE_VIDEO_BYTES", "video/mp4")},
            headers=headers,
        )
        assert up_resp.status_code == 201, up_resp.text
        owned_id = up_resp.json()["id"]

        # Save + like other video, subscribe to Creator Channel, and comment on owned video
        save_resp = client.post(
            f"/api/videos/{other_id}/save", json={"action": "save"}, headers=headers
        )
        assert save_resp.status_code == 200 and save_resp.json()["saved"] is True
        assert client.post(f"/api/videos/{other_id}/vote", json={"action": "like"}, headers=headers).json()["likes"] == 1
        assert client.post(
            "/api/subscriptions",
            json={"channel": "Creator Channel", "action": "subscribe"},
            headers=headers,
        ).json()["subscribers"] == 1
        # Another user subscribes to this profile's channel
        assert client.post(
            "/api/subscriptions",
            json={"channel": "profile-user-1", "action": "subscribe"},
            headers=follower_headers,
        ).json()["subscribers"] == 1
        comment_resp = client.post(
            f"/api/videos/{owned_id}/comments",
            json={"author": "profile-user-1", "text": "Comment to delete"},
            headers=headers,
        )
        assert comment_resp.status_code == 201
        comment_id = comment_resp.json()["id"]

        # Update profile via PUT /api/profile and verify channel migration on owned video
        upd_resp = client.put(
            "/api/profile",
            json={
                "displayName": "Studio Nova",
                "handle": "studionova",
                "bio": "Streaming architecture demos",
                "avatarColor": "linear-gradient(135deg, #10b981, #0ea5e9)",
            },
            headers=headers,
        )
        assert upd_resp.status_code == 200, upd_resp.text
        p1 = upd_resp.json()
        assert p1["displayName"] == "Studio Nova"
        assert p1["handle"] == "@studionova"
        assert p1["bio"] == "Streaming architecture demos"
        assert p1["avatarLetter"] == "S"
        assert p1["subscribers"] == 1
        assert p1["videoCount"] == 1
        assert p1["videos"][0]["channel"] == "Studio Nova"
        assert p1["videos"][0]["subscribers"] == 1
        assert [v["id"] for v in p1["likedVideos"]] == [other_id]
        assert [v["id"] for v in p1["savedVideos"]] == [other_id]
        assert p1["subscriptions"] == [{"channel": "Creator Channel", "subscribers": 1}]

        # Non-owner cannot delete comment, while author can
        assert client.delete(
            f"/api/videos/{owned_id}/comments/{comment_id}", headers=other_headers
        ).status_code == 403
        del_c = client.delete(f"/api/videos/{owned_id}/comments/{comment_id}", headers=headers)
        assert del_c.status_code == 200 and del_c.json() == {"deleted": comment_id}
        assert client.delete(
            f"/api/videos/{owned_id}/comments/{comment_id}", headers=headers
        ).status_code == 404
        assert client.get(f"/api/videos/{owned_id}", params={"count_view": False}).json()["comments"] == []

        # Non-owner cannot delete another user's profile
        assert client.delete(
            f"/api/profile?user_id={profile_user_id}&delete_videos=true",
            headers=other_headers,
        ).status_code == 403

        # Reset profile only (delete_videos=false): rolls back like + subscription, keeps owned video
        reset_resp = client.delete("/api/profile?delete_videos=false", headers=headers)
        assert reset_resp.status_code == 200
        assert reset_resp.json() == {
            "deleted": True,
            "clientId": profile_user_id,
            "deletedVideos": [],
        }
        assert client.get(f"/api/videos/{other_id}", params={"count_view": False}).json()["likes"] == 0
        assert client.get(f"/api/videos/{other_id}", params={"count_view": False}).json()["subscribers"] == 0
        assert client.get(f"/api/videos/{owned_id}", params={"count_view": False}).status_code == 200

        # Owner CAN delete another user's profile with delete_videos=true (cascades owned video too)
        del_full = client.delete(
            f"/api/profile?user_id={profile_user_id}&delete_videos=true",
            headers=owner_headers,
        )
        assert del_full.status_code == 200
        assert del_full.json()["deleted"] is True
        assert owned_id in del_full.json()["deletedVideos"]
        assert client.get(f"/api/videos/{owned_id}").status_code == 404


def test_database_and_request_timeouts() -> None:
    import asyncio
    from fastapi import FastAPI
    from sqlalchemy.exc import OperationalError

    orig_url = api.DATABASE_URL
    orig_req_timeout = api.REQUEST_TIMEOUT_SECONDS
    test_schema = f"streamflow_timeout_{uuid.uuid4().hex[:12]}"

    try:
        # 1) PostgreSQL statement_timeout cancels slow queries (50ms limit)
        api.configure_database(
            TEST_DATABASE_URL,
            schema=test_schema,
            statement_timeout_ms=50,
            lock_timeout_ms=50,
        )
        with api.get_engine().connect() as conn:
            assert conn.execute(text("SHOW statement_timeout")).scalar_one() == "50ms"
            assert conn.execute(text("SHOW lock_timeout")).scalar_one() == "50ms"
            try:
                conn.execute(text("SELECT pg_sleep(0.3)"))
                raise AssertionError("Expected OperationalError from PostgreSQL statement_timeout")
            except OperationalError:
                conn.rollback()

        # 2) Connection pool exhaustion returns HTTP 503 via pool_timeout
        api.configure_database(
            TEST_DATABASE_URL,
            schema=test_schema,
            pool_size=1,
            max_overflow=0,
            pool_timeout=0.1,
        )
        client = TestClient(api.app, raise_server_exceptions=False)
        with api.get_db() as held_db:
            held_db.execute(text("SELECT 1")).scalar_one()
            pool_resp = client.get("/health")
            assert pool_resp.status_code == 503
            assert "pool timed out" in pool_resp.json()["detail"].lower()

        # 3) Unreachable PostgreSQL host respects connect_timeout and returns 503/504
        api.configure_database(
            "postgresql+psycopg://postgres:postgres@127.0.0.1:5499/streamflow",
            connect_timeout=1,
        )
        down_resp = client.get("/health")
        assert down_resp.status_code in {503, 504}

        # 4) RequestTimeoutMiddleware returns 504 for slow handlers, while skipping /stream
        api.REQUEST_TIMEOUT_SECONDS = 0.05
        timeout_app = FastAPI()
        timeout_app.add_middleware(api.RequestTimeoutMiddleware)

        @timeout_app.get("/slow")
        async def slow_route():
            await asyncio.sleep(0.25)
            return {"ok": True}

        @timeout_app.get("/api/videos/v1/stream")
        async def stream_route():
            await asyncio.sleep(0.1)
            return {"streamed": True}

        with TestClient(timeout_app) as t_client:
            slow_resp = t_client.get("/slow")
            assert slow_resp.status_code == 504
            assert "timed out" in slow_resp.json()["detail"].lower()

            stream_resp = t_client.get("/api/videos/v1/stream")
            assert stream_resp.status_code == 200
            assert stream_resp.json() == {"streamed": True}
    finally:
        api.REQUEST_TIMEOUT_SECONDS = orig_req_timeout
        api.dispose_database()
        cleanup_engine = create_engine(api._normalize_database_url(TEST_DATABASE_URL), future=True)
        try:
            with cleanup_engine.begin() as conn:
                conn.execute(text(f'DROP SCHEMA IF EXISTS "{test_schema}" CASCADE'))
        finally:
            cleanup_engine.dispose()
        api.DATABASE_URL = orig_url


if __name__ == "__main__":
    tests = [
        test_get_videos_input_and_output,
        test_post_upload_video_input_and_output,
        test_get_video_by_id_input_and_output,
        test_health_vote_comment_stream_and_delete,
        test_engagement_likes_comments_subscribes_and_views,
        test_user_profile_and_delete_apis,
        test_database_and_request_timeouts,
    ]
    for test_fn in tests:
        test_fn()
        print(f"PASS: {test_fn.__name__}")
    print("ALL VALIDATION TESTS PASSED")
