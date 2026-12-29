"""FastAPI backend using persistent PostgreSQL storage (SQLAlchemy + psycopg) for Home, Upload, and Watch pages."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, FastAPI, File, Form, HTTPException, Query, Request, Response, UploadFile, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse

_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)
import auth
from pydantic import BaseModel
from sqlalchemy import (
    BigInteger,
    ForeignKey,
    Index,
    Text,
    and_,
    case,
    cast,
    create_engine,
    delete,
    event,
    func,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB, insert as pg_insert
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import OperationalError, TimeoutError as SQLAlchemyTimeoutError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship, sessionmaker

logger = logging.getLogger(__name__)
_ORIG_SUBPROCESS_RUN = subprocess.run

# ---------- Persistent PostgreSQL & Media Storage Configuration ----------

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DATABASE_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/streamflow"
MEDIA_DIR = Path(os.environ.get("MEDIA_DIR", str(BASE_DIR / "media")))
VIDEOS_DIR = MEDIA_DIR / "videos"
THUMBNAILS_DIR = MEDIA_DIR / "thumbnails"

ALLOWED_VIDEO_EXTENSIONS = {".mp4", ".webm", ".mov", ".mkv", ".avi", ".m4v"}
ALLOWED_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
ALLOWED_AUDIO_EXTENSIONS = {".mp3", ".aac", ".m4a", ".wav", ".ogg", ".opus", ".flac"}
CHUNK_SIZE = 1024 * 1024  # 1 MB read/stream buffer
CHUNKED_UPLOAD_DEFAULT_CHUNK_SIZE = max(
    64 * 1024, int(os.environ.get("CHUNKED_UPLOAD_CHUNK_SIZE", str(10 * 1024 * 1024)))
)
MIN_UPLOAD_CHUNK_SIZE = 1024
MAX_SINGLE_CHUNK_BYTES = max(
    CHUNKED_UPLOAD_DEFAULT_CHUNK_SIZE,
    int(os.environ.get("MAX_SINGLE_CHUNK_BYTES", str(90 * 1024 * 1024))),
)
MAX_UPLOAD_TOTAL_CHUNKS = max(100, int(os.environ.get("MAX_UPLOAD_TOTAL_CHUNKS", "20000")))
ASSEMBLE_COPY_BUFFER_BYTES = 8 * 1024 * 1024  # 8 MB streaming copy buffer for multi-GB assembly
SAFE_UPLOAD_ID_RE = re.compile(r"^upl-[a-f0-9]{10,32}$")
SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

RESOLUTION_PRESETS: Dict[str, int] = {
    "1080p": 1080,
    "720p": 720,
    "480p": 480,
    "360p": 360,
}
FFPROBE_TIMEOUT_SECONDS = max(2.0, float(os.environ.get("FFPROBE_TIMEOUT_SECONDS", "15")))
FFMPEG_TIMEOUT_SECONDS = max(5.0, float(os.environ.get("FFMPEG_TIMEOUT_SECONDS", "300")))

_TWO_TO_THREE_LANG = {
    "en": "eng",
    "hi": "hin",
    "es": "spa",
    "fr": "fra",
    "de": "deu",
    "ja": "jpn",
    "ko": "kor",
    "ta": "tam",
    "te": "tel",
    "pt": "por",
    "ru": "rus",
    "zh": "zho",
    "ar": "ara",
    "it": "ita",
    "bn": "ben",
    "mr": "mar",
}
_LANGUAGE_DISPLAY_NAMES = {
    "eng": "English",
    "hin": "Hindi",
    "spa": "Spanish",
    "fra": "French",
    "fre": "French",
    "deu": "German",
    "ger": "German",
    "jpn": "Japanese",
    "kor": "Korean",
    "tam": "Tamil",
    "tel": "Telugu",
    "por": "Portuguese",
    "rus": "Russian",
    "zho": "Chinese",
    "chi": "Chinese",
    "ara": "Arabic",
    "ita": "Italian",
    "ben": "Bengali",
    "mar": "Marathi",
    "und": "Default",
}

# ---------- Connection, Query & Request Timeouts ----------

DB_CONNECT_TIMEOUT = max(1, int(os.environ.get("DB_CONNECT_TIMEOUT", "10")))
DB_POOL_SIZE = max(1, int(os.environ.get("DB_POOL_SIZE", "10")))
DB_MAX_OVERFLOW = max(0, int(os.environ.get("DB_MAX_OVERFLOW", "20")))
DB_POOL_TIMEOUT = max(0.05, float(os.environ.get("DB_POOL_TIMEOUT", "15")))
DB_POOL_RECYCLE = max(30, int(os.environ.get("DB_POOL_RECYCLE", "1800")))
DB_STATEMENT_TIMEOUT_MS = max(0, int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", "15000")))
DB_LOCK_TIMEOUT_MS = max(0, int(os.environ.get("DB_LOCK_TIMEOUT_MS", "5000")))
DB_IDLE_TX_TIMEOUT_MS = max(0, int(os.environ.get("DB_IDLE_TX_TIMEOUT_MS", "30000")))

REQUEST_TIMEOUT_SECONDS = max(0.0, float(os.environ.get("REQUEST_TIMEOUT_SECONDS", "30")))
UPLOAD_TIMEOUT_SECONDS = max(0.0, float(os.environ.get("UPLOAD_TIMEOUT_SECONDS", "300")))
UPLOAD_CHUNK_TIMEOUT_SECONDS = max(
    0.05, float(os.environ.get("UPLOAD_CHUNK_TIMEOUT_SECONDS", "30"))
)
UVICORN_KEEP_ALIVE_TIMEOUT = max(1, int(os.environ.get("UVICORN_KEEP_ALIVE_TIMEOUT", "15")))
UVICORN_GRACEFUL_SHUTDOWN_TIMEOUT = max(
    1, int(os.environ.get("UVICORN_GRACEFUL_SHUTDOWN_TIMEOUT", "10"))
)


def _normalize_database_url(url: str) -> str:
    """Ensure PostgreSQL URLs default to the psycopg (v3) SQLAlchemy dialect."""
    cleaned = url.strip()
    if cleaned.startswith("postgres://"):
        return "postgresql+psycopg://" + cleaned[len("postgres://") :]
    if cleaned.startswith("postgresql://"):
        return "postgresql+psycopg://" + cleaned[len("postgresql://") :]
    return cleaned


DATABASE_URL = _normalize_database_url(os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL))


# ---------- SQLAlchemy ORM Models ----------


class Base(DeclarativeBase):
    pass


class AppMeta(Base):
    __tablename__ = "app_meta"

    key: Mapped[str] = mapped_column(Text, primary_key=True)
    value: Mapped[str] = mapped_column(Text, nullable=False)


class Video(Base):
    __tablename__ = "videos"
    __table_args__ = (
        Index("idx_videos_created_at", "created_at", postgresql_ops={"created_at": "DESC"}),
        Index("idx_videos_category", "category"),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    channel: Mapped[str] = mapped_column(
        Text, nullable=False, default="Your Channel", server_default="Your Channel"
    )
    subscribers: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    views: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)
    duration: Mapped[str] = mapped_column(Text, nullable=False, default="0:00", server_default="0:00")
    category: Mapped[str] = mapped_column(Text, nullable=False, default="Tech", server_default="Tech")
    tags: Mapped[List[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    visibility: Mapped[str] = mapped_column(
        Text, nullable=False, default="Public", server_default="Public"
    )
    thumbnail_path: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    thumbnail_url: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    accent_gradient: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="linear-gradient(135deg, #e11d48 0%, #2563eb 100%)",
        server_default="linear-gradient(135deg, #e11d48 0%, #2563eb 100%)",
    )
    file_path: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    remote_stream_url: Mapped[str] = mapped_column(
        Text, nullable=False, default="", server_default=""
    )
    likes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    owner_client_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    source_height: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    resolutions: Mapped[List[str]] = mapped_column(
        JSONB,
        nullable=False,
        default=lambda: ["original"],
        server_default=text("'[\"original\"]'::jsonb"),
    )
    audio_tracks: Mapped[List[Dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )

    comments: Mapped[List["Comment"]] = relationship(
        back_populates="video",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class Comment(Base):
    __tablename__ = "comments"
    __table_args__ = (
        Index(
            "idx_comments_video_id",
            "video_id",
            "created_at",
            postgresql_ops={"created_at": "DESC"},
        ),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    video_id: Mapped[str] = mapped_column(
        Text, ForeignKey("videos.id", ondelete="CASCADE"), nullable=False
    )
    author: Mapped[str] = mapped_column(Text, nullable=False, default="You", server_default="You")
    text: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_label: Mapped[str] = mapped_column(
        Text, nullable=False, default="Just now", server_default="Just now"
    )
    likes: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    owner_client_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    video: Mapped["Video"] = relationship(back_populates="comments")


class Channel(Base):
    __tablename__ = "channels"

    name: Mapped[str] = mapped_column(Text, primary_key=True)
    subscribers: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )


class Subscription(Base):
    __tablename__ = "subscriptions"

    client_id: Mapped[str] = mapped_column(Text, primary_key=True)
    channel: Mapped[str] = mapped_column(
        Text, ForeignKey("channels.name", ondelete="CASCADE"), primary_key=True
    )
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)


class VideoVote(Base):
    __tablename__ = "video_votes"

    client_id: Mapped[str] = mapped_column(Text, primary_key=True)
    video_id: Mapped[str] = mapped_column(
        Text, ForeignKey("videos.id", ondelete="CASCADE"), primary_key=True
    )
    vote: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[int] = mapped_column(BigInteger, nullable=False)


class UserProfile(Base):
    __tablename__ = "user_profiles"

    client_id: Mapped[str] = mapped_column(Text, primary_key=True)
    display_name: Mapped[str] = mapped_column(
        Text, nullable=False, default="Your Channel", server_default="Your Channel"
    )
    handle: Mapped[str] = mapped_column(
        Text, nullable=False, default="@yourchannel", server_default="@yourchannel"
    )
    bio: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    avatar_color: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="linear-gradient(135deg, #3b82f6, #8b5cf6)",
        server_default="linear-gradient(135deg, #3b82f6, #8b5cf6)",
    )
    saved_video_ids: Mapped[List[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    updated_at: Mapped[int] = mapped_column(BigInteger, nullable=False)


class UploadSession(Base):
    __tablename__ = "upload_sessions"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    owner_client_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    filename: Mapped[str] = mapped_column(Text, nullable=False)
    content_type: Mapped[str] = mapped_column(
        Text, nullable=False, default="video/mp4", server_default="video/mp4"
    )
    file_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chunk_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    total_chunks: Mapped[int] = mapped_column(BigInteger, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    category: Mapped[str] = mapped_column(Text, nullable=False, default="Tech", server_default="Tech")
    visibility: Mapped[str] = mapped_column(
        Text, nullable=False, default="Public", server_default="Public"
    )
    tags: Mapped[List[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    duration: Mapped[str] = mapped_column(Text, nullable=False, default="0:00", server_default="0:00")
    channel: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    thumbnail_path: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    status: Mapped[str] = mapped_column(
        Text, nullable=False, default="pending", server_default="pending"
    )
    video_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True, default=None)
    error: Mapped[Optional[str]] = mapped_column(Text, nullable=True, default=None)
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[int] = mapped_column(BigInteger, nullable=False)


# ---------- PostgreSQL Engine & Session Helpers ----------

_engine_lock = threading.Lock()
_engine: Optional[Engine] = None
_session_factory: Optional[sessionmaker[Session]] = None
_active_url: Optional[str] = None
_active_schema: Optional[str] = None


def _validate_schema_name(schema: Optional[str]) -> Optional[str]:
    if schema is None:
        return None
    if not SCHEMA_NAME_RE.match(schema):
        raise ValueError(f"Invalid PostgreSQL schema name: {schema!r}")
    return schema


def _build_engine_unlocked(
    database_url: str,
    schema: Optional[str] = None,
    *,
    connect_timeout: int = DB_CONNECT_TIMEOUT,
    pool_size: int = DB_POOL_SIZE,
    max_overflow: int = DB_MAX_OVERFLOW,
    pool_timeout: float = DB_POOL_TIMEOUT,
    pool_recycle: int = DB_POOL_RECYCLE,
    statement_timeout_ms: int = DB_STATEMENT_TIMEOUT_MS,
    lock_timeout_ms: int = DB_LOCK_TIMEOUT_MS,
    idle_tx_timeout_ms: int = DB_IDLE_TX_TIMEOUT_MS,
) -> Engine:
    new_engine = create_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        pool_recycle=pool_recycle,
        connect_args={"connect_timeout": int(connect_timeout)},
        future=True,
    )

    @event.listens_for(new_engine, "connect")
    def _configure_connection(dbapi_connection: Any, _connection_record: Any) -> None:
        # Commit immediately so pool rollback on return does not undo session settings.
        with dbapi_connection.cursor() as cur:
            if statement_timeout_ms > 0:
                cur.execute(f"SET statement_timeout = {int(statement_timeout_ms)}")
            if lock_timeout_ms > 0:
                cur.execute(f"SET lock_timeout = {int(lock_timeout_ms)}")
            if idle_tx_timeout_ms > 0:
                cur.execute(
                    f"SET idle_in_transaction_session_timeout = {int(idle_tx_timeout_ms)}"
                )
            if schema is not None:
                cur.execute(f'SET search_path TO "{schema}"')
        dbapi_connection.commit()

    return new_engine


def configure_database(
    database_url: Optional[str] = None,
    schema: Optional[str] = None,
    *,
    connect_timeout: Optional[int] = None,
    pool_size: Optional[int] = None,
    max_overflow: Optional[int] = None,
    pool_timeout: Optional[float] = None,
    pool_recycle: Optional[int] = None,
    statement_timeout_ms: Optional[int] = None,
    lock_timeout_ms: Optional[int] = None,
    idle_tx_timeout_ms: Optional[int] = None,
) -> Engine:
    """Configure or reconfigure the module-level SQLAlchemy engine and session pool."""
    global DATABASE_URL, _engine, _session_factory, _active_url, _active_schema

    target_url = _normalize_database_url(database_url or DATABASE_URL)
    valid_schema = _validate_schema_name(schema)

    with _engine_lock:
        if _engine is not None:
            _engine.dispose()
        DATABASE_URL = target_url
        _active_url = target_url
        _active_schema = valid_schema
        auth.configure_database(target_url, schema=valid_schema)
        _engine = _build_engine_unlocked(
            target_url,
            valid_schema,
            connect_timeout=DB_CONNECT_TIMEOUT if connect_timeout is None else connect_timeout,
            pool_size=DB_POOL_SIZE if pool_size is None else pool_size,
            max_overflow=DB_MAX_OVERFLOW if max_overflow is None else max_overflow,
            pool_timeout=DB_POOL_TIMEOUT if pool_timeout is None else pool_timeout,
            pool_recycle=DB_POOL_RECYCLE if pool_recycle is None else pool_recycle,
            statement_timeout_ms=(
                DB_STATEMENT_TIMEOUT_MS if statement_timeout_ms is None else statement_timeout_ms
            ),
            lock_timeout_ms=DB_LOCK_TIMEOUT_MS if lock_timeout_ms is None else lock_timeout_ms,
            idle_tx_timeout_ms=(
                DB_IDLE_TX_TIMEOUT_MS if idle_tx_timeout_ms is None else idle_tx_timeout_ms
            ),
        )
        _session_factory = sessionmaker(
            bind=_engine,
            autoflush=False,
            expire_on_commit=False,
        )
        return _engine


def dispose_database() -> None:
    """Dispose the active SQLAlchemy engine and clear pooled connections."""
    global _engine, _session_factory, _active_url, _active_schema

    with _engine_lock:
        if _engine is not None:
            _engine.dispose()
        _engine = None
        _session_factory = None
        _active_url = None
        _active_schema = None
    auth.dispose_database()


def get_engine() -> Engine:
    """Return the active SQLAlchemy engine, rebuilding it if DATABASE_URL changed."""
    global _engine, _session_factory, _active_url, _active_schema

    target_url = _normalize_database_url(DATABASE_URL)
    with _engine_lock:
        if _engine is None or _active_url != target_url:
            if _engine is not None:
                _engine.dispose()
                _active_schema = None
            _active_url = target_url
            _engine = _build_engine_unlocked(target_url, _active_schema)
            _session_factory = sessionmaker(
                bind=_engine,
                autoflush=False,
                expire_on_commit=False,
            )
        return _engine


@contextmanager
def get_db() -> Iterator[Session]:
    """Open a PostgreSQL SQLAlchemy session with commit/rollback handling."""
    get_engine()
    assert _session_factory is not None
    session = _session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def init_db(database_url: Optional[str] = None, schema: Optional[str] = None) -> None:
    """Create media directories, PostgreSQL tables, and indexes."""
    VIDEOS_DIR.mkdir(parents=True, exist_ok=True)
    THUMBNAILS_DIR.mkdir(parents=True, exist_ok=True)

    if database_url is not None or schema is not None:
        engine = configure_database(database_url, schema=schema)
    else:
        engine = get_engine()

    if _active_schema is not None:
        with engine.begin() as conn:
            conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{_active_schema}"'))

    Base.metadata.create_all(bind=engine)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE videos ADD COLUMN IF NOT EXISTS owner_client_id TEXT"))
        conn.execute(text("ALTER TABLE comments ADD COLUMN IF NOT EXISTS owner_client_id TEXT"))
        conn.execute(
            text("ALTER TABLE videos ADD COLUMN IF NOT EXISTS source_height BIGINT NOT NULL DEFAULT 0")
        )
        conn.execute(
            text(
                "ALTER TABLE videos ADD COLUMN IF NOT EXISTS resolutions JSONB NOT NULL DEFAULT '[\"original\"]'::jsonb"
            )
        )
        conn.execute(
            text(
                "ALTER TABLE videos ADD COLUMN IF NOT EXISTS audio_tracks JSONB NOT NULL DEFAULT '[]'::jsonb"
            )
        )
        conn.execute(text("ALTER TABLE upload_sessions ADD COLUMN IF NOT EXISTS error TEXT"))
        conn.execute(text("ALTER TABLE videos ALTER COLUMN subscribers SET DEFAULT 0"))
        conn.execute(text("ALTER TABLE channels ALTER COLUMN subscribers SET DEFAULT 0"))
    auth.init_auth_db()

    with get_db() as db:
        # Ensure channel rows exist and sync counts from PostgreSQL subscriptions.
        db.execute(
            text(
                """
                INSERT INTO channels (name, subscribers)
                SELECT DISTINCT channel, 0
                FROM videos
                ON CONFLICT (name) DO NOTHING
                """
            )
        )
        db.execute(
            text(
                """
                UPDATE channels c
                SET subscribers = COALESCE(s.cnt, 0)
                FROM (
                    SELECT ch.name, COUNT(sub.client_id)::bigint AS cnt
                    FROM channels ch
                    LEFT JOIN subscriptions sub ON sub.channel = ch.name
                    GROUP BY ch.name
                ) s
                WHERE c.name = s.name
                """
            )
        )
        db.execute(
            text(
                """
                UPDATE videos v
                SET subscribers = c.subscribers
                FROM channels c
                WHERE v.channel = c.name AND v.subscribers <> c.subscribers
                """
            )
        )

    recover_interrupted_upload_sessions()


def recover_interrupted_upload_sessions() -> Dict[str, Any]:
    """Recover upload sessions left in 'assembling' state after restart and clean partial files."""
    active_ids = _list_active_assembly_ids()
    cleaned_partial = _cleanup_partial_assemble_files(active_upload_ids=active_ids)

    recovered_pending: List[str] = []
    marked_failed: List[str] = []
    now_ms = int(time.time() * 1000)

    with get_db() as db:
        stuck_rows = db.scalars(
            select(UploadSession)
            .where(UploadSession.status == "assembling")
            .order_by(UploadSession.created_at.asc())
            .with_for_update()
        ).all()

        for session_row in stuck_rows:
            if session_row.id in active_ids:
                continue
            total_chunks = int(session_row.total_chunks)
            received = _list_received_chunk_indices(session_row.id)
            chunks_complete = (
                len(received) == total_chunks
                and received == list(range(total_chunks))
                and sum(
                    _chunk_file_path(session_row.id, idx).stat().st_size
                    for idx in received
                    if _chunk_file_path(session_row.id, idx).is_file()
                )
                == int(session_row.file_size)
            )
            if chunks_complete:
                session_row.status = "pending"
                session_row.error = None
                session_row.updated_at = now_ms
                recovered_pending.append(session_row.id)
                logger.warning(
                    "Recovered interrupted assembling upload session %s back to pending.",
                    session_row.id,
                )
            else:
                session_row.status = "failed"
                session_row.error = (
                    "Upload assembly was interrupted by a server restart and staged chunks are incomplete."
                )
                session_row.updated_at = now_ms
                marked_failed.append(session_row.id)
                logger.warning(
                    "Marked interrupted assembling upload session %s as failed due to incomplete chunks.",
                    session_row.id,
                )

    return {
        "cleanedPartialFiles": cleaned_partial,
        "recoveredToPending": recovered_pending,
        "markedFailed": marked_failed,
    }


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _row_to_comment(row: Comment) -> Dict[str, Any]:
    return {
        "id": row.id,
        "author": row.author,
        "text": row.text,
        "createdAt": row.created_label,
        "likes": row.likes,
        "ownerClientId": row.owner_client_id,
    }


def _request_base_url(request: Request) -> str:
    """Resolve client-facing base URL, honoring X-Forwarded-* proxy headers."""
    return auth.request_base_url(request)


def _row_to_video(
    row: Video,
    request: Request,
    comments: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Convert a SQLAlchemy Video model into the JSON payload expected by the React UI."""
    base = _request_base_url(request)
    video_id = row.id

    stream_url = row.remote_stream_url
    if row.file_path:
        stream_url = f"{base}/api/videos/{video_id}/stream"

    thumb_url = row.thumbnail_url
    if row.thumbnail_path:
        thumb_url = f"{base}/api/videos/{video_id}/thumbnail"

    raw_tags = row.tags
    if isinstance(raw_tags, list):
        tags = raw_tags
    elif isinstance(raw_tags, str) and raw_tags:
        try:
            tags = json.loads(raw_tags)
        except json.JSONDecodeError:
            tags = []
    else:
        tags = []

    raw_audio_tracks = row.audio_tracks
    audio_tracks = raw_audio_tracks if isinstance(raw_audio_tracks, list) else []
    raw_resolutions = row.resolutions
    resolutions = (
        raw_resolutions
        if isinstance(raw_resolutions, list) and raw_resolutions
        else ["original"]
    )

    return {
        "id": video_id,
        "title": row.title,
        "description": row.description,
        "channel": row.channel,
        "subscribers": row.subscribers,
        "views": row.views,
        "createdAt": row.created_at,
        "duration": row.duration,
        "category": row.category,
        "tags": tags,
        "visibility": row.visibility,
        "thumbnailUrl": thumb_url,
        "accentGradient": row.accent_gradient,
        "streamUrl": stream_url,
        "likes": row.likes,
        "ownerClientId": row.owner_client_id,
        "sourceHeight": int(row.source_height or 0),
        "resolutions": resolutions,
        "audioTracks": audio_tracks,
        "comments": comments if comments is not None else [],
    }


def _fetch_comments_by_video(
    db: Session, video_ids: List[str]
) -> Dict[str, List[Dict[str, Any]]]:
    if not video_ids:
        return {}
    rows = db.scalars(
        select(Comment)
        .where(Comment.video_id.in_(video_ids))
        .order_by(Comment.created_at.desc())
    ).all()

    grouped: Dict[str, List[Dict[str, Any]]] = {vid: [] for vid in video_ids}
    for r in rows:
        grouped.setdefault(r.video_id, []).append(_row_to_comment(r))
    return grouped


def _resolve_client_id(request: Request) -> Optional[str]:
    raw = (request.headers.get("x-client-id") or "").strip()
    return raw[:128] if raw else None


def _ensure_channel(
    db: Session, channel_name: str, default_subscribers: int = 0
) -> Channel:
    channel_row = db.scalar(
        select(Channel).where(Channel.name == channel_name).with_for_update()
    )
    if channel_row is not None:
        return channel_row

    actual_subs = int(
        db.scalar(
            select(func.count())
            .select_from(Subscription)
            .where(Subscription.channel == channel_name)
        )
        or default_subscribers
    )
    db.execute(
        pg_insert(Channel)
        .values(name=channel_name, subscribers=actual_subs)
        .on_conflict_do_nothing(index_elements=["name"])
    )
    channel_row = db.scalar(
        select(Channel).where(Channel.name == channel_name).with_for_update()
    )
    assert channel_row is not None
    return channel_row


def _sync_channel_subscribers(db: Session, channel_name: str) -> int:
    """Recompute a channel's subscriber count from PostgreSQL subscriptions and sync videos."""
    channel_row = _ensure_channel(db, channel_name, default_subscribers=0)
    actual_count = int(
        db.scalar(
            select(func.count())
            .select_from(Subscription)
            .where(Subscription.channel == channel_name)
        )
        or 0
    )
    channel_row.subscribers = actual_count
    db.execute(
        update(Video)
        .where(Video.channel == channel_name)
        .values(subscribers=actual_count)
    )
    return actual_count


def _upsert_vote(
    db: Session, client_id: str, video_id: str, vote: str, updated_at: int
) -> None:
    db.execute(
        pg_insert(VideoVote)
        .values(
            client_id=client_id,
            video_id=video_id,
            vote=vote,
            updated_at=updated_at,
        )
        .on_conflict_do_update(
            index_elements=["client_id", "video_id"],
            set_={"vote": vote, "updated_at": updated_at},
        )
    )


DEFAULT_AVATAR_COLOR = "linear-gradient(135deg, #3b82f6, #8b5cf6)"


def _ensure_profile(
    db: Session,
    client_id: str,
    *,
    default_display_name: str = "Your Channel",
    default_handle: Optional[str] = None,
) -> UserProfile:
    profile = db.scalar(
        select(UserProfile).where(UserProfile.client_id == client_id).with_for_update()
    )
    if profile is not None:
        _ensure_channel(db, profile.display_name, default_subscribers=0)
        return profile

    clean_name = default_display_name.strip() or "Your Channel"
    clean_handle = (
        default_handle.strip()
        if default_handle and default_handle.strip()
        else f"@{re.sub(r'[^a-zA-Z0-9_.-]+', '', clean_name.lower()) or 'yourchannel'}"
    )
    if not clean_handle.startswith("@"):
        clean_handle = f"@{clean_handle}"

    now_ms = int(time.time() * 1000)
    db.execute(
        pg_insert(UserProfile)
        .values(
            client_id=client_id,
            display_name=clean_name,
            handle=clean_handle,
            bio="",
            avatar_color=DEFAULT_AVATAR_COLOR,
            saved_video_ids=[],
            updated_at=now_ms,
        )
        .on_conflict_do_nothing(index_elements=["client_id"])
    )
    profile = db.scalar(
        select(UserProfile).where(UserProfile.client_id == client_id).with_for_update()
    )
    assert profile is not None
    _ensure_channel(db, profile.display_name, default_subscribers=0)
    return profile


def _build_profile_payload(
    db: Session,
    profile: UserProfile,
    request: Request,
    *,
    avatar_url: Optional[str] = None,
) -> Dict[str, Any]:
    subscriber_count = _sync_channel_subscribers(db, profile.display_name)

    user_videos = db.scalars(
        select(Video)
        .where(
            or_(
                Video.owner_client_id == profile.client_id,
                Video.channel == profile.display_name,
            )
        )
        .order_by(Video.created_at.desc())
    ).all()

    liked_videos = db.scalars(
        select(Video)
        .join(VideoVote, VideoVote.video_id == Video.id)
        .where(VideoVote.client_id == profile.client_id, VideoVote.vote == "like")
        .order_by(VideoVote.updated_at.desc())
    ).all()

    raw_saved = [vid for vid in (profile.saved_video_ids or []) if isinstance(vid, str)]
    saved_map: Dict[str, Video] = {}
    if raw_saved:
        saved_rows = db.scalars(select(Video).where(Video.id.in_(raw_saved))).all()
        saved_map = {v.id: v for v in saved_rows}
    ordered_saved = [saved_map[vid] for vid in raw_saved if vid in saved_map]

    all_video_ids = list(
        {v.id for v in user_videos}
        | {v.id for v in liked_videos}
        | {v.id for v in ordered_saved}
    )
    comments_map = _fetch_comments_by_video(db, all_video_ids)

    sub_rows = db.execute(
        select(Channel.name, Channel.subscribers)
        .join(Subscription, Subscription.channel == Channel.name)
        .where(Subscription.client_id == profile.client_id)
        .order_by(Subscription.created_at.asc())
    ).all()

    return {
        "clientId": profile.client_id,
        "displayName": profile.display_name,
        "handle": profile.handle,
        "bio": profile.bio,
        "avatarColor": profile.avatar_color,
        "avatarLetter": (profile.display_name[:1] or "Y").upper(),
        "avatarUrl": auth.resolve_avatar_url(avatar_url, request=request),
        "subscribers": subscriber_count,
        "videoCount": len(user_videos),
        "totalViews": sum(v.views for v in user_videos),
        "totalLikes": sum(v.likes for v in user_videos),
        "videos": [
            _row_to_video(v, request, comments_map.get(v.id, []))
            for v in user_videos
        ],
        "likedVideos": [
            _row_to_video(v, request, comments_map.get(v.id, []))
            for v in liked_videos
        ],
        "savedVideos": [
            _row_to_video(v, request, comments_map.get(v.id, []))
            for v in ordered_saved
        ],
        "savedVideoIds": [v.id for v in ordered_saved],
        "subscriptions": [
            {"channel": name, "subscribers": subs} for name, subs in sub_rows
        ],
    }


def _iter_file_range(file_path: Path, start: int, end: int):
    with file_path.open("rb") as fh:
        fh.seek(start)
        remaining = end - start + 1
        while remaining > 0:
            chunk = fh.read(min(CHUNK_SIZE, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
            yield chunk


# ---------- FFmpeg / FFprobe Media Helpers ----------

_variant_locks_guard = threading.Lock()
_variant_locks: Dict[str, threading.Lock] = {}


def _variants_dir(video_id: str) -> Path:
    return MEDIA_DIR / "variants" / video_id


def _clear_video_variants(video_id: str) -> None:
    shutil.rmtree(_variants_dir(video_id), ignore_errors=True)


def _get_variant_lock(cache_key: str) -> threading.Lock:
    with _variant_locks_guard:
        lock = _variant_locks.get(cache_key)
        if lock is None:
            lock = threading.Lock()
            _variant_locks[cache_key] = lock
        return lock


def _get_ffmpeg_bin() -> Optional[str]:
    env_bin = (os.environ.get("FFMPEG_BIN") or "").strip()
    if env_bin:
        return env_bin if Path(env_bin).exists() or shutil.which(env_bin) else None
    return shutil.which("ffmpeg")


def _get_ffprobe_bin() -> Optional[str]:
    env_bin = (os.environ.get("FFPROBE_BIN") or "").strip()
    if env_bin:
        return env_bin if Path(env_bin).exists() or shutil.which(env_bin) else None
    return shutil.which("ffprobe")


def _normalize_lang_code(raw: Optional[str]) -> str:
    cleaned = re.sub(r"[^a-zA-Z]", "", (raw or "").strip()).lower()
    if not cleaned:
        return "und"
    if cleaned in _TWO_TO_THREE_LANG:
        return _TWO_TO_THREE_LANG[cleaned]
    if len(cleaned) > 3:
        for code, display in _LANGUAGE_DISPLAY_NAMES.items():
            if display.lower() == cleaned:
                return code
        return cleaned[:3]
    return cleaned


def _format_audio_label(lang_code: str, title: Optional[str], index: int) -> str:
    lang_name = _LANGUAGE_DISPLAY_NAMES.get(lang_code) or lang_code.upper()
    clean_title = (title or "").strip()
    if lang_code == "und" and not clean_title:
        return f"Audio Track {index + 1}"
    if clean_title and clean_title.lower() != lang_name.lower():
        if lang_code == "und":
            return clean_title
        return f"{lang_name} ({clean_title})"
    return lang_name


def _format_seconds_as_duration(seconds: float) -> str:
    total = max(0, int(round(seconds)))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes}:{secs:02d}"


def _available_resolutions_for_height(source_height: int) -> List[str]:
    resolutions = ["original"]
    if source_height <= 0:
        return resolutions
    ceiling = max(source_height, 360)
    for label, height in RESOLUTION_PRESETS.items():
        if height <= ceiling:
            resolutions.append(label)
    return resolutions


def _probe_media_metadata(
    file_path: Path,
    *,
    should_abort: Optional[Callable[[], bool]] = None,
) -> Dict[str, Any]:
    """Inspect video resolution, duration, and audio tracks using ffprobe."""
    default_payload: Dict[str, Any] = {
        "sourceHeight": 0,
        "duration": None,
        "resolutions": ["original"],
        "audioTracks": [],
    }
    ffprobe_bin = _get_ffprobe_bin()
    if not ffprobe_bin or not file_path.exists():
        return default_payload

    cmd = [
        ffprobe_bin,
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_streams",
        "-show_format",
        str(file_path),
    ]
    stdout_text = ""
    returncode = 1

    try:
        if should_abort is None or subprocess.run is not _ORIG_SUBPROCESS_RUN:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=FFPROBE_TIMEOUT_SECONDS,
                check=False,
            )
            if should_abort is not None and should_abort():
                raise HTTPException(status_code=409, detail="Upload session was aborted.")
            returncode = proc.returncode
            stdout_text = proc.stdout or ""
        else:
            with tempfile.TemporaryFile() as out_f, tempfile.TemporaryFile() as err_f:
                proc = subprocess.Popen(cmd, stdout=out_f, stderr=err_f)
                deadline = time.monotonic() + FFPROBE_TIMEOUT_SECONDS
                while True:
                    if should_abort():
                        proc.kill()
                        proc.wait()
                        raise HTTPException(
                            status_code=409, detail="Upload session was aborted."
                        )
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        proc.kill()
                        proc.wait()
                        return default_payload
                    try:
                        proc.wait(timeout=min(0.05, remaining))
                        break
                    except subprocess.TimeoutExpired:
                        continue
                out_f.seek(0)
                stdout_text = out_f.read().decode("utf-8", errors="replace")
                if not stdout_text and isinstance(getattr(proc, "stdout", None), (str, bytes)):
                    raw_out = getattr(proc, "stdout")
                    stdout_text = (
                        raw_out.decode("utf-8", errors="replace")
                        if isinstance(raw_out, bytes)
                        else raw_out
                    )
                returncode = int(proc.returncode or 0)
    except HTTPException:
        raise
    except (subprocess.SubprocessError, OSError):
        return default_payload

    if returncode != 0 or not stdout_text:
        return default_payload

    try:
        info = json.loads(stdout_text)
    except json.JSONDecodeError:
        return default_payload

    streams = info.get("streams") or []
    source_height = 0
    audio_tracks: List[Dict[str, Any]] = []
    audio_idx = 0

    for stream in streams:
        codec_type = stream.get("codec_type")
        if codec_type == "video" and source_height == 0:
            try:
                source_height = max(0, int(stream.get("height") or 0))
            except (TypeError, ValueError):
                source_height = 0
        elif codec_type == "audio":
            tags = stream.get("tags") or {}
            disposition = stream.get("disposition") or {}
            lang_code = _normalize_lang_code(tags.get("language"))
            title = (tags.get("title") or "").strip()
            audio_tracks.append(
                {
                    "index": audio_idx,
                    "streamIndex": int(stream.get("index", audio_idx)),
                    "language": lang_code,
                    "label": _format_audio_label(lang_code, title, audio_idx),
                    "title": title,
                    "codec": str(stream.get("codec_name") or ""),
                    "channels": int(stream.get("channels") or 0),
                    "default": bool(disposition.get("default")) or audio_idx == 0,
                }
            )
            audio_idx += 1

    probed_duration: Optional[str] = None
    raw_dur = (info.get("format") or {}).get("duration")
    if raw_dur is not None:
        try:
            dur_float = float(raw_dur)
            if dur_float > 0:
                probed_duration = _format_seconds_as_duration(dur_float)
        except (TypeError, ValueError):
            probed_duration = None

    return {
        "sourceHeight": source_height,
        "duration": probed_duration,
        "resolutions": _available_resolutions_for_height(source_height),
        "audioTracks": audio_tracks,
    }


def _resolve_audio_track_index(
    audio_tracks: List[Dict[str, Any]],
    audio: Optional[int],
    lang: Optional[str],
) -> Optional[int]:
    if lang is not None and lang.strip():
        raw_q = lang.strip().lower()
        norm_q = _normalize_lang_code(raw_q)
        for track in audio_tracks:
            t_lang = str(track.get("language") or "").lower()
            t_label = str(track.get("label") or "").lower()
            t_title = str(track.get("title") or "").lower()
            if raw_q in {t_lang, t_label, t_title} or norm_q == t_lang:
                return int(track["index"])
        raise HTTPException(
            status_code=400,
            detail=f"Audio language '{lang.strip()}' not found in this video.",
        )

    if audio is not None:
        if not audio_tracks:
            if audio == 0:
                return None
            raise HTTPException(status_code=400, detail="No audio tracks available to select.")
        if audio < 0 or audio >= len(audio_tracks):
            raise HTTPException(
                status_code=400,
                detail=f"Audio track index {audio} is out of range (0..{len(audio_tracks) - 1}).",
            )
        return int(audio)

    return None


def _run_ffmpeg(args: List[str], *, error_prefix: str) -> None:
    ffmpeg_bin = _get_ffmpeg_bin()
    if not ffmpeg_bin:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="FFmpeg is not installed on the server.",
        )

    cmd = [ffmpeg_bin, "-y", "-hide_banner", "-loglevel", "error", *args]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=FFMPEG_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"{error_prefix} timed out.",
        ) from exc
    except OSError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"{error_prefix}: {exc}",
        ) from exc

    if proc.returncode != 0:
        err_msg = (proc.stderr or "").strip() or f"exit code {proc.returncode}"
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"{error_prefix}: {err_msg[:300]}",
        )


def _transcode_or_remux_variant(
    source_path: Path,
    video_id: str,
    quality: str,
    audio_idx: Optional[int],
) -> Path:
    """Create (or reuse cached) resolution / audio-track MP4 variant using FFmpeg."""
    out_dir = _variants_dir(video_id)
    out_dir.mkdir(parents=True, exist_ok=True)
    audio_tag = f"a{audio_idx}" if audio_idx is not None else "adef"
    target_path = out_dir / f"{quality}_{audio_tag}.mp4"

    source_mtime = source_path.stat().st_mtime
    if (
        target_path.exists()
        and target_path.stat().st_size > 0
        and target_path.stat().st_mtime >= source_mtime
    ):
        return target_path

    lock = _get_variant_lock(f"{video_id}:{quality}:{audio_tag}")
    with lock:
        if (
            target_path.exists()
            and target_path.stat().st_size > 0
            and target_path.stat().st_mtime >= source_mtime
        ):
            return target_path

        tmp_out = out_dir / f"{quality}_{audio_tag}.{uuid.uuid4().hex[:8]}.tmp.mp4"
        audio_map = ["-map", f"0:a:{audio_idx}"] if audio_idx is not None else ["-map", "0:a:0?"]

        try:
            if quality == "original":
                try:
                    _run_ffmpeg(
                        [
                            "-i",
                            str(source_path),
                            "-map",
                            "0:v:0",
                            *audio_map,
                            "-sn",
                            "-dn",
                            "-c:v",
                            "copy",
                            "-c:a",
                            "aac",
                            "-movflags",
                            "+faststart",
                            str(tmp_out),
                        ],
                        error_prefix="FFmpeg audio remux failed",
                    )
                except HTTPException as exc:
                    if exc.status_code != status.HTTP_502_BAD_GATEWAY:
                        raise
                    tmp_out.unlink(missing_ok=True)
                    _run_ffmpeg(
                        [
                            "-i",
                            str(source_path),
                            "-map",
                            "0:v:0",
                            *audio_map,
                            "-sn",
                            "-dn",
                            "-c:v",
                            "libx264",
                            "-preset",
                            "veryfast",
                            "-crf",
                            "23",
                            "-pix_fmt",
                            "yuv420p",
                            "-c:a",
                            "aac",
                            "-movflags",
                            "+faststart",
                            str(tmp_out),
                        ],
                        error_prefix="FFmpeg audio transcode failed",
                    )
            else:
                target_h = RESOLUTION_PRESETS[quality]
                _run_ffmpeg(
                    [
                        "-i",
                        str(source_path),
                        "-map",
                        "0:v:0",
                        *audio_map,
                        "-sn",
                        "-dn",
                        "-vf",
                        f"scale=-2:{target_h}",
                        "-c:v",
                        "libx264",
                        "-preset",
                        "veryfast",
                        "-crf",
                        "23",
                        "-pix_fmt",
                        "yuv420p",
                        "-c:a",
                        "aac",
                        "-movflags",
                        "+faststart",
                        str(tmp_out),
                    ],
                    error_prefix=f"FFmpeg {quality} transcode failed",
                )

            os.replace(tmp_out, target_path)
            return target_path
        except Exception:
            tmp_out.unlink(missing_ok=True)
            raise


def _mux_audio_track_ffmpeg(
    source_path: Path,
    audio_path: Path,
    video_id: str,
    language: str,
    title: str,
    existing_audio_count: int,
) -> Path:
    """Mux an uploaded audio track into the video container using FFmpeg."""
    lang_code = _normalize_lang_code(language)
    clean_title = title.strip()
    dest_path = VIDEOS_DIR / f"{video_id}.mp4"
    tmp_out = VIDEOS_DIR / f"{video_id}.mux.{uuid.uuid4().hex[:8]}.mp4"

    meta_args = [
        f"-metadata:s:a:{existing_audio_count}",
        f"language={lang_code}",
    ]
    if clean_title:
        meta_args.extend(
            [f"-metadata:s:a:{existing_audio_count}", f"title={clean_title}"]
        )

    try:
        try:
            _run_ffmpeg(
                [
                    "-i",
                    str(source_path),
                    "-i",
                    str(audio_path),
                    "-map",
                    "0:v:0",
                    "-map",
                    "0:a?",
                    "-map",
                    "1:a:0",
                    "-sn",
                    "-dn",
                    "-c:v",
                    "copy",
                    "-c:a",
                    "aac",
                    *meta_args,
                    "-movflags",
                    "+faststart",
                    str(tmp_out),
                ],
                error_prefix="FFmpeg audio track mux failed",
            )
        except HTTPException as exc:
            if exc.status_code != status.HTTP_502_BAD_GATEWAY:
                raise
            tmp_out.unlink(missing_ok=True)
            _run_ffmpeg(
                [
                    "-i",
                    str(source_path),
                    "-i",
                    str(audio_path),
                    "-map",
                    "0:v:0",
                    "-map",
                    "0:a?",
                    "-map",
                    "1:a:0",
                    "-sn",
                    "-dn",
                    "-c:v",
                    "libx264",
                    "-preset",
                    "veryfast",
                    "-crf",
                    "23",
                    "-pix_fmt",
                    "yuv420p",
                    "-c:a",
                    "aac",
                    *meta_args,
                    "-movflags",
                    "+faststart",
                    str(tmp_out),
                ],
                error_prefix="FFmpeg audio track mux failed",
            )

        os.replace(tmp_out, dest_path)
        if source_path.resolve() != dest_path.resolve():
            source_path.unlink(missing_ok=True)
        _clear_video_variants(video_id)
        return dest_path
    except Exception:
        tmp_out.unlink(missing_ok=True)
        raise


# ---------- Pydantic Schemas ----------


class CommentCreate(BaseModel):
    author: Optional[str] = None
    text: str


class VoteRequest(BaseModel):
    action: str = "like"  # "like" | "unlike" | "dislike" | "undislike"


class SubscriptionRequest(BaseModel):
    channel: str
    action: str = "subscribe"  # "subscribe" | "unsubscribe"


class ProfileUpdate(BaseModel):
    displayName: Optional[str] = None
    handle: Optional[str] = None
    bio: Optional[str] = None
    avatarColor: Optional[str] = None


class SaveVideoRequest(BaseModel):
    action: str = "toggle"  # "toggle" | "save" | "unsave"


# ---------- FastAPI App ----------


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    try:
        yield
    finally:
        dispose_database()


class RequestTimeoutMiddleware:
    """Pure ASGI middleware enforcing request timeouts without buffering streams."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        method = scope.get("method", "GET").upper()
        if path.endswith("/stream") and method in {"GET", "HEAD"}:
            await self.app(scope, receive, send)
            return

        is_upload_request = (
            method == "POST"
            and (
                path == "/api/videos"
                or path.endswith("/audio-tracks")
                or path == "/api/uploads/init"
                or path.endswith("/complete")
            )
        ) or (method in {"PUT", "POST"} and "/api/uploads/" in path and "/chunks/" in path)
        timeout = UPLOAD_TIMEOUT_SECONDS if is_upload_request else REQUEST_TIMEOUT_SECONDS
        if timeout <= 0:
            await self.app(scope, receive, send)
            return

        response_started = False
        response_completed = asyncio.Event()

        async def guarded_send(message: Dict[str, Any]) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            elif message["type"] == "http.response.body" and not message.get("more_body", False):
                response_completed.set()
            await send(message)

        app_task = asyncio.create_task(self.app(scope, receive, guarded_send))
        completed_waiter = asyncio.create_task(response_completed.wait())
        try:
            done, _ = await asyncio.wait(
                {app_task, completed_waiter},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if app_task in done:
                await app_task
                return
            if completed_waiter in done or response_completed.is_set():
                # HTTP response (e.g. 202 Accepted) already finished; let BackgroundTasks complete.
                await app_task
                return

            app_task.cancel()
            try:
                await app_task
            except asyncio.CancelledError:
                pass
            if not response_started:
                resp = JSONResponse(
                    status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                    content={"detail": f"Request timed out after {timeout:g}s."},
                )
                await resp(scope, receive, send)
        finally:
            completed_waiter.cancel()
            try:
                await completed_waiter
            except asyncio.CancelledError:
                pass
            if not app_task.done():
                app_task.cancel()
                try:
                    await app_task
                except asyncio.CancelledError:
                    pass


def parse_cors_origins(raw: Optional[str] = None) -> List[str]:
    """Parse comma-separated CORS origins from CORS_ORIGINS env var (default ['*'])."""
    value = os.environ.get("CORS_ORIGINS", "*") if raw is None else raw
    origins = [item.strip().rstrip("/") for item in value.split(",") if item.strip()]
    return origins or ["*"]


CORS_ALLOW_ORIGINS = parse_cors_origins()
CORS_EXPOSED_HEADERS = [
    "Accept-Ranges",
    "Content-Range",
    "Content-Length",
    "Retry-After",
    "X-RateLimit-Task",
    "X-RateLimit-Algorithm",
    "X-RateLimit-Limit",
    "X-RateLimit-Remaining",
    "X-RateLimit-Reset",
]

app = FastAPI(title="StreamFlow Video API", version="2.0.0", lifespan=lifespan)
router = APIRouter()

app.add_middleware(RequestTimeoutMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ALLOW_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=CORS_EXPOSED_HEADERS,
)


def register_exception_handlers(target_app: FastAPI) -> None:
    """Register PostgreSQL pool/query timeout handlers on a FastAPI app."""

    @target_app.exception_handler(SQLAlchemyTimeoutError)
    def handle_db_pool_timeout(_request: Request, _exc: SQLAlchemyTimeoutError):
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": "Database connection pool timed out. Please retry shortly."},
        )

    @target_app.exception_handler(OperationalError)
    def handle_db_operational_error(_request: Request, exc: OperationalError):
        msg = str(getattr(exc, "orig", exc)).lower()
        is_timeout = any(
            needle in msg
            for needle in (
                "timeout",
                "timed out",
                "canceling statement due to statement timeout",
                "canceling statement due to lock timeout",
                "idle-in-transaction session timeout",
            )
        )
        if is_timeout:
            return JSONResponse(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                content={"detail": "Database connection or query timed out."},
            )
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": "Database service is temporarily unavailable."},
        )


register_exception_handlers(app)


@router.get("/health")
def health_check() -> Dict[str, str]:
    with get_db() as db:
        db.execute(text("SELECT 1")).scalar_one()
    db_name = make_url(_normalize_database_url(DATABASE_URL)).database or "streamflow"
    return {"status": "ok", "database": db_name, "dialect": "postgresql"}


# 1. HOME PAGE: GET /api/videos
@router.get("/api/videos")
def list_videos(
    request: Request,
    search: str = Query(default="", description="Filter by title, channel, category, or tag"),
    category: str = Query(default="All", description="Filter by category"),
    sort: str = Query(default="newest", pattern="^(newest|views)$"),
) -> Dict[str, Any]:
    """Query PostgreSQL for filtered and sorted videos shown on the Home Page."""
    stmt = select(Video)

    if category != "All":
        stmt = stmt.where(func.lower(Video.category) == category.lower())

    query = search.strip().lower()
    if query:
        pattern = f"%{_escape_like(query)}%"
        stmt = stmt.where(
            or_(
                func.lower(Video.title).like(pattern, escape="\\"),
                func.lower(Video.description).like(pattern, escape="\\"),
                func.lower(Video.channel).like(pattern, escape="\\"),
                func.lower(Video.category).like(pattern, escape="\\"),
                func.lower(cast(Video.tags, Text)).like(pattern, escape="\\"),
            )
        )

    if sort == "views":
        stmt = stmt.order_by(Video.views.desc(), Video.created_at.desc())
    else:
        stmt = stmt.order_by(Video.created_at.desc())

    with get_db() as db:
        rows = db.scalars(stmt).all()
        comments_map = _fetch_comments_by_video(db, [r.id for r in rows])

    videos = [
        _row_to_video(r, request, comments_map.get(r.id, []))
        for r in rows
    ]
    return {"count": len(videos), "videos": videos}


def _upload_staging_dir(upload_id: str) -> Path:
    if not SAFE_UPLOAD_ID_RE.match(upload_id):
        raise HTTPException(status_code=400, detail="Invalid upload session ID.")
    return MEDIA_DIR / "uploads_tmp" / upload_id


def _chunk_file_path(upload_id: str, chunk_index: int) -> Path:
    return _upload_staging_dir(upload_id) / f"chunk_{chunk_index:06d}.part"


def _list_received_chunk_indices(upload_id: str) -> List[int]:
    staging = _upload_staging_dir(upload_id)
    if not staging.is_dir():
        return []
    indices: List[int] = []
    for entry in staging.glob("chunk_*.part"):
        stem = entry.stem
        idx_str = stem.removeprefix("chunk_")
        if idx_str.isdigit() and entry.is_file():
            indices.append(int(idx_str))
    indices.sort()
    return indices


async def _save_uploaded_thumbnail(
    thumbnail: UploadFile, dest_dir: Path, filename_stem: str
) -> Path:
    thumb_ext = Path(thumbnail.filename or "thumb.jpg").suffix.lower() or ".jpg"
    if thumb_ext not in ALLOWED_IMAGE_EXTENSIONS and not (thumbnail.content_type or "").startswith("image/"):
        await thumbnail.close()
        raise HTTPException(status_code=400, detail="Unsupported thumbnail image format.")

    dest_dir.mkdir(parents=True, exist_ok=True)
    thumb_path = dest_dir / f"{filename_stem}{thumb_ext}"
    try:
        with thumb_path.open("wb") as out_thumb:
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        thumbnail.read(CHUNK_SIZE),
                        timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError as exc:
                    raise HTTPException(
                        status_code=status.HTTP_408_REQUEST_TIMEOUT,
                        detail="Thumbnail upload timed out while reading stream.",
                    ) from exc
                if not chunk:
                    break
                out_thumb.write(chunk)
        return thumb_path
    except Exception:
        thumb_path.unlink(missing_ok=True)
        raise
    finally:
        await thumbnail.close()


_assembly_state_lock = threading.Lock()
_assembly_progress: Dict[str, Dict[str, Any]] = {}
_aborted_uploads: Dict[str, int] = {}
_active_assembly_events: Dict[str, threading.Event] = {}


def _register_active_assembly(upload_id: str) -> threading.Event:
    ev = threading.Event()
    with _assembly_state_lock:
        _active_assembly_events[upload_id] = ev
    return ev


def _finish_active_assembly(upload_id: str, event: threading.Event) -> None:
    with _assembly_state_lock:
        if _active_assembly_events.get(upload_id) is event:
            _active_assembly_events.pop(upload_id, None)
    event.set()


def _get_active_assembly_event(upload_id: str) -> Optional[threading.Event]:
    with _assembly_state_lock:
        return _active_assembly_events.get(upload_id)


def _list_active_assembly_ids() -> set[str]:
    with _assembly_state_lock:
        return set(_active_assembly_events.keys()) | set(_assembly_progress.keys())


def _cleanup_partial_assemble_files(
    upload_id: Optional[str] = None,
    *,
    active_upload_ids: Optional[set[str]] = None,
) -> int:
    if not VIDEOS_DIR.is_dir():
        return 0
    pattern = f"*.{upload_id}.assemble.*" if upload_id else "*.assemble.*"
    active = active_upload_ids or set()
    removed = 0
    for candidate in VIDEOS_DIR.glob(pattern):
        if not candidate.is_file():
            continue
        if upload_id is None and any(f".{uid}.assemble." in candidate.name for uid in active):
            continue
        try:
            candidate.unlink(missing_ok=True)
            removed += 1
        except OSError:
            pass
    return removed


def _set_assembly_progress(
    upload_id: str,
    *,
    assembled_bytes: int,
    total_bytes: int,
    stage: str,
) -> None:
    with _assembly_state_lock:
        _assembly_progress[upload_id] = {
            "assembledBytes": max(0, int(assembled_bytes)),
            "totalBytes": max(0, int(total_bytes)),
            "stage": stage,
            "updatedAt": int(time.time() * 1000),
        }


def _get_assembly_progress(upload_id: str) -> Optional[Dict[str, Any]]:
    with _assembly_state_lock:
        entry = _assembly_progress.get(upload_id)
        return dict(entry) if entry is not None else None


def _clear_assembly_progress(upload_id: str) -> None:
    with _assembly_state_lock:
        _assembly_progress.pop(upload_id, None)


def _mark_upload_aborted(upload_id: str) -> None:
    now_ms = int(time.time() * 1000)
    with _assembly_state_lock:
        _aborted_uploads[upload_id] = now_ms
        _assembly_progress.pop(upload_id, None)
        if len(_aborted_uploads) > 1000:
            cutoff = now_ms - 3600_000
            stale = [k for k, ts in _aborted_uploads.items() if ts < cutoff]
            for k in stale:
                _aborted_uploads.pop(k, None)


def _clear_upload_aborted(upload_id: str) -> None:
    with _assembly_state_lock:
        _aborted_uploads.pop(upload_id, None)


def _is_upload_aborted(upload_id: str) -> bool:
    with _assembly_state_lock:
        return upload_id in _aborted_uploads


def _insert_video_record(
    db: Session,
    *,
    video_id: str,
    title: str,
    description: str,
    category: str,
    visibility: str,
    tags_raw: str,
    duration_raw: str,
    channel_raw: str,
    saved_video_path: Optional[Path],
    saved_thumb_path: Optional[Path],
    remote_url: str,
    owner_client_id: str,
    owner_username: str,
    media_meta: Dict[str, Any],
) -> Video:
    parsed_tags = [t.strip().lstrip("#") for t in tags_raw.split(",") if t.strip()]
    explicit_channel = channel_raw.strip()
    now_ms = int(time.time() * 1000)

    resolved_duration = duration_raw.strip() or "0:00"
    if resolved_duration == "0:00" and media_meta.get("duration"):
        resolved_duration = str(media_meta["duration"])

    if explicit_channel:
        channel_name = explicit_channel
    else:
        profile = _ensure_profile(
            db,
            owner_client_id,
            default_display_name=owner_username,
            default_handle=f"@{owner_username}",
        )
        channel_name = profile.display_name
    channel_subs = _sync_channel_subscribers(db, channel_name)
    new_video = Video(
        id=video_id,
        title=title,
        description=description.strip(),
        channel=channel_name,
        subscribers=channel_subs,
        views=0,
        created_at=now_ms,
        duration=resolved_duration,
        category=category.strip() or "Tech",
        tags=parsed_tags,
        visibility=visibility.strip() or "Public",
        thumbnail_path=str(saved_thumb_path) if saved_thumb_path else "",
        thumbnail_url="",
        accent_gradient="linear-gradient(135deg, #e11d48 0%, #2563eb 100%)",
        file_path=str(saved_video_path) if saved_video_path else "",
        remote_stream_url=remote_url,
        likes=0,
        owner_client_id=owner_client_id,
        source_height=int(media_meta.get("sourceHeight") or 0),
        resolutions=media_meta.get("resolutions") or ["original"],
        audio_tracks=media_meta.get("audioTracks") or [],
    )
    db.add(new_video)
    db.flush()
    db.refresh(new_video)
    return new_video


async def _persist_uploaded_video(
    request: Request,
    *,
    video_id: str,
    title: str,
    description: str,
    category: str,
    visibility: str,
    tags_raw: str,
    duration_raw: str,
    channel_raw: str,
    saved_video_path: Optional[Path],
    saved_thumb_path: Optional[Path],
    remote_url: str,
    current_user: auth.AuthUser,
) -> Dict[str, Any]:
    media_meta: Dict[str, Any] = {
        "sourceHeight": 0,
        "duration": None,
        "resolutions": ["original"],
        "audioTracks": [],
    }
    if saved_video_path is not None:
        media_meta = await asyncio.to_thread(_probe_media_metadata, saved_video_path)

    with get_db() as db:
        new_video = _insert_video_record(
            db,
            video_id=video_id,
            title=title,
            description=description,
            category=category,
            visibility=visibility,
            tags_raw=tags_raw,
            duration_raw=duration_raw,
            channel_raw=channel_raw,
            saved_video_path=saved_video_path,
            saved_thumb_path=saved_thumb_path,
            remote_url=remote_url,
            owner_client_id=current_user.id,
            owner_username=current_user.username,
            media_meta=media_meta,
        )

    return _row_to_video(new_video, request, [])


def _assemble_upload_chunks(
    upload_id: str,
    total_chunks: int,
    expected_file_size: int,
    tmp_video_path: Path,
) -> None:
    """Assemble staged chunks sequentially onto disk in constant memory for multi-GB files."""
    tmp_video_path.parent.mkdir(parents=True, exist_ok=True)
    total_written = 0
    _set_assembly_progress(
        upload_id,
        assembled_bytes=0,
        total_bytes=expected_file_size,
        stage="merging",
    )

    try:
        with tmp_video_path.open("wb") as out_fh:
            for idx in range(total_chunks):
                if _is_upload_aborted(upload_id):
                    raise HTTPException(status_code=409, detail="Upload session was aborted.")
                part_path = _chunk_file_path(upload_id, idx)
                if not part_path.is_file():
                    raise HTTPException(
                        status_code=400,
                        detail=f"Missing upload chunk {idx} of {total_chunks}.",
                    )
                with part_path.open("rb") as part_fh:
                    while True:
                        if _is_upload_aborted(upload_id):
                            raise HTTPException(
                                status_code=409, detail="Upload session was aborted."
                            )
                        buf = part_fh.read(ASSEMBLE_COPY_BUFFER_BYTES)
                        if not buf:
                            break
                        out_fh.write(buf)
                        total_written += len(buf)
                _set_assembly_progress(
                    upload_id,
                    assembled_bytes=total_written,
                    total_bytes=expected_file_size,
                    stage="merging",
                )

        if _is_upload_aborted(upload_id):
            raise HTTPException(status_code=409, detail="Upload session was aborted.")

        if total_written != expected_file_size:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Assembled byte count ({total_written}) does not match expected "
                    f"file size ({expected_file_size})."
                ),
            )
    except Exception:
        tmp_video_path.unlink(missing_ok=True)
        raise


def _run_chunked_upload_assembly(
    *,
    upload_id: str,
    snapshot: Dict[str, Any],
    owner_client_id: str,
    owner_username: str,
) -> None:
    """Background job merging chunks, probing media, and finalizing the Video row."""
    done_event = _register_active_assembly(upload_id)
    staging_dir = _upload_staging_dir(upload_id)
    VIDEOS_DIR.mkdir(parents=True, exist_ok=True)
    THUMBNAILS_DIR.mkdir(parents=True, exist_ok=True)

    video_id = f"vid-{uuid.uuid4().hex[:10]}"
    ext = Path(snapshot["filename"]).suffix.lower() or ".mp4"
    tmp_video_path = VIDEOS_DIR / f"{video_id}.{upload_id}.assemble.{uuid.uuid4().hex[:8]}{ext}"
    dest_video_path = VIDEOS_DIR / f"{video_id}{ext}"

    staged_thumb = Path(snapshot["thumbnail_path"]) if snapshot["thumbnail_path"] else None
    dest_thumb_path = (
        THUMBNAILS_DIR / f"{video_id}{staged_thumb.suffix.lower() or '.jpg'}"
        if staged_thumb is not None
        else None
    )

    try:
        if _is_upload_aborted(upload_id):
            raise HTTPException(status_code=409, detail="Upload session was aborted.")

        _assemble_upload_chunks(
            upload_id,
            snapshot["total_chunks"],
            snapshot["file_size"],
            tmp_video_path,
        )

        if _is_upload_aborted(upload_id):
            raise HTTPException(status_code=409, detail="Upload session was aborted.")

        _set_assembly_progress(
            upload_id,
            assembled_bytes=snapshot["file_size"],
            total_bytes=snapshot["file_size"],
            stage="probing",
        )
        media_meta = _probe_media_metadata(
            tmp_video_path,
            should_abort=lambda: _is_upload_aborted(upload_id),
        )
        if _is_upload_aborted(upload_id):
            raise HTTPException(status_code=409, detail="Upload session was aborted.")

        final_thumb: Optional[Path] = None
        with get_db() as db:
            session_row = db.scalar(
                select(UploadSession)
                .where(UploadSession.id == upload_id)
                .with_for_update()
            )
            if (
                session_row is None
                or session_row.status == "aborted"
                or _is_upload_aborted(upload_id)
            ):
                raise HTTPException(status_code=409, detail="Upload session was aborted.")

            if (
                staged_thumb is not None
                and dest_thumb_path is not None
                and staged_thumb.is_file()
            ):
                dest_thumb_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(str(staged_thumb), str(dest_thumb_path))
                if dest_thumb_path.is_file():
                    final_thumb = dest_thumb_path

            _insert_video_record(
                db,
                video_id=video_id,
                title=snapshot["title"],
                description=snapshot["description"],
                category=snapshot["category"],
                visibility=snapshot["visibility"],
                tags_raw=",".join(snapshot["tags"]),
                duration_raw=snapshot["duration"],
                channel_raw=snapshot["channel"],
                saved_video_path=dest_video_path,
                saved_thumb_path=final_thumb,
                remote_url="",
                owner_client_id=owner_client_id,
                owner_username=owner_username,
                media_meta=media_meta,
            )

            os.replace(tmp_video_path, dest_video_path)
            session_row.status = "completed"
            session_row.video_id = video_id
            session_row.error = None
            session_row.updated_at = int(time.time() * 1000)

        shutil.rmtree(staging_dir, ignore_errors=True)
        _clear_assembly_progress(upload_id)
        _clear_upload_aborted(upload_id)
    except Exception as exc:
        tmp_video_path.unlink(missing_ok=True)
        dest_video_path.unlink(missing_ok=True)
        if dest_thumb_path:
            dest_thumb_path.unlink(missing_ok=True)
        _cleanup_partial_assemble_files(upload_id)
        _clear_assembly_progress(upload_id)

        is_aborted = (
            _is_upload_aborted(upload_id)
            or (isinstance(exc, HTTPException) and exc.status_code == 409)
        )
        if is_aborted:
            shutil.rmtree(staging_dir, ignore_errors=True)
            _clear_upload_aborted(upload_id)
            return

        err_detail = str(getattr(exc, "detail", None) or exc) or "Chunk assembly failed."
        logger.exception("Background chunk assembly failed for upload %s", upload_id)
        try:
            with get_db() as db:
                db.execute(
                    update(UploadSession)
                    .where(UploadSession.id == upload_id, UploadSession.status == "assembling")
                    .values(
                        status="failed",
                        error=err_detail[:1000],
                        updated_at=int(time.time() * 1000),
                    )
                )
        except Exception:
            logger.exception("Failed to record upload assembly failure for %s", upload_id)
    finally:
        _finish_active_assembly(upload_id, done_event)


# 2. UPLOAD PAGE: POST /api/videos & CHUNKED UPLOAD API (/api/uploads/*)
@router.post("/api/videos", status_code=status.HTTP_201_CREATED)
async def upload_video(
    request: Request,
    title: str = Form(...),
    description: str = Form(""),
    category: str = Form("Tech"),
    visibility: str = Form("Public"),
    tags: str = Form(""),
    duration: str = Form("0:00"),
    channel: str = Form(""),
    streamUrl: Optional[str] = Form(default=None),
    video: Optional[UploadFile] = File(default=None),
    thumbnail: Optional[UploadFile] = File(default=None),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Store uploaded media files on disk and persist video metadata in PostgreSQL."""
    clean_title = title.strip()
    if not clean_title:
        raise HTTPException(status_code=400, detail="Video title is required.")

    remote_url = (streamUrl or "").strip()
    if video is None and not remote_url:
        raise HTTPException(
            status_code=400,
            detail="Provide either a video file ('video') or a 'streamUrl'.",
        )

    VIDEOS_DIR.mkdir(parents=True, exist_ok=True)
    THUMBNAILS_DIR.mkdir(parents=True, exist_ok=True)

    video_id = f"vid-{uuid.uuid4().hex[:10]}"
    saved_video_path: Optional[Path] = None
    saved_thumb_path: Optional[Path] = None

    try:
        if video is not None:
            ext = Path(video.filename or "upload.mp4").suffix.lower() or ".mp4"
            if ext not in ALLOWED_VIDEO_EXTENSIONS and not (video.content_type or "").startswith("video/"):
                raise HTTPException(
                    status_code=400,
                    detail=f"Unsupported video format '{ext}'. Allowed: {sorted(ALLOWED_VIDEO_EXTENSIONS)}",
                )

            dest_path = VIDEOS_DIR / f"{video_id}{ext}"
            try:
                with dest_path.open("wb") as out_file:
                    while True:
                        try:
                            chunk = await asyncio.wait_for(
                                video.read(CHUNK_SIZE),
                                timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                            )
                        except asyncio.TimeoutError as exc:
                            raise HTTPException(
                                status_code=status.HTTP_408_REQUEST_TIMEOUT,
                                detail="Video upload timed out while reading stream.",
                            ) from exc
                        if not chunk:
                            break
                        out_file.write(chunk)
                saved_video_path = dest_path
            finally:
                await video.close()

        if thumbnail is not None:
            saved_thumb_path = await _save_uploaded_thumbnail(
                thumbnail, THUMBNAILS_DIR, video_id
            )

        return await _persist_uploaded_video(
            request,
            video_id=video_id,
            title=clean_title,
            description=description,
            category=category,
            visibility=visibility,
            tags_raw=tags,
            duration_raw=duration,
            channel_raw=channel,
            saved_video_path=saved_video_path,
            saved_thumb_path=saved_thumb_path,
            remote_url=remote_url,
            current_user=current_user,
        )
    except Exception:
        if saved_video_path:
            saved_video_path.unlink(missing_ok=True)
        if saved_thumb_path:
            saved_thumb_path.unlink(missing_ok=True)
        raise


@router.post("/api/uploads/init", status_code=status.HTTP_201_CREATED)
async def init_chunked_upload(
    title: str = Form(...),
    filename: str = Form(...),
    fileSize: int = Form(...),
    contentType: str = Form("video/mp4"),
    chunkSize: Optional[int] = Form(default=None),
    description: str = Form(""),
    category: str = Form("Tech"),
    visibility: str = Form("Public"),
    tags: str = Form(""),
    duration: str = Form("0:00"),
    channel: str = Form(""),
    thumbnail: Optional[UploadFile] = File(default=None),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Initialize a resumable chunked upload session for multi-GB video files."""
    clean_title = title.strip()
    if not clean_title:
        if thumbnail is not None:
            await thumbnail.close()
        raise HTTPException(status_code=400, detail="Video title is required.")

    clean_filename = Path(filename or "upload.mp4").name or "upload.mp4"
    ext = Path(clean_filename).suffix.lower() or ".mp4"
    if ext not in ALLOWED_VIDEO_EXTENSIONS and not (contentType or "").startswith("video/"):
        if thumbnail is not None:
            await thumbnail.close()
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported video format '{ext}'. Allowed: {sorted(ALLOWED_VIDEO_EXTENSIONS)}",
        )

    if fileSize <= 0:
        if thumbnail is not None:
            await thumbnail.close()
        raise HTTPException(status_code=400, detail="fileSize must be greater than 0.")

    requested_chunk = CHUNKED_UPLOAD_DEFAULT_CHUNK_SIZE if chunkSize is None else chunkSize
    if requested_chunk < MIN_UPLOAD_CHUNK_SIZE or requested_chunk > MAX_SINGLE_CHUNK_BYTES:
        if thumbnail is not None:
            await thumbnail.close()
        raise HTTPException(
            status_code=400,
            detail=(
                f"chunkSize must be between {MIN_UPLOAD_CHUNK_SIZE} and "
                f"{MAX_SINGLE_CHUNK_BYTES} bytes."
            ),
        )

    effective_chunk_size = min(requested_chunk, fileSize) if fileSize >= MIN_UPLOAD_CHUNK_SIZE else fileSize
    total_chunks = max(1, math.ceil(fileSize / effective_chunk_size))
    if total_chunks > MAX_UPLOAD_TOTAL_CHUNKS:
        if thumbnail is not None:
            await thumbnail.close()
        raise HTTPException(
            status_code=400,
            detail=f"Total chunks ({total_chunks}) exceeds maximum allowed ({MAX_UPLOAD_TOTAL_CHUNKS}).",
        )

    upload_id = f"upl-{uuid.uuid4().hex[:16]}"
    staging_dir = _upload_staging_dir(upload_id)
    staging_dir.mkdir(parents=True, exist_ok=True)
    staged_thumb_path: Optional[Path] = None

    try:
        if thumbnail is not None:
            staged_thumb_path = await _save_uploaded_thumbnail(
                thumbnail, staging_dir, "thumb"
            )

        parsed_tags = [t.strip().lstrip("#") for t in tags.split(",") if t.strip()]
        now_ms = int(time.time() * 1000)

        with get_db() as db:
            session_row = UploadSession(
                id=upload_id,
                owner_client_id=current_user.id,
                filename=clean_filename,
                content_type=contentType or "video/mp4",
                file_size=int(fileSize),
                chunk_size=int(effective_chunk_size),
                total_chunks=int(total_chunks),
                title=clean_title,
                description=description.strip(),
                category=category.strip() or "Tech",
                visibility=visibility.strip() or "Public",
                tags=parsed_tags,
                duration=duration.strip() or "0:00",
                channel=channel.strip(),
                thumbnail_path=str(staged_thumb_path) if staged_thumb_path else "",
                status="pending",
                video_id=None,
                created_at=now_ms,
                updated_at=now_ms,
            )
            db.add(session_row)

        return {
            "uploadId": upload_id,
            "chunkSize": int(effective_chunk_size),
            "totalChunks": int(total_chunks),
            "fileSize": int(fileSize),
            "receivedChunks": [],
            "status": "pending",
        }
    except Exception:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise


@router.get("/api/uploads/{upload_id}")
def get_chunked_upload_status(
    upload_id: str,
    request: Request,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Inspect a chunked upload session's received parts, assembly progress, and result."""
    _upload_staging_dir(upload_id)
    with get_db() as db:
        session_row = db.get(UploadSession, upload_id)
        if session_row is None:
            raise HTTPException(status_code=404, detail="Upload session not found")
        auth.ensure_can_control(current_user, session_row.owner_client_id, resource_name="upload session")

        video_payload: Optional[Dict[str, Any]] = None
        if session_row.status == "completed" and session_row.video_id:
            existing_vid = db.get(Video, session_row.video_id)
            if existing_vid is not None:
                c_map = _fetch_comments_by_video(db, [existing_vid.id])
                video_payload = _row_to_video(existing_vid, request, c_map.get(existing_vid.id, []))

        if session_row.status in {"pending", "failed"}:
            received = _list_received_chunk_indices(upload_id)
            uploaded_bytes = sum(
                _chunk_file_path(upload_id, idx).stat().st_size
                for idx in received
                if _chunk_file_path(upload_id, idx).is_file()
            )
            assembled_bytes = 0
            stage = session_row.status
        elif session_row.status == "assembling":
            received = []
            uploaded_bytes = int(session_row.file_size)
            progress = _get_assembly_progress(upload_id)
            assembled_bytes = int(progress["assembledBytes"]) if progress else 0
            stage = str(progress["stage"]) if progress else "assembling"
        elif session_row.status == "completed":
            received = []
            uploaded_bytes = int(session_row.file_size)
            assembled_bytes = int(session_row.file_size)
            stage = "completed"
        else:
            received = []
            uploaded_bytes = 0
            assembled_bytes = 0
            stage = session_row.status

        return {
            "uploadId": session_row.id,
            "status": session_row.status,
            "fileSize": session_row.file_size,
            "chunkSize": session_row.chunk_size,
            "totalChunks": session_row.total_chunks,
            "receivedChunks": received,
            "uploadedBytes": uploaded_bytes,
            "assembledBytes": assembled_bytes,
            "stage": stage,
            "videoId": session_row.video_id,
            "video": video_payload,
            "error": session_row.error,
        }


async def _handle_upload_chunk(
    upload_id: str,
    chunk_index: int,
    request: Request,
    current_user: auth.AuthUser,
) -> Dict[str, Any]:
    staging_dir = _upload_staging_dir(upload_id)
    with get_db() as db:
        session_row = db.get(UploadSession, upload_id)
        if session_row is None:
            raise HTTPException(status_code=404, detail="Upload session not found")
        auth.ensure_can_control(current_user, session_row.owner_client_id, resource_name="upload session")
        if session_row.status not in {"pending", "failed"}:
            raise HTTPException(
                status_code=409,
                detail=f"Upload session is '{session_row.status}' and cannot accept chunks.",
            )
        if chunk_index < 0 or chunk_index >= session_row.total_chunks:
            raise HTTPException(
                status_code=400,
                detail=f"chunk_index must be in 0..{session_row.total_chunks - 1}.",
            )
        is_last = chunk_index == session_row.total_chunks - 1
        expected_bytes = (
            session_row.file_size - chunk_index * session_row.chunk_size
            if is_last
            else session_row.chunk_size
        )

    staging_dir.mkdir(parents=True, exist_ok=True)
    part_path = _chunk_file_path(upload_id, chunk_index)
    tmp_path = staging_dir / f"chunk_{chunk_index:06d}.{uuid.uuid4().hex[:8]}.tmp"

    content_type = (request.headers.get("content-type") or "").lower()
    bytes_written = 0

    try:
        if content_type.startswith("multipart/form-data"):
            form = await request.form()
            upload_obj = form.get("chunk") or form.get("file")
            if upload_obj is None or not hasattr(upload_obj, "read"):
                raise HTTPException(status_code=400, detail="Multipart chunk upload requires 'chunk' file.")
            try:
                with tmp_path.open("wb") as out_fh:
                    while True:
                        piece = await asyncio.wait_for(
                            upload_obj.read(CHUNK_SIZE),  # type: ignore[union-attr]
                            timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                        )
                        if not piece:
                            break
                        bytes_written += len(piece)
                        if bytes_written > MAX_SINGLE_CHUNK_BYTES:
                            raise HTTPException(
                                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                                detail=f"Chunk exceeds {MAX_SINGLE_CHUNK_BYTES} byte limit.",
                            )
                        out_fh.write(piece)
            finally:
                await upload_obj.close()  # type: ignore[union-attr]
        else:
            with tmp_path.open("wb") as out_fh:
                stream_iter = request.stream()
                while True:
                    try:
                        piece = await asyncio.wait_for(
                            stream_iter.__anext__(),
                            timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                        )
                    except StopAsyncIteration:
                        break
                    except asyncio.TimeoutError as exc:
                        raise HTTPException(
                            status_code=status.HTTP_408_REQUEST_TIMEOUT,
                            detail="Timed out waiting for chunk bytes.",
                        ) from exc
                    if not piece:
                        continue
                    bytes_written += len(piece)
                    if bytes_written > MAX_SINGLE_CHUNK_BYTES:
                        raise HTTPException(
                            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                            detail=f"Chunk exceeds {MAX_SINGLE_CHUNK_BYTES} byte limit.",
                        )
                    out_fh.write(piece)

        if bytes_written != expected_bytes:
            raise HTTPException(
                status_code=400,
                detail=f"Chunk {chunk_index} size mismatch: expected {expected_bytes} bytes, got {bytes_written}.",
            )

        os.replace(tmp_path, part_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    now_ms = int(time.time() * 1000)
    with get_db() as db:
        db.execute(
            update(UploadSession)
            .where(UploadSession.id == upload_id)
            .values(updated_at=now_ms)
        )

    return {
        "uploadId": upload_id,
        "chunkIndex": chunk_index,
        "receivedBytes": bytes_written,
        "totalChunks": int(session_row.total_chunks),
    }


@router.put("/api/uploads/{upload_id}/chunks/{chunk_index}")
@router.post("/api/uploads/{upload_id}/chunks/{chunk_index}")
async def upload_chunk_endpoint(
    upload_id: str,
    chunk_index: int,
    request: Request,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Receive an individual upload chunk (idempotent, safely below Cloudflare's 100MB cap)."""
    return await _handle_upload_chunk(upload_id, chunk_index, request, current_user)


@router.post("/api/uploads/{upload_id}/complete", status_code=status.HTTP_202_ACCEPTED)
def complete_chunked_upload(
    upload_id: str,
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Queue chunk assembly into a BackgroundTasks job and return 202 Accepted immediately."""
    _upload_staging_dir(upload_id)
    with get_db() as db:
        session_row = db.scalar(
            select(UploadSession).where(UploadSession.id == upload_id).with_for_update()
        )
        if session_row is None:
            raise HTTPException(status_code=404, detail="Upload session not found")
        auth.ensure_can_control(current_user, session_row.owner_client_id, resource_name="upload session")

        if session_row.status == "completed" and session_row.video_id:
            existing_vid = db.get(Video, session_row.video_id)
            if existing_vid is None:
                raise HTTPException(status_code=404, detail="Uploaded video no longer exists.")
            c_map = _fetch_comments_by_video(db, [existing_vid.id])
            video_payload = _row_to_video(existing_vid, request, c_map.get(existing_vid.id, []))
            response.status_code = status.HTTP_200_OK
            return {
                "uploadId": session_row.id,
                "status": "completed",
                "fileSize": int(session_row.file_size),
                "chunkSize": int(session_row.chunk_size),
                "totalChunks": int(session_row.total_chunks),
                "assembledBytes": int(session_row.file_size),
                "stage": "completed",
                "videoId": existing_vid.id,
                "video": video_payload,
                "error": None,
            }

        if session_row.status == "aborted":
            raise HTTPException(status_code=409, detail="Upload session was aborted.")

        if session_row.status == "assembling":
            progress = _get_assembly_progress(upload_id)
            response.status_code = status.HTTP_202_ACCEPTED
            return {
                "uploadId": session_row.id,
                "status": "assembling",
                "fileSize": int(session_row.file_size),
                "chunkSize": int(session_row.chunk_size),
                "totalChunks": int(session_row.total_chunks),
                "assembledBytes": int(progress["assembledBytes"]) if progress else 0,
                "stage": str(progress["stage"]) if progress else "assembling",
                "videoId": None,
                "video": None,
                "error": None,
            }

        total_chunks = int(session_row.total_chunks)
        received = _list_received_chunk_indices(upload_id)
        if len(received) != total_chunks or received != list(range(total_chunks)):
            missing = sorted(set(range(total_chunks)) - set(received))
            raise HTTPException(
                status_code=400,
                detail=f"Upload incomplete; missing chunk indices: {missing[:20]}",
            )

        snapshot = {
            "filename": session_row.filename,
            "file_size": int(session_row.file_size),
            "chunk_size": int(session_row.chunk_size),
            "total_chunks": total_chunks,
            "title": session_row.title,
            "description": session_row.description,
            "category": session_row.category,
            "visibility": session_row.visibility,
            "tags": list(session_row.tags or []),
            "duration": session_row.duration,
            "channel": session_row.channel,
            "thumbnail_path": session_row.thumbnail_path,
        }
        session_row.status = "assembling"
        session_row.error = None
        session_row.updated_at = int(time.time() * 1000)

    _clear_upload_aborted(upload_id)
    _set_assembly_progress(
        upload_id,
        assembled_bytes=0,
        total_bytes=snapshot["file_size"],
        stage="queued",
    )
    background_tasks.add_task(
        _run_chunked_upload_assembly,
        upload_id=upload_id,
        snapshot=snapshot,
        owner_client_id=current_user.id,
        owner_username=current_user.username,
    )

    response.status_code = status.HTTP_202_ACCEPTED
    return {
        "uploadId": upload_id,
        "status": "assembling",
        "fileSize": snapshot["file_size"],
        "chunkSize": snapshot["chunk_size"],
        "totalChunks": snapshot["total_chunks"],
        "assembledBytes": 0,
        "stage": "queued",
        "videoId": None,
        "video": None,
        "error": None,
    }


@router.delete("/api/uploads/{upload_id}")
def abort_chunked_upload(
    upload_id: str,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, str]:
    """Abort an in-progress chunked upload and clean up temporary staged chunks and partial files."""
    staging_dir = _upload_staging_dir(upload_id)
    previous_status = ""
    with get_db() as db:
        session_row = db.scalar(
            select(UploadSession).where(UploadSession.id == upload_id).with_for_update()
        )
        if session_row is None:
            raise HTTPException(status_code=404, detail="Upload session not found")
        auth.ensure_can_control(current_user, session_row.owner_client_id, resource_name="upload session")
        if session_row.status == "completed":
            raise HTTPException(
                status_code=409,
                detail="Upload session already completed; delete the published video instead.",
            )
        previous_status = session_row.status
        session_row.status = "aborted"
        session_row.updated_at = int(time.time() * 1000)

    _mark_upload_aborted(upload_id)
    done_event = _get_active_assembly_event(upload_id)
    if done_event is not None:
        done_event.wait(timeout=2.0)

    shutil.rmtree(staging_dir, ignore_errors=True)
    _cleanup_partial_assemble_files(upload_id)
    if (done_event is None and previous_status != "assembling") or (
        done_event is not None and done_event.is_set()
    ):
        _clear_upload_aborted(upload_id)
    return {"aborted": upload_id}


# 3. WATCH PAGE: GET /api/videos/{video_id}
@router.get("/api/videos/{video_id}")
def get_video(
    video_id: str,
    request: Request,
    count_view: bool = Query(default=True, description="Increment view count on fetch"),
) -> Dict[str, Any]:
    """Fetch a single video record, its comments, and Up Next suggestions from PostgreSQL."""
    with get_db() as db:
        if count_view:
            target = db.scalars(
                update(Video)
                .where(Video.id == video_id)
                .values(views=Video.views + 1)
                .returning(Video)
            ).first()
        else:
            target = db.get(Video, video_id)

        if target is None:
            raise HTTPException(status_code=404, detail="Video not found")

        comment_rows = db.scalars(
            select(Comment)
            .where(Comment.video_id == video_id)
            .order_by(Comment.created_at.desc())
        ).all()

        category_priority = case((Video.category == target.category, 1), else_=0)
        up_next_rows = db.scalars(
            select(Video)
            .where(Video.id != video_id)
            .order_by(category_priority.desc(), Video.views.desc(), Video.created_at.desc())
            .limit(20)
        ).all()

    payload = _row_to_video(
        target, request, [_row_to_comment(c) for c in comment_rows]
    )
    payload["upNext"] = [_row_to_video(r, request) for r in up_next_rows]
    return payload


# 4. MEDIA TRACKS, AUDIO UPLOAD & VIDEO STREAMING (HTTP Byte-Range 206)
@router.get("/api/videos/{video_id}/tracks")
def get_video_tracks(video_id: str) -> Dict[str, Any]:
    """Return available FFmpeg resolutions and audio language tracks for a video."""
    with get_db() as db:
        row = db.execute(
            select(
                Video.file_path,
                Video.source_height,
                Video.resolutions,
                Video.audio_tracks,
            ).where(Video.id == video_id)
        ).first()

    if row is None:
        raise HTTPException(status_code=404, detail="Video not found")

    file_path_str, source_height, resolutions, audio_tracks = row
    if file_path_str and not audio_tracks and int(source_height or 0) == 0:
        file_path = Path(file_path_str)
        if file_path.exists():
            probed = _probe_media_metadata(file_path)
            if probed["sourceHeight"] > 0 or probed["audioTracks"]:
                with get_db() as db:
                    target = db.get(Video, video_id)
                    if target is not None:
                        target.source_height = int(probed["sourceHeight"] or 0)
                        target.resolutions = probed["resolutions"]
                        target.audio_tracks = probed["audioTracks"]
                        source_height = target.source_height
                        resolutions = target.resolutions
                        audio_tracks = target.audio_tracks

    return {
        "videoId": video_id,
        "sourceHeight": int(source_height or 0),
        "defaultQuality": "original",
        "resolutions": resolutions if isinstance(resolutions, list) and resolutions else ["original"],
        "audioTracks": audio_tracks if isinstance(audio_tracks, list) else [],
        "ffmpegAvailable": bool(_get_ffmpeg_bin() and _get_ffprobe_bin()),
    }


@router.post("/api/videos/{video_id}/audio-tracks")
async def add_audio_track(
    video_id: str,
    request: Request,
    audio: UploadFile = File(...),
    language: str = Form("eng"),
    title: str = Form(""),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Mux an additional language audio track into an uploaded video using FFmpeg."""
    ext = Path(audio.filename or "track.mp3").suffix.lower() or ".mp3"
    if ext not in ALLOWED_AUDIO_EXTENSIONS and not (audio.content_type or "").startswith("audio/"):
        await audio.close()
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported audio format '{ext}'. Allowed: {sorted(ALLOWED_AUDIO_EXTENSIONS)}",
        )

    with get_db() as db:
        target = db.get(Video, video_id)
        if target is None:
            await audio.close()
            raise HTTPException(status_code=404, detail="Video not found")
        auth.ensure_can_control(current_user, target.owner_client_id, resource_name="video")
        if not target.file_path:
            await audio.close()
            raise HTTPException(
                status_code=400,
                detail="Cannot attach audio tracks to external remote stream URLs.",
            )
        source_path = Path(target.file_path)
        existing_tracks = list(target.audio_tracks or [])

    if not source_path.exists():
        await audio.close()
        raise HTTPException(status_code=404, detail="Source video file missing on server")

    VIDEOS_DIR.mkdir(parents=True, exist_ok=True)
    tmp_audio_path = VIDEOS_DIR / f"{video_id}.in.{uuid.uuid4().hex[:8]}{ext}"

    try:
        total_bytes = 0
        with tmp_audio_path.open("wb") as out_audio:
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        audio.read(CHUNK_SIZE),
                        timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError as exc:
                    raise HTTPException(
                        status_code=status.HTTP_408_REQUEST_TIMEOUT,
                        detail="Audio track upload timed out while reading stream.",
                    ) from exc
                if not chunk:
                    break
                total_bytes += len(chunk)
                out_audio.write(chunk)
        if total_bytes == 0:
            raise HTTPException(status_code=400, detail="Uploaded audio track is empty.")

        new_video_path = await asyncio.to_thread(
            _mux_audio_track_ffmpeg,
            source_path,
            tmp_audio_path,
            video_id,
            language,
            title,
            len(existing_tracks),
        )
        probed = await asyncio.to_thread(_probe_media_metadata, new_video_path)
    finally:
        await audio.close()
        tmp_audio_path.unlink(missing_ok=True)

    with get_db() as db:
        target = db.get(Video, video_id)
        if target is None:
            raise HTTPException(status_code=404, detail="Video not found")
        target.file_path = str(new_video_path)
        target.source_height = int(probed["sourceHeight"] or target.source_height or 0)
        target.resolutions = probed["resolutions"] or target.resolutions or ["original"]
        target.audio_tracks = probed["audioTracks"] or target.audio_tracks or []
        db.flush()
        db.refresh(target)
        comments_map = _fetch_comments_by_video(db, [video_id])
        return _row_to_video(target, request, comments_map.get(video_id, []))


@router.get("/api/videos/{video_id}/stream")
@router.head("/api/videos/{video_id}/stream", include_in_schema=False)
async def stream_video(
    video_id: str,
    request: Request,
    quality: str = Query(default="original", description="original | 1080p | 720p | 480p | 360p"),
    audio: Optional[int] = Query(default=None, ge=0, description="Zero-based audio stream index"),
    lang: Optional[str] = Query(default=None, description="Audio language code or label (e.g. eng, hin, spa)"),
):
    """Stream video bytes with HTTP 206 Range support and optional FFmpeg resolution/audio selection."""
    clean_quality = quality.strip().lower() or "original"
    if clean_quality != "original" and clean_quality not in RESOLUTION_PRESETS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported quality '{quality}'. Use 'original' or one of {list(RESOLUTION_PRESETS.keys())}.",
        )

    with get_db() as db:
        target = db.execute(
            select(
                Video.file_path, Video.remote_stream_url, Video.audio_tracks
            ).where(Video.id == video_id)
        ).first()

    if target is None:
        raise HTTPException(status_code=404, detail="Video not found")

    file_path_str, remote_url, raw_audio_tracks = target
    if not file_path_str:
        if remote_url:
            return RedirectResponse(url=remote_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)
        raise HTTPException(status_code=404, detail="No media stream attached to this video")

    file_path = Path(file_path_str)
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Video file missing on server")

    audio_tracks = raw_audio_tracks if isinstance(raw_audio_tracks, list) else []
    audio_idx = _resolve_audio_track_index(audio_tracks, audio, lang)

    needs_variant = clean_quality != "original" or (
        audio_idx is not None and (audio_idx != 0 or len(audio_tracks) > 1)
    )
    if needs_variant:
        file_path = await asyncio.to_thread(
            _transcode_or_remux_variant,
            file_path,
            video_id,
            clean_quality,
            audio_idx,
        )

    file_size = file_path.stat().st_size
    media_type = mimetypes.guess_type(file_path.name)[0] or "video/mp4"
    is_head = request.method.upper() == "HEAD"

    if file_size == 0:
        if is_head:
            return Response(
                status_code=200,
                media_type=media_type,
                headers={"Accept-Ranges": "bytes", "Content-Length": "0"},
            )
        return StreamingResponse(
            iter(()),
            status_code=200,
            media_type=media_type,
            headers={"Accept-Ranges": "bytes", "Content-Length": "0"},
        )

    range_header = request.headers.get("range")
    if not range_header:
        headers = {"Accept-Ranges": "bytes", "Content-Length": str(file_size)}
        if is_head:
            return Response(status_code=200, media_type=media_type, headers=headers)
        return StreamingResponse(
            _iter_file_range(file_path, 0, file_size - 1),
            status_code=200,
            media_type=media_type,
            headers=headers,
        )

    match = re.match(r"^bytes=(\d*)-(\d*)$", range_header.strip())
    if not match:
        raise HTTPException(
            status_code=416,
            detail="Invalid Range header",
            headers={"Content-Range": f"bytes */{file_size}"},
        )

    start_str, end_str = match.groups()
    if not start_str and not end_str:
        raise HTTPException(
            status_code=416,
            detail="Empty Range header",
            headers={"Content-Range": f"bytes */{file_size}"},
        )

    if start_str:
        start = int(start_str)
        end = int(end_str) if end_str else file_size - 1
    else:
        suffix_len = int(end_str)
        start = max(0, file_size - suffix_len)
        end = file_size - 1

    end = min(end, file_size - 1)
    if start < 0 or start >= file_size or start > end:
        raise HTTPException(
            status_code=416,
            detail="Requested range not satisfiable",
            headers={"Content-Range": f"bytes */{file_size}"},
        )

    content_length = end - start + 1
    headers = {
        "Content-Range": f"bytes {start}-{end}/{file_size}",
        "Accept-Ranges": "bytes",
        "Content-Length": str(content_length),
    }
    if is_head:
        return Response(
            status_code=status.HTTP_206_PARTIAL_CONTENT,
            media_type=media_type,
            headers=headers,
        )
    return StreamingResponse(
        _iter_file_range(file_path, start, end),
        status_code=status.HTTP_206_PARTIAL_CONTENT,
        media_type=media_type,
        headers=headers,
    )


# 5. THUMBNAIL, LIKES, COMMENTS & DELETE ENDPOINTS
@router.get("/api/videos/{video_id}/thumbnail")
def get_thumbnail(video_id: str):
    with get_db() as db:
        thumbnail_path = db.scalar(
            select(Video.thumbnail_path).where(Video.id == video_id)
        )

    if not thumbnail_path:
        raise HTTPException(status_code=404, detail="Thumbnail not found")

    thumb_path = Path(thumbnail_path)
    if not thumb_path.exists():
        raise HTTPException(status_code=404, detail="Thumbnail file missing")
    return FileResponse(thumb_path)


@router.post("/api/videos/{video_id}/vote")
def vote_video(
    video_id: str,
    payload: VoteRequest,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    if payload.action not in {"like", "unlike", "dislike", "undislike"}:
        raise HTTPException(
            status_code=400,
            detail="action must be 'like', 'unlike', 'dislike', or 'undislike'",
        )

    client_id = current_user.id
    with get_db() as db:

        target = db.scalar(select(Video).where(Video.id == video_id).with_for_update())
        if target is None:
            raise HTTPException(status_code=404, detail="Video not found")

        existing_vote = db.get(VideoVote, (client_id, video_id))
        prev_vote = existing_vote.vote if existing_vote else None
        now_ms = int(time.time() * 1000)
        current_vote: Optional[str] = prev_vote

        if payload.action == "like":
            if prev_vote != "like":
                target.likes = target.likes + 1
                if existing_vote is not None:
                    existing_vote.vote = "like"
                    existing_vote.updated_at = now_ms
                else:
                    _upsert_vote(db, client_id, video_id, "like", now_ms)
            current_vote = "like"
        elif payload.action == "unlike":
            if prev_vote == "like":
                target.likes = max(0, target.likes - 1)
                db.delete(existing_vote)
                current_vote = None
            elif prev_vote is None:
                target.likes = max(0, target.likes - 1)
                current_vote = None
        elif payload.action == "dislike":
            if prev_vote == "like":
                target.likes = max(0, target.likes - 1)
            if prev_vote != "dislike":
                if existing_vote is not None:
                    existing_vote.vote = "dislike"
                    existing_vote.updated_at = now_ms
                else:
                    _upsert_vote(db, client_id, video_id, "dislike", now_ms)
            current_vote = "dislike"
        elif payload.action == "undislike":
            if prev_vote == "dislike" and existing_vote is not None:
                db.delete(existing_vote)
                current_vote = None

        return {"likes": target.likes, "userVote": current_vote}


@router.get("/api/engagement")
def get_engagement(
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Fetch persisted votes and channel subscriptions for the authenticated user."""
    client_id = current_user.id
    with get_db() as db:
        vote_rows = db.scalars(
            select(VideoVote).where(VideoVote.client_id == client_id)
        ).all()
        sub_rows = db.scalars(
            select(Subscription.channel)
            .where(Subscription.client_id == client_id)
            .order_by(Subscription.created_at.asc())
        ).all()

    return {
        "votes": {row.video_id: row.vote for row in vote_rows},
        "subscriptions": list(sub_rows),
    }


@router.post("/api/subscriptions")
def toggle_subscription(
    payload: SubscriptionRequest,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    channel_name = payload.channel.strip()
    if not channel_name:
        raise HTTPException(status_code=400, detail="Channel name is required")
    if payload.action not in {"subscribe", "unsubscribe"}:
        raise HTTPException(
            status_code=400, detail="action must be 'subscribe' or 'unsubscribe'"
        )

    client_id = current_user.id
    now_ms = int(time.time() * 1000)

    with get_db() as db:
        _ensure_channel(db, channel_name, default_subscribers=0)
        existing_sub = db.get(Subscription, (client_id, channel_name))

        if payload.action == "subscribe":
            if existing_sub is None:
                db.add(
                    Subscription(
                        client_id=client_id,
                        channel=channel_name,
                        created_at=now_ms,
                    )
                )
            is_subscribed = True
        else:
            if existing_sub is not None:
                db.delete(existing_sub)
            is_subscribed = False

        db.flush()
        updated_subscribers = _sync_channel_subscribers(db, channel_name)

    return {
        "channel": channel_name,
        "subscribers": updated_subscribers,
        "subscribed": is_subscribed,
    }


@router.post("/api/videos/{video_id}/comments", status_code=status.HTTP_201_CREATED)
def add_comment(
    video_id: str,
    payload: CommentCreate,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    text_body = payload.text.strip()
    if not text_body:
        raise HTTPException(status_code=400, detail="Comment text cannot be empty")

    comment_id = f"c-{uuid.uuid4().hex[:8]}"
    now_ms = int(time.time() * 1000)

    with get_db() as db:
        exists = db.scalar(select(1).where(Video.id == video_id))
        if exists is None:
            raise HTTPException(status_code=404, detail="Video not found")

        if payload.author and payload.author.strip():
            author = payload.author.strip()
        else:
            profile = db.get(UserProfile, current_user.id)
            author = profile.display_name if profile is not None else current_user.username

        db.add(
            Comment(
                id=comment_id,
                video_id=video_id,
                author=author,
                text=text_body,
                created_at=now_ms,
                created_label="Just now",
                likes=0,
                owner_client_id=current_user.id,
            )
        )

    return {
        "id": comment_id,
        "author": author,
        "text": text_body,
        "createdAt": "Just now",
        "likes": 0,
    }


@router.delete("/api/videos/{video_id}/comments/{comment_id}")
def delete_comment(
    video_id: str,
    comment_id: str,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, str]:
    with get_db() as db:
        target_comment = db.scalar(
            select(Comment).where(Comment.id == comment_id, Comment.video_id == video_id)
        )
        if target_comment is None:
            raise HTTPException(status_code=404, detail="Comment not found")

        auth.ensure_can_control(
            current_user, target_comment.owner_client_id, resource_name="comment"
        )
        db.delete(target_comment)

    return {"deleted": comment_id}


@router.post("/api/videos/{video_id}/save")
def save_video_toggle(
    video_id: str,
    payload: Optional[SaveVideoRequest] = None,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    action = payload.action if payload else "toggle"
    if action not in {"toggle", "save", "unsave"}:
        raise HTTPException(
            status_code=400, detail="action must be 'toggle', 'save', or 'unsave'"
        )

    client_id = current_user.id
    now_ms = int(time.time() * 1000)

    with get_db() as db:
        exists = db.scalar(select(1).where(Video.id == video_id))
        if exists is None:
            raise HTTPException(status_code=404, detail="Video not found")

        profile = _ensure_profile(
            db,
            client_id,
            default_display_name=current_user.username,
            default_handle=f"@{current_user.username}",
        )
        current_saved = [vid for vid in (profile.saved_video_ids or []) if isinstance(vid, str)]
        currently_saved = video_id in current_saved

        if action == "save" or (action == "toggle" and not currently_saved):
            if not currently_saved:
                current_saved = [video_id, *current_saved]
            is_saved = True
        else:
            current_saved = [vid for vid in current_saved if vid != video_id]
            is_saved = False

        profile.saved_video_ids = current_saved
        profile.updated_at = now_ms

    return {"saved": is_saved, "savedVideoIds": current_saved}


def _resolve_target_profile_user(
    current_user: auth.AuthUser, requested_user_id: Optional[str]
) -> auth.AuthUser:
    target_user_id = (requested_user_id or "").strip() or current_user.id
    auth.ensure_can_control(current_user, target_user_id, resource_name="profile")
    if target_user_id == current_user.id:
        return current_user
    with auth.get_db() as auth_db:
        target_user = auth_db.get(auth.AuthUser, target_user_id)
        if target_user is None:
            raise HTTPException(status_code=404, detail="Target user not found")
        return target_user


@router.get("/api/profile")
def get_profile(
    request: Request,
    user_id: Optional[str] = Query(default=None, description="Owner-only target user ID"),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Fetch the user's profile, channel stats, uploaded videos, saved videos, and subscriptions."""
    target_user = _resolve_target_profile_user(current_user, user_id)
    with get_db() as db:
        profile = _ensure_profile(
            db,
            target_user.id,
            default_display_name=target_user.username,
            default_handle=f"@{target_user.username}",
        )
        return _build_profile_payload(
            db, profile, request, avatar_url=target_user.avatar_url
        )


def _apply_profile_update(
    payload: ProfileUpdate,
    request: Request,
    target_user: auth.AuthUser,
) -> Dict[str, Any]:
    client_id = target_user.id
    now_ms = int(time.time() * 1000)

    with get_db() as db:
        profile = _ensure_profile(
            db,
            client_id,
            default_display_name=target_user.username,
            default_handle=f"@{target_user.username}",
        )
        old_name = profile.display_name

        if payload.displayName is not None:
            new_name = payload.displayName.strip()
            if not new_name:
                raise HTTPException(status_code=400, detail="Display name cannot be empty")
            if len(new_name) > 60:
                raise HTTPException(status_code=400, detail="Display name must be <= 60 characters")
            profile.display_name = new_name

            if new_name != old_name:
                _ensure_channel(db, old_name, default_subscribers=0)
                _ensure_channel(db, new_name, default_subscribers=0)

                other_profile = db.scalar(
                    select(1).where(
                        UserProfile.client_id != client_id,
                        UserProfile.display_name == old_name,
                    )
                )
                other_video = db.scalar(
                    select(1).where(
                        Video.channel == old_name,
                        Video.owner_client_id.is_not(None),
                        Video.owner_client_id != client_id,
                    )
                )
                if other_profile is None and other_video is None:
                    db.execute(
                        text(
                            """
                            INSERT INTO subscriptions (client_id, channel, created_at)
                            SELECT client_id, :new_name, created_at
                            FROM subscriptions
                            WHERE channel = :old_name
                            ON CONFLICT (client_id, channel) DO NOTHING
                            """
                        ),
                        {"old_name": old_name, "new_name": new_name},
                    )
                    db.execute(
                        delete(Subscription).where(Subscription.channel == old_name)
                    )

                owner_filter = or_(
                    Video.owner_client_id == client_id,
                    and_(Video.owner_client_id.is_(None), Video.channel == old_name),
                )
                db.execute(
                    update(Video)
                    .where(owner_filter)
                    .values(channel=new_name)
                )
                _sync_channel_subscribers(db, old_name)
                _sync_channel_subscribers(db, new_name)

        if payload.handle is not None:
            cleaned_handle = re.sub(r"\s+", "", payload.handle.strip())
            if cleaned_handle and not cleaned_handle.startswith("@"):
                cleaned_handle = f"@{cleaned_handle}"
            profile.handle = cleaned_handle or "@yourchannel"

        if payload.bio is not None:
            profile.bio = payload.bio.strip()[:300]

        if payload.avatarColor is not None and payload.avatarColor.strip():
            profile.avatar_color = payload.avatarColor.strip()[:120]

        profile.updated_at = now_ms
        db.flush()
        return _build_profile_payload(
            db, profile, request, avatar_url=target_user.avatar_url
        )


@router.put("/api/profile")
def put_profile(
    payload: ProfileUpdate,
    request: Request,
    user_id: Optional[str] = Query(default=None, description="Owner-only target user ID"),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    target_user = _resolve_target_profile_user(current_user, user_id)
    return _apply_profile_update(payload, request, target_user)


@router.patch("/api/profile")
def patch_profile(
    payload: ProfileUpdate,
    request: Request,
    user_id: Optional[str] = Query(default=None, description="Owner-only target user ID"),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    target_user = _resolve_target_profile_user(current_user, user_id)
    return _apply_profile_update(payload, request, target_user)


@router.delete("/api/profile")
def delete_profile(
    user_id: Optional[str] = Query(default=None, description="Owner-only target user ID"),
    delete_videos: bool = Query(
        default=False,
        description="Also delete videos uploaded by this profile",
    ),
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, Any]:
    """Delete/reset a user's profile, votes, and subscriptions (and optionally owned videos)."""
    target_user = _resolve_target_profile_user(current_user, user_id)
    client_id = target_user.id
    paths_to_unlink: List[str] = []
    deleted_video_ids: List[str] = []

    with get_db() as db:
        profile = db.get(UserProfile, client_id)

        # Roll back subscriber counts contributed by this client's subscriptions.
        sub_channels = db.scalars(
            select(Subscription.channel).where(Subscription.client_id == client_id)
        ).all()
        if sub_channels:
            db.execute(
                delete(Subscription).where(Subscription.client_id == client_id)
            )
            db.flush()
            for ch_name in sub_channels:
                _sync_channel_subscribers(db, ch_name)

        # Roll back likes contributed by this client's video votes.
        liked_video_ids = db.scalars(
            select(VideoVote.video_id).where(
                VideoVote.client_id == client_id, VideoVote.vote == "like"
            )
        ).all()
        if liked_video_ids:
            db.execute(
                update(Video)
                .where(Video.id.in_(liked_video_ids))
                .values(likes=func.greatest(0, Video.likes - 1))
            )
        db.execute(delete(VideoVote).where(VideoVote.client_id == client_id))

        if delete_videos:
            owned_filter = (
                or_(
                    Video.owner_client_id == client_id,
                    and_(
                        Video.owner_client_id.is_(None),
                        Video.channel == profile.display_name,
                    ),
                )
                if profile is not None
                else Video.owner_client_id == client_id
            )
            deleted_rows = db.execute(
                delete(Video)
                .where(owned_filter)
                .returning(Video.id, Video.file_path, Video.thumbnail_path)
            ).all()
            for vid, fpath, tpath in deleted_rows:
                deleted_video_ids.append(vid)
                if fpath:
                    paths_to_unlink.append(fpath)
                if tpath:
                    paths_to_unlink.append(tpath)

        if profile is not None:
            db.delete(profile)

    for path_str in paths_to_unlink:
        Path(path_str).unlink(missing_ok=True)
    for vid in deleted_video_ids:
        _clear_video_variants(vid)

    return {
        "deleted": True,
        "clientId": client_id,
        "deletedVideos": deleted_video_ids,
    }


@router.delete("/api/videos/{video_id}")
def delete_video(
    video_id: str,
    current_user: auth.AuthUser = Depends(auth.get_current_user),
) -> Dict[str, str]:
    with get_db() as db:
        target = db.get(Video, video_id)
        if target is None:
            raise HTTPException(status_code=404, detail="Video not found")

        auth.ensure_can_control(current_user, target.owner_client_id, resource_name="video")
        paths = (target.file_path, target.thumbnail_path)
        db.delete(target)

    for path_str in paths:
        if path_str:
            Path(path_str).unlink(missing_ok=True)
    _clear_video_variants(video_id)

    return {"deleted": video_id}


app.include_router(router)
app.include_router(auth.api_auth_router)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "api:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        timeout_keep_alive=UVICORN_KEEP_ALIVE_TIMEOUT,
        timeout_graceful_shutdown=UVICORN_GRACEFUL_SHUTDOWN_TIMEOUT,
    )
