"""FastAPI backend using persistent PostgreSQL storage (SQLAlchemy + psycopg) for Home, Upload, and Watch pages."""

from __future__ import annotations

import asyncio
import json
import mimetypes
import os
import re
import sys
import threading
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

from fastapi import APIRouter, Depends, FastAPI, File, Form, HTTPException, Query, Request, UploadFile, status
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

# ---------- Persistent PostgreSQL & Media Storage Configuration ----------

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_DATABASE_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/streamflow"
MEDIA_DIR = Path(os.environ.get("MEDIA_DIR", str(BASE_DIR / "media")))
VIDEOS_DIR = MEDIA_DIR / "videos"
THUMBNAILS_DIR = MEDIA_DIR / "thumbnails"

ALLOWED_VIDEO_EXTENSIONS = {".mp4", ".webm", ".mov", ".mkv", ".avi", ".m4v"}
ALLOWED_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
CHUNK_SIZE = 1024 * 1024  # 1 MB chunks for file uploads and HTTP byte-range streaming
SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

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


def _row_to_video(
    row: Video,
    request: Request,
    comments: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Convert a SQLAlchemy Video model into the JSON payload expected by the React UI."""
    base = str(request.base_url).rstrip("/")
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
        if path.endswith("/stream") and method == "GET":
            await self.app(scope, receive, send)
            return

        timeout = (
            UPLOAD_TIMEOUT_SECONDS
            if (path == "/api/videos" and method == "POST")
            else REQUEST_TIMEOUT_SECONDS
        )
        if timeout <= 0:
            await self.app(scope, receive, send)
            return

        response_started = False

        async def guarded_send(message: Dict[str, Any]) -> None:
            nonlocal response_started
            if message["type"] == "http.response.start":
                response_started = True
            await send(message)

        try:
            await asyncio.wait_for(self.app(scope, receive, guarded_send), timeout=timeout)
        except asyncio.TimeoutError:
            if not response_started:
                resp = JSONResponse(
                    status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                    content={"detail": f"Request timed out after {timeout:g}s."},
                )
                await resp(scope, receive, send)


app = FastAPI(title="StreamFlow Video API", version="2.0.0", lifespan=lifespan)
router = APIRouter()

app.add_middleware(RequestTimeoutMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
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


# 2. UPLOAD PAGE: POST /api/videos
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
            thumb_ext = Path(thumbnail.filename or "thumb.jpg").suffix.lower() or ".jpg"
            if thumb_ext not in ALLOWED_IMAGE_EXTENSIONS and not (thumbnail.content_type or "").startswith("image/"):
                raise HTTPException(status_code=400, detail="Unsupported thumbnail image format.")

            thumb_path = THUMBNAILS_DIR / f"{video_id}{thumb_ext}"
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
                saved_thumb_path = thumb_path
            finally:
                await thumbnail.close()

        parsed_tags = [t.strip().lstrip("#") for t in tags.split(",") if t.strip()]
        explicit_channel = channel.strip()
        client_id = current_user.id
        now_ms = int(time.time() * 1000)

        with get_db() as db:
            if explicit_channel:
                channel_name = explicit_channel
            else:
                profile = _ensure_profile(
                    db,
                    client_id,
                    default_display_name=current_user.username,
                    default_handle=f"@{current_user.username}",
                )
                channel_name = profile.display_name
            channel_subs = _sync_channel_subscribers(db, channel_name)
            new_video = Video(
                id=video_id,
                title=clean_title,
                description=description.strip(),
                channel=channel_name,
                subscribers=channel_subs,
                views=0,
                created_at=now_ms,
                duration=duration.strip() or "0:00",
                category=category.strip() or "Tech",
                tags=parsed_tags,
                visibility=visibility.strip() or "Public",
                thumbnail_path=str(saved_thumb_path) if saved_thumb_path else "",
                thumbnail_url="",
                accent_gradient="linear-gradient(135deg, #e11d48 0%, #2563eb 100%)",
                file_path=str(saved_video_path) if saved_video_path else "",
                remote_stream_url=remote_url,
                likes=0,
                owner_client_id=client_id,
            )
            db.add(new_video)
            db.flush()
            db.refresh(new_video)

        return _row_to_video(new_video, request, [])
    except Exception:
        if saved_video_path:
            saved_video_path.unlink(missing_ok=True)
        if saved_thumb_path:
            saved_thumb_path.unlink(missing_ok=True)
        raise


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


# 4. VIDEO STREAMING (HTTP Byte-Range 206): GET /api/videos/{video_id}/stream
@router.get("/api/videos/{video_id}/stream")
def stream_video(video_id: str, request: Request):
    """Stream video bytes with HTTP 206 Range support for smooth seeking in <video>."""
    with get_db() as db:
        target = db.execute(
            select(Video.file_path, Video.remote_stream_url).where(Video.id == video_id)
        ).first()

    if target is None:
        raise HTTPException(status_code=404, detail="Video not found")

    file_path_str, remote_url = target
    if not file_path_str:
        if remote_url:
            return RedirectResponse(url=remote_url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)
        raise HTTPException(status_code=404, detail="No media stream attached to this video")

    file_path = Path(file_path_str)
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="Video file missing on server")

    file_size = file_path.stat().st_size
    media_type = mimetypes.guess_type(file_path.name)[0] or "video/mp4"

    if file_size == 0:
        return StreamingResponse(
            iter(()),
            status_code=200,
            media_type=media_type,
            headers={"Content-Length": "0"},
        )

    range_header = request.headers.get("range")
    if not range_header:
        return StreamingResponse(
            _iter_file_range(file_path, 0, file_size - 1),
            status_code=200,
            media_type=media_type,
            headers={"Accept-Ranges": "bytes", "Content-Length": str(file_size)},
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
    return StreamingResponse(
        _iter_file_range(file_path, start, end),
        status_code=status.HTTP_206_PARTIAL_CONTENT,
        media_type=media_type,
        headers={
            "Content-Range": f"bytes {start}-{end}/{file_size}",
            "Accept-Ranges": "bytes",
            "Content-Length": str(content_length),
        },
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
