"""Single-owner JWT authentication and ownership authorization module for StreamFlow.

Rules enforced by this module:
1. Only ONE user in PostgreSQL can have the ``owner`` role (enforced both in code
   and via a PostgreSQL partial unique index ``uq_auth_single_owner``).
2. The single ``owner`` can control all data across the application.
3. Every other user (``role == "user"``) can only control their own data and is
   blocked (HTTP 403) from controlling any other user's data.
4. Login issues HS256 JWT tokens via PyJWT (``encode_access_token``) and protected
   endpoints/dependencies verify tokens via ``decode_access_token``.
"""

from __future__ import annotations

import asyncio
import mimetypes
import os
import re
import threading
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Literal, Mapping, Optional, Union

import bcrypt
import jwt
from fastapi import APIRouter, Depends, FastAPI, File, HTTPException, Request, UploadFile, status
from fastapi.responses import FileResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import BigInteger, Boolean, Index, Text, create_engine, event, or_, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

# ---------- Configuration ----------

DEFAULT_DATABASE_URL = "postgresql+psycopg://postgres:postgres@localhost:5432/streamflow"
SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SAFE_USER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")

BASE_DIR = Path(__file__).resolve().parent
MEDIA_DIR = Path(os.environ.get("MEDIA_DIR", str(BASE_DIR / "media")))
AVATARS_DIR = Path(os.environ.get("AVATARS_DIR", str(MEDIA_DIR / "avatars")))
ALLOWED_AVATAR_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}
AVATAR_EXT_BY_CONTENT_TYPE = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
}
MAX_AVATAR_BYTES = int(os.environ.get("MAX_AVATAR_BYTES", str(5 * 1024 * 1024)))
AVATAR_CHUNK_SIZE = 64 * 1024
UPLOAD_CHUNK_TIMEOUT_SECONDS = max(
    0.05, float(os.environ.get("UPLOAD_CHUNK_TIMEOUT_SECONDS", "30"))
)

OWNER_ROLE = "owner"
USER_ROLE = "user"
VALID_ROLES = {OWNER_ROLE, USER_ROLE}

JWT_SECRET_KEY = os.environ.get(
    "JWT_SECRET_KEY", "streamflow-dev-jwt-secret-change-in-production-32b"
)
JWT_ALGORITHM = os.environ.get("JWT_ALGORITHM", "HS256")
JWT_EXPIRE_MINUTES = int(os.environ.get("JWT_EXPIRE_MINUTES", "1440"))

OWNER_USERNAME = (os.environ.get("OWNER_USERNAME", "owner").strip().lower()) or "owner"
OWNER_EMAIL = (
    os.environ.get("OWNER_EMAIL", "owner@streamflow.local").strip().lower()
) or "owner@streamflow.local"
OWNER_PASSWORD = os.environ.get("OWNER_PASSWORD", "owner12345")
OWNER_PASSWORD_HASH = os.environ.get("OWNER_PASSWORD_HASH", "").strip()


def _normalize_database_url(url: str) -> str:
    """Ensure PostgreSQL URLs default to the psycopg (v3) SQLAlchemy dialect."""
    cleaned = url.strip()
    if cleaned.startswith("postgres://"):
        return "postgresql+psycopg://" + cleaned[len("postgres://") :]
    if cleaned.startswith("postgresql://"):
        return "postgresql+psycopg://" + cleaned[len("postgresql://") :]
    return cleaned


DATABASE_URL = _normalize_database_url(os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL))


# ---------- SQLAlchemy ORM Model ----------


class AuthBase(DeclarativeBase):
    pass


class AuthUser(AuthBase):
    __tablename__ = "auth_users"
    __table_args__ = (
        # PostgreSQL partial unique index guaranteeing at most one owner account.
        Index(
            "uq_auth_single_owner",
            "role",
            unique=True,
            postgresql_where=text("role = 'owner'"),
        ),
    )

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    username: Mapped[str] = mapped_column(Text, unique=True, nullable=False, index=True)
    email: Mapped[str] = mapped_column(Text, unique=True, nullable=False, index=True)
    password_hash: Mapped[str] = mapped_column(Text, nullable=False)
    role: Mapped[str] = mapped_column(
        Text, nullable=False, default=USER_ROLE, server_default=USER_ROLE
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    avatar_url: Mapped[Optional[str]] = mapped_column(Text, nullable=True, default=None)
    created_at: Mapped[int] = mapped_column(BigInteger, nullable=False)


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


def _build_engine_unlocked(database_url: str, schema: Optional[str] = None) -> Engine:
    new_engine = create_engine(database_url, pool_pre_ping=True, future=True)
    if schema is not None:

        @event.listens_for(new_engine, "connect")
        def _set_search_path(dbapi_connection: Any, _connection_record: Any) -> None:
            with dbapi_connection.cursor() as cur:
                cur.execute(f'SET search_path TO "{schema}"')
            dbapi_connection.commit()

    return new_engine


def configure_database(
    database_url: Optional[str] = None, schema: Optional[str] = None
) -> Engine:
    """Configure or reconfigure the auth module's SQLAlchemy engine and session pool."""
    global DATABASE_URL, _engine, _session_factory, _active_url, _active_schema

    target_url = _normalize_database_url(database_url or DATABASE_URL)
    valid_schema = _validate_schema_name(schema)

    with _engine_lock:
        if _engine is not None:
            _engine.dispose()
        DATABASE_URL = target_url
        _active_url = target_url
        _active_schema = valid_schema
        _engine = _build_engine_unlocked(target_url, valid_schema)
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


# ---------- Password Hashing (bcrypt) ----------


def hash_password(plain_password: str) -> str:
    """Hash a plaintext password with bcrypt (max 72 UTF-8 bytes)."""
    encoded = plain_password.encode("utf-8")
    if not encoded:
        raise ValueError("Password cannot be empty")
    if len(encoded) > 72:
        raise ValueError("Password must not exceed 72 UTF-8 bytes")
    return bcrypt.hashpw(encoded, bcrypt.gensalt()).decode("utf-8")


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against a stored bcrypt hash."""
    if not plain_password or not password_hash:
        return False
    encoded = plain_password.encode("utf-8")
    if len(encoded) > 72:
        return False
    try:
        return bcrypt.checkpw(encoded, password_hash.encode("utf-8"))
    except ValueError:
        return False


# ---------- Database Initialization & Single-Owner Seeding ----------


def _seed_single_owner(db: Session) -> AuthUser:
    """Ensure the single owner account exists; never creates a second owner."""
    existing_owner = db.scalar(select(AuthUser).where(AuthUser.role == OWNER_ROLE))
    if existing_owner is not None:
        return existing_owner

    password_digest = OWNER_PASSWORD_HASH or hash_password(OWNER_PASSWORD)
    owner = AuthUser(
        id="usr-owner",
        username=OWNER_USERNAME,
        email=OWNER_EMAIL,
        password_hash=password_digest,
        role=OWNER_ROLE,
        is_active=True,
        created_at=int(time.time() * 1000),
    )
    db.add(owner)
    try:
        db.flush()
        return owner
    except IntegrityError:
        db.rollback()
        existing_owner = db.scalar(select(AuthUser).where(AuthUser.role == OWNER_ROLE))
        if existing_owner is not None:
            return existing_owner
        raise


def init_auth_db(database_url: Optional[str] = None, schema: Optional[str] = None) -> None:
    """Create the auth_users table/constraints in PostgreSQL and seed the sole owner."""
    if database_url is not None or schema is not None:
        engine = configure_database(database_url, schema=schema)
    else:
        engine = get_engine()

    if _active_schema is not None:
        with engine.begin() as conn:
            conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{_active_schema}"'))

    AVATARS_DIR.mkdir(parents=True, exist_ok=True)
    AuthBase.metadata.create_all(bind=engine)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE auth_users ADD COLUMN IF NOT EXISTS avatar_url TEXT"))

    with get_db() as db:
        _seed_single_owner(db)


init_db = init_auth_db


def create_user(
    db: Session,
    *,
    username: str,
    email: str,
    password: str,
    role: str = USER_ROLE,
) -> AuthUser:
    """Create a user account while enforcing the single-owner invariant."""
    clean_username = username.strip().lower()
    clean_email = email.strip().lower()
    if role not in VALID_ROLES:
        raise HTTPException(status_code=400, detail=f"Invalid role: {role!r}")

    if role == OWNER_ROLE:
        existing_owner = db.scalar(select(AuthUser).where(AuthUser.role == OWNER_ROLE))
        if existing_owner is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="An owner account already exists; only one owner is allowed.",
            )

    conflict = db.scalar(
        select(AuthUser).where(
            or_(AuthUser.username == clean_username, AuthUser.email == clean_email)
        )
    )
    if conflict is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Username or email is already registered.",
        )

    try:
        password_digest = hash_password(password)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    new_user = AuthUser(
        id="usr-owner" if role == OWNER_ROLE else f"usr-{uuid.uuid4().hex[:12]}",
        username=clean_username,
        email=clean_email,
        password_hash=password_digest,
        role=role,
        is_active=True,
        created_at=int(time.time() * 1000),
    )
    db.add(new_user)
    try:
        db.flush()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Account conflicts with an existing user or single-owner constraint.",
        ) from exc

    return new_user


# ---------- Pydantic Schemas ----------


class RegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(min_length=2, max_length=40)
    email: str = Field(min_length=3, max_length=120)
    password: str = Field(min_length=6, max_length=72)

    @field_validator("username")
    @classmethod
    def valid_username(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if not re.match(r"^[a-z0-9_.-]{2,40}$", cleaned):
            raise ValueError(
                "username must be 2-40 chars of letters, numbers, '_', '.', or '-'"
            )
        return cleaned

    @field_validator("email")
    @classmethod
    def valid_email(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if "@" not in cleaned or "." not in cleaned.split("@", 1)[-1]:
            raise ValueError("Invalid email address")
        return cleaned

    @field_validator("password")
    @classmethod
    def valid_password_bytes(cls, value: str) -> str:
        if len(value.encode("utf-8")) > 72:
            raise ValueError("Password must not exceed 72 UTF-8 bytes")
        return value


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(min_length=1, description="Username or email")
    password: str = Field(min_length=1, max_length=72)


class DecodeTokenRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    token: str = Field(min_length=1)


class AccessCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ownerId: Optional[str] = None
    resource: str = "data"


class UserPublic(BaseModel):
    id: str
    username: str
    email: str
    role: Literal["owner", "user"]
    isActive: bool
    avatarUrl: Optional[str] = None
    createdAt: int


class TokenPayload(BaseModel):
    sub: str
    username: str
    role: Literal["owner", "user"]
    type: Literal["access"]
    iat: int
    exp: int


class TokenResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int
    user: UserPublic


def request_base_url(request: Request) -> str:
    """Resolve client-facing base URL, honoring X-Forwarded-* proxy headers."""
    forwarded_proto = (
        (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
    )
    forwarded_host = (request.headers.get("x-forwarded-host") or "").split(",")[0].strip()
    host_header = forwarded_host or (request.headers.get("host") or "").strip()

    if host_header:
        scheme = (
            forwarded_proto
            if forwarded_proto in {"http", "https"}
            else (request.url.scheme or "http")
        )
        return f"{scheme}://{host_header}".rstrip("/")

    base = str(request.base_url).rstrip("/")
    if forwarded_proto in {"http", "https"} and "://" in base:
        _, rest = base.split("://", 1)
        return f"{forwarded_proto}://{rest}"
    return base


def resolve_avatar_url(
    raw_url: Optional[str], request: Optional[Request] = None
) -> Optional[str]:
    """Convert stored avatar path into an accessible URL when request context is available."""
    cleaned = (raw_url or "").strip()
    if not cleaned:
        return None
    if cleaned.startswith("/") and request is not None:
        return f"{request_base_url(request)}{cleaned}"
    return cleaned


def _find_avatar_files(user_id: str) -> List[Path]:
    if not SAFE_USER_ID_RE.match(user_id) or not AVATARS_DIR.is_dir():
        return []
    return sorted(
        p
        for p in AVATARS_DIR.glob(f"{user_id}.*")
        if p.is_file() and p.suffix.lower() in ALLOWED_AVATAR_EXTENSIONS
    )


def _delete_avatar_files(user_id: str, keep: Optional[Path] = None) -> None:
    for candidate in _find_avatar_files(user_id):
        if keep is not None and candidate.resolve() == keep.resolve():
            continue
        candidate.unlink(missing_ok=True)


def user_to_public(
    user: AuthUser, request: Optional[Request] = None
) -> UserPublic:
    return UserPublic(
        id=user.id,
        username=user.username,
        email=user.email,
        role=user.role,  # type: ignore[arg-type]
        isActive=user.is_active,
        avatarUrl=resolve_avatar_url(user.avatar_url, request=request),
        createdAt=user.created_at,
    )


# ---------- JWT Encode & Decode (PyJWT) ----------


def encode_access_token(
    user: Union[AuthUser, Mapping[str, Any]],
    *,
    expires_minutes: Optional[int] = None,
    secret_key: Optional[str] = None,
    algorithm: Optional[str] = None,
) -> str:
    """Encode a signed JWT access token for an authenticated user."""
    ttl_minutes = JWT_EXPIRE_MINUTES if expires_minutes is None else expires_minutes
    now = datetime.now(timezone.utc)
    exp = now + timedelta(minutes=ttl_minutes)

    if isinstance(user, Mapping):
        user_id = str(user["id"])
        username = str(user["username"])
        role = str(user["role"])
    else:
        user_id = user.id
        username = user.username
        role = user.role

    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role for JWT: {role!r}")

    payload = {
        "sub": user_id,
        "username": username,
        "role": role,
        "type": "access",
        "iat": int(now.timestamp()),
        "exp": int(exp.timestamp()),
    }
    key = secret_key or JWT_SECRET_KEY
    algo = algorithm or JWT_ALGORITHM
    return jwt.encode(payload, key, algorithm=algo)


create_access_token = encode_access_token


def decode_access_token(
    token: str,
    *,
    secret_key: Optional[str] = None,
    algorithms: Optional[List[str]] = None,
) -> TokenPayload:
    """Decode and validate a JWT access token, returning its structured claims."""
    key = secret_key or JWT_SECRET_KEY
    algos = algorithms or [JWT_ALGORITHM]
    try:
        raw_claims = jwt.decode(
            token,
            key,
            algorithms=algos,
            options={"require": ["sub", "username", "role", "type", "iat", "exp"]},
        )
        if raw_claims.get("type") != "access" or raw_claims.get("role") not in VALID_ROLES:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid authentication token claims",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return TokenPayload.model_validate(raw_claims)
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication token has expired",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc


decode_token = decode_access_token


# ---------- Authentication & Authorization Dependencies ----------

bearer_scheme = HTTPBearer(auto_error=False)


def _load_user_from_token(token: str) -> AuthUser:
    claims = decode_access_token(token)
    with get_db() as db:
        user = db.get(AuthUser, claims.sub)
        if user is None or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User account not found or inactive",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if user.role != claims.role:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Token role no longer matches account",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return user


def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> AuthUser:
    """FastAPI dependency requiring a valid Bearer JWT and returning the AuthUser."""
    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Bearer authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return _load_user_from_token(credentials.credentials)


def get_optional_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> Optional[AuthUser]:
    """Return the authenticated AuthUser if Bearer credentials are present, else None."""
    if credentials is None or not credentials.credentials:
        return None
    if credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authorization header must use Bearer scheme",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return _load_user_from_token(credentials.credentials)


def is_owner(user: Union[AuthUser, TokenPayload]) -> bool:
    """Return True only when the user is the sole owner."""
    return user.role == OWNER_ROLE


def can_control_data(
    current_user: Union[AuthUser, TokenPayload],
    resource_owner_id: Optional[str],
) -> bool:
    """Allow the sole owner to control all data; non-owners may only control their own."""
    if current_user.role == OWNER_ROLE:
        return True
    user_id = current_user.id if isinstance(current_user, AuthUser) else current_user.sub
    return bool(resource_owner_id) and user_id == resource_owner_id


def ensure_can_control(
    current_user: AuthUser,
    resource_owner_id: Optional[str],
    resource_name: str = "data",
) -> AuthUser:
    """Authorize owner for all data or non-owner for own data; otherwise raise 403."""
    if not can_control_data(current_user, resource_owner_id):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Forbidden: only the owner or record creator can control this {resource_name}.",
        )
    return current_user


def require_owner(current_user: AuthUser = Depends(get_current_user)) -> AuthUser:
    """FastAPI dependency restricting an endpoint strictly to the single owner."""
    if current_user.role != OWNER_ROLE:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: only the owner can perform this action.",
        )
    return current_user


def require_owner_or_self(
    owner_id_resolver: Callable[[Request], Optional[str]],
    resource_name: str = "data",
) -> Callable[..., AuthUser]:
    """Dependency factory enforcing owner-all / user-own-only access for a route."""

    def _dependency(
        request: Request,
        current_user: AuthUser = Depends(get_current_user),
    ) -> AuthUser:
        target_owner_id = owner_id_resolver(request)
        return ensure_can_control(current_user, target_owner_id, resource_name=resource_name)

    return _dependency


# ---------- Auth API Routers ----------

router = APIRouter(prefix="/auth", tags=["auth"])
api_auth_router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", response_model=TokenResponse, status_code=status.HTTP_201_CREATED)
def register_user(payload: RegisterRequest, request: Request) -> TokenResponse:
    """Register a standard user account (never owner) and return a signed JWT."""
    with get_db() as db:
        user = create_user(
            db,
            username=payload.username,
            email=payload.email,
            password=payload.password,
            role=USER_ROLE,
        )

    token = encode_access_token(user)
    return TokenResponse(
        access_token=token,
        expires_in=JWT_EXPIRE_MINUTES * 60,
        user=user_to_public(user, request=request),
    )


@router.post("/login", response_model=TokenResponse)
def login_user(payload: LoginRequest, request: Request) -> TokenResponse:
    """Authenticate an owner or user by username/email + password and encode a JWT."""
    identifier = payload.username.strip().lower()
    with get_db() as db:
        user = db.scalar(
            select(AuthUser).where(
                or_(AuthUser.username == identifier, AuthUser.email == identifier)
            )
        )

    if user is None or not user.is_active or not verify_password(payload.password, user.password_hash):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid username/email or password",
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = encode_access_token(user)
    return TokenResponse(
        access_token=token,
        expires_in=JWT_EXPIRE_MINUTES * 60,
        user=user_to_public(user, request=request),
    )


@router.post("/decode", response_model=TokenPayload)
def decode_jwt_endpoint(
    payload: Optional[DecodeTokenRequest] = None,
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> TokenPayload:
    """Decode and validate a JWT provided in the JSON body or Bearer header."""
    raw_token = payload.token if payload is not None else (credentials.credentials if credentials else "")
    if not raw_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="No JWT token supplied",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return decode_access_token(raw_token)


@router.get("/me", response_model=UserPublic)
def get_me(
    request: Request,
    current_user: AuthUser = Depends(get_current_user),
) -> UserPublic:
    """Return the authenticated user's profile decoded from their JWT."""
    return user_to_public(current_user, request=request)


async def _handle_avatar_upload(
    request: Request,
    upload: Optional[UploadFile],
    current_user: AuthUser,
) -> UserPublic:
    if upload is None:
        raise HTTPException(status_code=400, detail="Avatar image file is required.")

    raw_ext = Path(upload.filename or "").suffix.lower()
    content_type = (upload.content_type or "").split(";")[0].strip().lower()
    if raw_ext in ALLOWED_AVATAR_EXTENSIONS:
        ext = raw_ext
    elif content_type in AVATAR_EXT_BY_CONTENT_TYPE:
        ext = AVATAR_EXT_BY_CONTENT_TYPE[content_type]
    else:
        await upload.close()
        raise HTTPException(
            status_code=400,
            detail="Unsupported avatar image format. Use PNG, JPG, WEBP, or GIF.",
        )

    if not SAFE_USER_ID_RE.match(current_user.id):
        await upload.close()
        raise HTTPException(status_code=400, detail="Invalid user identifier for avatar.")

    AVATARS_DIR.mkdir(parents=True, exist_ok=True)
    tmp_path = AVATARS_DIR / f"{current_user.id}.{uuid.uuid4().hex}.tmp"
    dest_path = AVATARS_DIR / f"{current_user.id}{ext}"
    total_bytes = 0

    try:
        with tmp_path.open("wb") as out_file:
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        upload.read(AVATAR_CHUNK_SIZE),
                        timeout=UPLOAD_CHUNK_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError as exc:
                    raise HTTPException(
                        status_code=status.HTTP_408_REQUEST_TIMEOUT,
                        detail="Avatar upload timed out while reading stream.",
                    ) from exc
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > MAX_AVATAR_BYTES:
                    raise HTTPException(
                        status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                        detail=f"Avatar image must be <= {MAX_AVATAR_BYTES // (1024 * 1024)} MB.",
                    )
                out_file.write(chunk)

        if total_bytes == 0:
            raise HTTPException(status_code=400, detail="Uploaded avatar image is empty.")

        os.replace(tmp_path, dest_path)
        _delete_avatar_files(current_user.id, keep=dest_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        await upload.close()

    stored_url = f"/api/auth/users/{current_user.id}/avatar?v={int(time.time() * 1000)}"
    with get_db() as db:
        user_row = db.get(AuthUser, current_user.id)
        if user_row is None:
            raise HTTPException(status_code=404, detail="User not found")
        user_row.avatar_url = stored_url
        db.flush()
        db.refresh(user_row)
        return user_to_public(user_row, request=request)


def _handle_avatar_delete(request: Request, current_user: AuthUser) -> UserPublic:
    _delete_avatar_files(current_user.id)
    with get_db() as db:
        user_row = db.get(AuthUser, current_user.id)
        if user_row is None:
            raise HTTPException(status_code=404, detail="User not found")
        user_row.avatar_url = None
        db.flush()
        db.refresh(user_row)
        return user_to_public(user_row, request=request)


def _serve_user_avatar(user_id: str):
    if not SAFE_USER_ID_RE.match(user_id):
        raise HTTPException(status_code=404, detail="Avatar not found")

    with get_db() as db:
        avatar_url = db.scalar(
            select(AuthUser.avatar_url).where(AuthUser.id == user_id)
        )
    if not avatar_url:
        raise HTTPException(status_code=404, detail="Avatar not found")

    files = _find_avatar_files(user_id)
    if not files:
        raise HTTPException(status_code=404, detail="Avatar file missing")

    avatar_file = files[-1]
    media_type = mimetypes.guess_type(avatar_file.name)[0] or "image/jpeg"
    return FileResponse(
        avatar_file,
        media_type=media_type,
        headers={"Cache-Control": "public, max-age=60"},
    )


@api_auth_router.post("/me/avatar", response_model=UserPublic)
@router.post("/me/avatar", response_model=UserPublic)
async def upload_my_avatar(
    request: Request,
    file: Optional[UploadFile] = File(default=None),
    avatar: Optional[UploadFile] = File(default=None),
    current_user: AuthUser = Depends(get_current_user),
) -> UserPublic:
    """Upload and persist a profile picture for the currently authenticated user."""
    return await _handle_avatar_upload(request, file or avatar, current_user)


@api_auth_router.delete("/me/avatar", response_model=UserPublic)
@router.delete("/me/avatar", response_model=UserPublic)
def delete_my_avatar(
    request: Request,
    current_user: AuthUser = Depends(get_current_user),
) -> UserPublic:
    """Remove the currently authenticated user's profile picture."""
    return _handle_avatar_delete(request, current_user)


@api_auth_router.get("/users/{user_id}/avatar")
@router.get("/users/{user_id}/avatar")
def get_user_avatar(user_id: str):
    """Serve a user's stored profile picture."""
    return _serve_user_avatar(user_id)


@router.post("/check-access")
def check_access(
    payload: AccessCheckRequest,
    current_user: AuthUser = Depends(get_current_user),
) -> Dict[str, Any]:
    """Verify whether the current JWT user may control the specified owner's data."""
    ensure_can_control(current_user, payload.ownerId, resource_name=payload.resource)
    return {
        "allowed": True,
        "userId": current_user.id,
        "role": current_user.role,
        "ownerId": payload.ownerId,
    }


@router.get("/users", response_model=List[UserPublic])
def list_users(
    request: Request,
    _owner: AuthUser = Depends(require_owner),
) -> List[UserPublic]:
    """Owner-only endpoint listing all registered accounts."""
    with get_db() as db:
        rows = db.scalars(select(AuthUser).order_by(AuthUser.created_at.asc())).all()
    return [user_to_public(u, request=request) for u in rows]


@router.delete("/users/{user_id}")
def delete_user_account(
    user_id: str,
    current_user: AuthUser = Depends(get_current_user),
) -> Dict[str, str]:
    """Allow the owner to delete any non-owner account, or a user to delete only their own."""
    ensure_can_control(current_user, user_id, resource_name="user account")
    with get_db() as db:
        target = db.get(AuthUser, user_id)
        if target is None:
            raise HTTPException(status_code=404, detail="User not found")
        if target.role == OWNER_ROLE:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot delete the sole owner account.",
            )
        db.delete(target)
    _delete_avatar_files(user_id)
    return {"deleted": user_id}


# ---------- Standalone FastAPI App (Optional Direct Run) ----------


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_auth_db()
    try:
        yield
    finally:
        dispose_database()


app = FastAPI(title="StreamFlow Auth API", version="1.0.0", lifespan=lifespan)
app.include_router(router)
app.include_router(api_auth_router)


@app.get("/health")
def auth_health() -> Dict[str, str]:
    with get_db() as db:
        db.execute(text("SELECT 1")).scalar_one()
    return {"status": "ok", "service": "auth", "dialect": "postgresql"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("auth:app", host="0.0.0.0", port=8001, reload=True)
