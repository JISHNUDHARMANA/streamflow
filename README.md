# StreamFlow

Self-hosted full-stack video streaming and upload platform powered by **React + Vite (`Nginx`)**, **FastAPI (`Backend/main.py`)**, **PostgreSQL**, **Redis**, and **FFmpeg**, deployed on **Railway.app**.

### Key Capabilities

- **HTTP `206 Partial Content` Byte-Range Streaming:** Instant video seeking and streaming directly from FastAPI with proxy-aware URL generation (`X-Forwarded-Proto` / `X-Forwarded-Host`).
- **Resumable Chunked Uploads:** Automatic 10 MB sequential chunked uploads (`PUT /api/uploads/{id}/chunks/{index}`) above 25 MB, with restart-safe upload session recovery (`recover_interrupted_upload_sessions`).
- **FFmpeg Media Pipeline:** Automatic metadata probing (`ffprobe`), resolution preset transcoding (`1080p`, `720p`, `480p`, `360p`), and multi-audio track muxing.
- **Single-Owner JWT Auth & Role Enforcement:** `bcrypt`-hashed credentials, HS256 JWT tokens (`Backend/auth.py`), PostgreSQL single-owner uniqueness constraint (`uq_auth_single_owner`), and avatar uploads.
- **Redis Per-Task Rate Limiting:** Atomic Lua fixed-window and sliding-window throttling (`Backend/rate_limiter.py`) with configurable `RATE_LIMIT_FAIL_OPEN` fallback.

---

## Architecture

```mermaid
flowchart TB
    Browser["User Browser (React + Vite SPA)"]
    Edge["Railway Public HTTPS Edge (*.up.railway.app)"]

    subgraph Railway["Railway Project (Private Network)"]
        Frontend["Frontend Service — Nginx 1.27 + Static SPA (/Frontend, PORT)"]
        Backend["Backend Service — FastAPI + Uvicorn + FFmpeg (/, PORT)"]
        Postgres[("PostgreSQL (Videos, Comments, Auth, Upload Sessions)")]
        Volume[("Persistent Volume (/app/Backend/uploads)")]
        Redis[("Redis (Optional Rate Limiter)")]
    end

    Browser -->|"HTTPS / 206 Range / 10MB Chunks"| Edge
    Edge -->|"HTTP -> $PORT"| Frontend
    Frontend -->|"Static Assets (/, index.html)"| Browser
    Frontend -->|"/api/*, /auth/*, /rate-limit/*, /health via BACKEND_URL + fd12::10"| Backend
    Backend -->|"SQLAlchemy + psycopg (DATABASE_URL)"| Postgres
    Backend -->|"MP4 Videos, Thumbnails, Avatars"| Volume
    Backend -.->|"Lua Fixed/Sliding Window (REDIS_URL)"| Redis
```

---

## Local Docker Startup

```powershell
# Start PostgreSQL, Redis, Backend, and Frontend (port 80)
docker compose up -d --build
docker compose ps
```

Verify locally (`--noproxy "*"` avoids interference if system proxy env vars are set):

```powershell
curl.exe --noproxy "*" -i http://localhost:80/health
```

---

## Hosting on Railway.app

StreamFlow runs on **Railway.app** using [railway.toml](railway.toml) (Backend) and [Frontend/railway.toml](Frontend/railway.toml).

### 1. Services & Persistent Storage

1. **PostgreSQL:** Add a **PostgreSQL** service in Railway. Backend creates all 9 tables, `JSONB` columns, indexes, and the `owner` account automatically on startup via `init_db()`.
2. **Backend Service (Root Directory `/`):**
   - Builds [Backend/Dockerfile](Backend/Dockerfile) (`python:3.13-slim`, `ffmpeg`, `uv`).
   - Attach a Railway **Volume** mounted at `/app/Backend/uploads` (`MEDIA_DIR`).
   - **Variables:**
     ```ini
     PORT=8000
     DATABASE_URL=${{Postgres.DATABASE_URL}}
     JWT_SECRET_KEY=<32+-char-random-secret>
     CORS_ORIGINS=*
     RATE_LIMIT_ENABLED=false
     ```
     *(If using Redis, set `RATE_LIMIT_ENABLED=true` and `REDIS_URL=${{Redis.REDIS_URL}}`.)*
3. **Frontend Service (Root Directory `Frontend`):**
   - Builds [Frontend/Dockerfile](Frontend/Dockerfile) (`node:22-alpine` -> `nginx:1.27-alpine`).
   - **Variables:**
     ```ini
     PORT=8000
     BACKEND_URL=http://${{streamflowbackend.RAILWAY_PRIVATE_DOMAIN}}:${{streamflowbackend.PORT}}
     NGINX_RESOLVER=[fd12::10] valid=10s
     ```
     *(Replace `streamflowbackend` with your Backend service name in Railway; alternatively set `VITE_API_URL=https://<backend-domain>.up.railway.app/api/videos`.)*
   - Under **Settings -> Networking**, click **Generate Domain** targeting port `8000`.

### 2. Container Runtime & CLI Commands

Commands executed inside the Railway containers (defined in [Backend/Dockerfile](Backend/Dockerfile) and [Frontend/Dockerfile](Frontend/Dockerfile)):

```sh
# Backend startup command (Railway injects $PORT)
uv run --no-sync uvicorn Backend.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips '*'

# Frontend Nginx startup command (renders Frontend/nginx.conf with Railway env vars)
envsubst '${PORT} ${BACKEND_URL} ${NGINX_RESOLVER}' < /etc/nginx/conf.d/default.conf.template > /etc/nginx/conf.d/default.conf && exec nginx -g 'daemon off;'
```

Optional Railway CLI deployment commands from local `C:\streamer`:

```powershell
# Authenticate and link to your Railway project
railway login
railway link

# Deploy Backend (from repo root) or Frontend (from Frontend/)
railway up
```

---

## Verification Commands

Replace `<YOUR_APP>.up.railway.app` with your Frontend service's generated Railway domain:

```powershell
# 1. Verify StreamFlow UI returns 200 OK
curl.exe -s -o NUL -w "UI HTTP %{http_code}\n" https://<YOUR_APP>.up.railway.app/

# 2. Verify PostgreSQL & API health + video list
curl.exe -i https://<YOUR_APP>.up.railway.app/health
curl.exe -s https://<YOUR_APP>.up.railway.app/api/videos

# 3. Verify HTTP 206 Partial Content byte-range streaming (replace <VIDEO_ID>)
curl.exe -s -D - -o NUL -H "Range: bytes=0-1023" https://<YOUR_APP>.up.railway.app/api/videos/<VIDEO_ID>/stream
```

Expected headers on the stream response:
- `HTTP/1.1 206 Partial Content` (or `HTTP/2 206`)
- `accept-ranges: bytes`
- `content-range: bytes 0-1023/<TOTAL_BYTES>`
- `content-length: 1024`

---

## Running Tests

```powershell
uv sync --dev
uv run pytest -v
```
