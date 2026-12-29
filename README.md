# StreamFlow

Self-hosted full-stack video streaming and upload platform powered by **React + Vite (`Nginx`)**, **FastAPI (`Backend/main.py`)**, **PostgreSQL**, **Redis**, and **FFmpeg**.

### Key Capabilities

- **HTTP `206 Partial Content` Byte-Range Streaming:** Instant video seeking and streaming directly from FastAPI with proxy-aware URL generation (`X-Forwarded-Proto` / `X-Forwarded-Host`).
- **Resumable Chunked Uploads:** Automatic 10 MB sequential chunked uploads (`PUT /api/uploads/{id}/chunks/{index}`) above 25 MB, with restart-safe upload session recovery (`recover_interrupted_upload_sessions`).
- **FFmpeg Media Pipeline:** Automatic metadata probing (`ffprobe`), resolution preset transcoding (`1080p`, `720p`, `480p`, `360p`), and multi-audio track muxing.
- **Single-Owner JWT Auth & Role Enforcement:** `bcrypt`-hashed credentials, HS256 JWT tokens (`Backend/auth.py`), PostgreSQL single-owner uniqueness constraint (`uq_auth_single_owner`), and avatar uploads.
- **Redis Per-Task Rate Limiting:** Atomic Lua fixed-window and sliding-window throttling (`Backend/rate_limiter.py`) with configurable `RATE_LIMIT_FAIL_OPEN` fallback.

---

## Architecture & Reverse-Proxy Readiness

- **Nginx (`Frontend/nginx.conf`)** serves the built React app on port `80` (`${FRONTEND_PORT:-80}`) and proxies `/api/`, `/auth/`, `/rate-limit/`, and `/health` to `backend:8000` with:
  - `X-Forwarded-Proto` (`$forwarded_proto`) and `X-Forwarded-Host` (`$forwarded_host`) preserved for accurate `https://<public-host>` stream, thumbnail, and avatar URLs.
  - `proxy_buffering off`, `proxy_request_buffering off`, `gzip off`, and `600s` read/send timeouts for **HTTP `206 Partial Content` byte-range streaming** and **10 MB chunked uploads** (under Cloudflare's 100 MB per-request cap).
- **FastAPI (`Backend/api.py`, `Backend/auth.py`, `Backend/main.py`)** honors `X-Forwarded-Proto` / `X-Forwarded-Host`, runs Uvicorn with `--proxy-headers --forwarded-allow-ips *`, configures `CORS_ORIGINS` (defaults to `*`), and exposes `Accept-Ranges`, `Content-Range`, `Content-Length`, `Retry-After`, and `X-RateLimit-*` headers.
- **Frontend (`Frontend/src/App.jsx`)** uses relative `/api/videos` by default (`VITE_API_URL=/api/videos`) and automatically switches to **10 MB sequential chunked uploads** (`PUT /api/uploads/{id}/chunks/{index}`) when accessed from a non-localhost origin.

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

## Permanent Public HTTPS URL Setup

### Option A: Cloudflare Named Tunnel (Custom Domain)

An optional `cloudflared` service is defined in `docker-compose.yml` under the `tunnel` profile (`cloudflare/cloudflared:latest`, `--no-autoupdate --protocol http2 run`, `restart: unless-stopped`).

#### 1. Configure the Tunnel in Cloudflare Zero Trust
1. Open the **Cloudflare Zero Trust Dashboard** -> **Networks** -> **Tunnels** -> **Create a tunnel**.
2. Choose **Cloudflared**, give the tunnel a name (e.g., `streamflow`), and copy the generated **Tunnel Token** (`TUNNEL_TOKEN`).
3. Under the tunnel's **Public Hostname** tab, click **Add a public hostname**:
   - **Subdomain / Domain**: e.g. `stream.yourdomain.com`
   - **Service Type**: `HTTP`
   - **URL**: `frontend:80` *(recommended inside Docker Compose; `host.docker.internal:80` also works)*
4. Save the hostname.

#### 2. Paste `TUNNEL_TOKEN` into `.env` and Start the Tunnel (3 Commands)

```powershell
# 1. Create .env from .env.example if you do not already have one
Copy-Item .env.example .env

# 2. Set your Cloudflare tunnel token in .env (replace <YOUR_TUNNEL_TOKEN>)
Add-Content .env "`nTUNNEL_TOKEN=<YOUR_TUNNEL_TOKEN>"

# 3. Start the entire stack + persistent Cloudflare Tunnel
docker compose --profile tunnel up -d
```

*(Optionally tighten `CORS_ORIGINS=https://stream.yourdomain.com` in `.env` and run `docker compose --profile tunnel up -d` if you want to restrict cross-origin API calls to your domain; default `*` works with any public hostname.)*

---

### Option B: Tailscale Funnel (No Custom Domain Required)

If you do not have a domain on Cloudflare, Tailscale Funnel exposes `http://localhost:80` on a permanent `https://<machine>.<tailnet>.ts.net` URL with automatic TLS certificates:

```powershell
# 1. Install Tailscale on Windows (if not already installed)
winget install Tailscale.Tailscale

# 2. Sign in to your tailnet (also enable Funnel in your Tailscale ACL policy)
tailscale up

# 3. Persist HTTPS Funnel pointing to StreamFlow on port 80
tailscale funnel --bg 80
tailscale funnel status
```

---

## Surviving Container & PC Restarts

- Every service in `docker-compose.yml` (`postgres`, `redis`, `backend`, `frontend`, and `cloudflared`) uses `restart: unless-stopped`, and all database/Redis/media state lives in named Docker volumes (`streamflow_pgdata`, `streamflow_redisdata`, `streamflow_uploads`).
- Once started with `docker compose --profile tunnel up -d`, Docker automatically restarts `streamflow-cloudflared` whenever containers crash, restart, or Docker Desktop starts.
- To survive **Windows PC reboots**:
  1. Open **Docker Desktop** -> **Settings** -> **General** and enable **Start Docker Desktop when you sign in to your computer** (or configure Docker Desktop / Windows auto-login / Task Scheduler if headless).
  2. If using **Tailscale Funnel**, `tailscale funnel --bg 80` persists in the Tailscale Windows service across reboots automatically.

---

## Verification Commands

Replace `https://stream.yourdomain.com` with your Cloudflare public hostname or `https://<machine>.<tailnet>.ts.net`:

```powershell
# 1. Confirm all containers (including streamflow-cloudflared) are Up / Healthy
docker compose --profile tunnel ps

# 2. Verify StreamFlow UI returns 200 OK
curl.exe -s -o NUL -w "UI HTTP %{http_code}\n" https://stream.yourdomain.com/

# 3. Verify API health & video list return 200 OK with https:// stream URLs
curl.exe -i https://stream.yourdomain.com/health
curl.exe -s https://stream.yourdomain.com/api/videos

# 4. Verify HTTP 206 Partial Content byte-range streaming (replace <VIDEO_ID>)
curl.exe -s -D - -o NUL -H "Range: bytes=0-1023" https://stream.yourdomain.com/api/videos/<VIDEO_ID>/stream
```

Expected headers on the stream response:
- `HTTP/1.1 206 Partial Content` (or `HTTP/2 206`)
- `accept-ranges: bytes`
- `content-range: bytes 0-1023/<TOTAL_BYTES>`
- `content-length: 1024`

---

## Cloud Deployment (Railway)

StreamFlow includes production `Dockerfile` and Railway config-as-code files (`railway.toml` and `Frontend/railway.toml`):

1. **PostgreSQL Service:** Provision a Railway **PostgreSQL** service. Backend initializes all 9 tables, `JSONB` columns, indexes, and the single owner record automatically via `init_db()`.
2. **Backend Service (Root Directory `/`):**
   - Uses [railway.toml](railway.toml) -> [Backend/Dockerfile](Backend/Dockerfile) (binds `${PORT:-8000}` dynamically with `ffmpeg` and `uv`).
   - Attach a persistent **Volume** mounted at `/app/Backend/uploads` (`MEDIA_DIR`) so uploaded videos, thumbnails, and avatars survive restarts.
   - Configure environment variables:
     ```ini
     PORT=8000
     DATABASE_URL=<PostgreSQL connection string>
     JWT_SECRET_KEY=<32+-char random secret>
     CORS_ORIGINS=*
     RATE_LIMIT_ENABLED=false
     ```
     *(Set `RATE_LIMIT_ENABLED=true` and `REDIS_URL=<Redis connection string>` when using Redis.)*
3. **Frontend Service (Root Directory `Frontend`):**
   - Uses [Frontend/railway.toml](Frontend/railway.toml) -> [Frontend/Dockerfile](Frontend/Dockerfile) (`nginx:1.27-alpine` templated via `envsubst`).
   - Set **Variables** to route API/auth traffic over Railway private networking (matching your Backend service name and port):
     ```ini
     PORT=8000
     BACKEND_URL=http://${{streamflowbackend.RAILWAY_PRIVATE_DOMAIN}}:${{streamflowbackend.PORT}}
     NGINX_RESOLVER=[fd12::10] valid=10s
     ```
     *(Alternatively, set `VITE_API_URL=https://<backend-domain>.up.railway.app/api/videos` to call the Backend public URL directly over HTTPS.)*
   - Under **Settings -> Networking**, generate a public `.up.railway.app` domain targeting `PORT` (`8000`).

---

## Running Tests

```powershell
uv sync --dev
uv run pytest -v
```
