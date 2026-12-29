import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

// Uses relative '/api/videos' by default (works behind Nginx and Vite dev proxy),
// or override via VITE_API_URL (set to '' only if running standalone without a backend).
const UPLOAD_API_ENDPOINT = import.meta.env.VITE_API_URL || '/api/videos';
const HAS_BACKEND = Boolean(UPLOAD_API_ENDPOINT);
const API_BASE_URL = UPLOAD_API_ENDPOINT
  ? UPLOAD_API_ENDPOINT.replace(/\/api\/videos\/?$/, '')
  : '';
const CHUNK_UPLOAD_THRESHOLD_BYTES = 25 * 1024 * 1024; // >= 25 MB uses chunked uploads (safe under Cloudflare's 100 MB cap)
const UPLOAD_CHUNK_SIZE_BYTES = 10 * 1024 * 1024; // 10 MB per chunk for Cloudflare Tunnel compatibility
const LOCAL_UPLOAD_CHUNK_SIZE_BYTES = 50 * 1024 * 1024; // 50 MB per chunk when uploading directly on localhost
const LOCAL_CHUNK_UPLOAD_CONCURRENCY = 2;
const LARGE_FILE_TUNNEL_NOTICE_BYTES = 500 * 1024 * 1024; // Show localhost upload tip for >= 500 MB files over tunnel
const UPLOAD_STATUS_POLL_INTERVAL_MS = 2000;
const MAX_STATUS_POLL_ERRORS = 30;
const MAX_CHUNK_UPLOAD_RETRIES = 3;

function isLocalhostOrigin() {
  if (typeof window === 'undefined') return false;
  const host = (window.location.hostname || '').toLowerCase();
  return host === 'localhost' || host === '127.0.0.1' || host === '[::1]';
}

const THEME_STORAGE_KEY = 'streamflow_theme';
const AUTH_TOKEN_STORAGE_KEY = 'streamflow_auth_token';
const AUTH_SESSIONS_STORAGE_KEY = 'streamflow_auth_sessions';
const AUTH_ACTIVE_USER_STORAGE_KEY = 'streamflow_active_user_id';

function getStoredTheme() {
  try {
    const val = window.localStorage.getItem(THEME_STORAGE_KEY);
    return val === 'light' || val === 'dark' ? val : 'dark';
  } catch {
    return 'dark';
  }
}

function setStoredTheme(theme) {
  try {
    window.localStorage.setItem(THEME_STORAGE_KEY, theme === 'light' ? 'light' : 'dark');
  } catch {
    // ignore storage errors
  }
}

function resolveMediaUrl(url) {
  if (!url) return '';
  if (url.startsWith('data:') || url.startsWith('blob:')) {
    return url;
  }
  if (url.startsWith('http://') || url.startsWith('https://')) {
    try {
      const parsed = new URL(url);
      if (
        parsed.pathname.startsWith('/api/videos/') ||
        parsed.pathname.startsWith('/api/auth/')
      ) {
        const currentHost =
          typeof window !== 'undefined' ? (window.location.hostname || '').toLowerCase() : '';
        const urlHost = (parsed.hostname || '').toLowerCase();
        if (
          urlHost === currentHost ||
          urlHost === 'localhost' ||
          urlHost === '127.0.0.1' ||
          urlHost === 'backend'
        ) {
          const relPath = `${parsed.pathname}${parsed.search}`;
          return API_BASE_URL ? `${API_BASE_URL}${relPath}` : relPath;
        }
      }
    } catch {
      // keep raw URL if unparseable
    }
    return url;
  }
  if (url.startsWith('/') && API_BASE_URL) {
    return `${API_BASE_URL}${url}`;
  }
  return url;
}

function loadAuthSessionsState() {
  try {
    const rawSessions = window.localStorage.getItem(AUTH_SESSIONS_STORAGE_KEY);
    const parsed = rawSessions ? JSON.parse(rawSessions) : [];
    const sessions = Array.isArray(parsed)
      ? parsed.filter((s) => s && typeof s.token === 'string' && s.token)
      : [];
    const savedActiveUserId = window.localStorage.getItem(AUTH_ACTIVE_USER_STORAGE_KEY) || '';
    const legacyToken = window.localStorage.getItem(AUTH_TOKEN_STORAGE_KEY) || '';

    if (sessions.length > 0) {
      const matched =
        (savedActiveUserId && sessions.find((s) => s.user?.id === savedActiveUserId)) ||
        (legacyToken && sessions.find((s) => s.token === legacyToken)) ||
        sessions[0];
      return {
        sessions,
        activeToken: matched.token,
        activeUser: matched.user || null,
      };
    }

    if (legacyToken) {
      return { sessions: [], activeToken: legacyToken, activeUser: null };
    }
  } catch {
    // ignore malformed storage
  }
  return { sessions: [], activeToken: '', activeUser: null };
}

function persistAuthSessionsState(sessions, activeToken, activeUser) {
  try {
    if (sessions.length > 0) {
      window.localStorage.setItem(AUTH_SESSIONS_STORAGE_KEY, JSON.stringify(sessions));
    } else {
      window.localStorage.removeItem(AUTH_SESSIONS_STORAGE_KEY);
    }

    if (activeToken) {
      window.localStorage.setItem(AUTH_TOKEN_STORAGE_KEY, activeToken);
    } else {
      window.localStorage.removeItem(AUTH_TOKEN_STORAGE_KEY);
    }

    if (activeUser?.id) {
      window.localStorage.setItem(AUTH_ACTIVE_USER_STORAGE_KEY, activeUser.id);
    } else {
      window.localStorage.removeItem(AUTH_ACTIVE_USER_STORAGE_KEY);
    }
  } catch {
    // ignore storage errors
  }
}

function upsertAuthSession(sessions, user, token) {
  if (!token) return sessions;
  const nextEntry = { user: user || null, token };
  const idx = user?.id
    ? sessions.findIndex((s) => s.user?.id === user.id || s.token === token)
    : sessions.findIndex((s) => s.token === token);
  if (idx === -1) return [...sessions, nextEntry];
  return sessions.map((s, i) => (i === idx ? nextEntry : s));
}

function removeAuthSession(sessions, targetUserId, targetToken = '') {
  return sessions.filter((s) => {
    if (targetUserId && s.user?.id === targetUserId) return false;
    if (targetToken && s.token === targetToken) return false;
    return true;
  });
}

async function readErrorDetail(res, fallback) {
  try {
    const data = await res.json();
    if (data && typeof data.detail === 'string' && data.detail) {
      return data.detail;
    }
  } catch {
    // ignore parse errors
  }
  return fallback;
}

function getClientId() {
  try {
    let id = window.localStorage.getItem('streamflow_client_id');
    if (!id) {
      id =
        typeof crypto !== 'undefined' && crypto.randomUUID
          ? `user-${crypto.randomUUID()}`
          : `user-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
      window.localStorage.setItem('streamflow_client_id', id);
    }
    return id;
  } catch {
    return 'default';
  }
}

function dataUrlToBlob(dataUrl) {
  if (!dataUrl || !dataUrl.startsWith('data:')) return null;
  const [header, base64] = dataUrl.split(',');
  if (!base64) return null;
  const mimeMatch = header.match(/data:([^;]+)/);
  const mime = mimeMatch ? mimeMatch[1] : 'image/jpeg';
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    bytes[i] = binary.charCodeAt(i);
  }
  return new Blob([bytes], { type: mime });
}

const CATEGORIES = [
  'All',
  'Tech',
  'Education',
  'Music',
  'Gaming',
  'Sports',
  'Vlogs',
];

// ---------- Helpers ----------

const AVATAR_PRESETS = [
  'linear-gradient(135deg, #3b82f6, #8b5cf6)',
  'linear-gradient(135deg, #ef4444, #f59e0b)',
  'linear-gradient(135deg, #10b981, #0ea5e9)',
  'linear-gradient(135deg, #ec4899, #8b5cf6)',
  'linear-gradient(135deg, #6366f1, #14b8a6)',
];

const DEFAULT_PROFILE = {
  clientId: 'default',
  displayName: 'Your Channel',
  handle: '@yourchannel',
  bio: '',
  avatarColor: AVATAR_PRESETS[0],
  avatarLetter: 'Y',
  subscribers: 0,
  videoCount: 0,
  totalViews: 0,
  totalLikes: 0,
  videos: [],
  likedVideos: [],
  savedVideos: [],
  savedVideoIds: [],
  subscriptions: [],
};

function parseHashRoute(hash) {
  const clean = (hash || '#/').replace(/^#/, '');
  if (clean.startsWith('/upload')) {
    return { page: 'upload', videoId: null };
  }
  if (clean.startsWith('/profile')) {
    return { page: 'profile', videoId: null };
  }
  if (clean.startsWith('/watch/')) {
    const id = decodeURIComponent(clean.slice('/watch/'.length));
    return id ? { page: 'watch', videoId: id } : { page: 'home', videoId: null };
  }
  return { page: 'home', videoId: null };
}

function formatCompactNumber(num) {
  if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(1).replace(/\.0$/, '')}M`;
  if (num >= 1_000) return `${(num / 1_000).toFixed(1).replace(/\.0$/, '')}K`;
  return String(num);
}

function formatRelativeTime(timestamp) {
  const diffSec = Math.max(0, Math.floor((Date.now() - timestamp) / 1000));
  if (diffSec < 60) return 'Just now';
  const mins = Math.floor(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  const hours = Math.floor(mins / 60);
  if (hours < 24) return `${hours}h ago`;
  const days = Math.floor(hours / 24);
  if (days < 30) return `${days}d ago`;
  const months = Math.floor(days / 30);
  return `${months}mo ago`;
}

function formatDuration(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return '0:00';
  const total = Math.floor(seconds);
  const hrs = Math.floor(total / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;
  const pad = (n) => String(n).padStart(2, '0');
  return hrs > 0 ? `${hrs}:${pad(mins)}:${pad(secs)}` : `${mins}:${pad(secs)}`;
}

function formatBytes(bytes) {
  if (!bytes) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB'];
  const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
  return `${(bytes / 1024 ** i).toFixed(1)} ${units[i]}`;
}

function extractVideoMetadata(objectUrl) {
  return new Promise((resolve) => {
    const tempVideo = document.createElement('video');
    tempVideo.preload = 'auto';
    tempVideo.muted = true;
    tempVideo.playsInline = true;
    tempVideo.src = objectUrl;

    let settled = false;
    const finish = (durationStr, thumbUrl) => {
      if (settled) return;
      settled = true;
      tempVideo.removeAttribute('src');
      tempVideo.load();
      resolve({ duration: durationStr, thumbnailUrl: thumbUrl });
    };

    const timeout = setTimeout(() => finish('0:00', ''), 3000);

    tempVideo.onloadeddata = () => {
      const durationStr = formatDuration(tempVideo.duration);
      const targetTime =
        Number.isFinite(tempVideo.duration) && tempVideo.duration > 0.2
          ? Math.min(1, tempVideo.duration * 0.25)
          : 0;

      const captureFrame = () => {
        clearTimeout(timeout);
        try {
          const canvas = document.createElement('canvas');
          canvas.width = tempVideo.videoWidth || 640;
          canvas.height = tempVideo.videoHeight || 360;
          const ctx = canvas.getContext('2d');
          ctx.drawImage(tempVideo, 0, 0, canvas.width, canvas.height);
          finish(durationStr, canvas.toDataURL('image/jpeg', 0.8));
        } catch {
          finish(durationStr, '');
        }
      };

      if (targetTime > 0.05) {
        tempVideo.onseeked = captureFrame;
        tempVideo.currentTime = targetTime;
      } else {
        captureFrame();
      }
    };

    tempVideo.onerror = () => {
      clearTimeout(timeout);
      finish('0:00', '');
    };
  });
}

// ---------- Inline SVG Icons ----------

const Icon = {
  Play: () => (
    <svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true">
      <path d="M8 5v14l11-7z" />
    </svg>
  ),
  Search: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <circle cx="11" cy="11" r="7" />
      <path d="m20 20-3.5-3.5" />
    </svg>
  ),
  Upload: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M12 16V4m0 0-4 4m4-4 4 4" />
      <path d="M4 17v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2" />
    </svg>
  ),
  ThumbUp: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M7 10v12M15 5.88 14 10h5.83a2 2 0 0 1 1.92 2.56l-2.33 8A2 2 0 0 1 17.5 22H4a2 2 0 0 1-2-2v-8a2 2 0 0 1 2-2h2.76a2 2 0 0 0 1.79-1.11L12 2a3.13 3.13 0 0 1 3 3.88Z" />
    </svg>
  ),
  ThumbDown: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M17 14V2M9 18.12 10 14H4.17a2 2 0 0 1-1.92-2.56l2.33-8A2 2 0 0 1 6.5 2H20a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2h-2.76a2 2 0 0 0-1.79 1.11L12 22a3.13 3.13 0 0 1-3-3.88Z" />
    </svg>
  ),
  Share: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <circle cx="18" cy="5" r="3" />
      <circle cx="6" cy="12" r="3" />
      <circle cx="18" cy="19" r="3" />
      <path d="m8.59 13.51 6.83 3.98M15.41 6.51l-6.82 3.98" />
    </svg>
  ),
  Bookmark: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="m19 21-7-4-7 4V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v16Z" />
    </svg>
  ),
  Film: () => (
    <svg viewBox="0 0 24 24" width="28" height="28" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true">
      <rect x="2" y="4" width="20" height="16" rx="3" />
      <path d="m10 9 5 3-5 3V9Z" fill="currentColor" />
    </svg>
  ),
  Trash: () => (
    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14" />
    </svg>
  ),
  User: () => (
    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <circle cx="12" cy="8" r="4" />
      <path d="M4 20a8 8 0 0 1 16 0" />
    </svg>
  ),
  Sun: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <circle cx="12" cy="12" r="4" />
      <path d="M12 2v2m0 16v2M4.93 4.93l1.41 1.41m11.32 11.32 1.41 1.41M2 12h2m16 0h2M4.93 19.07l1.41-1.41m11.32-11.32 1.41-1.41" />
    </svg>
  ),
  Moon: () => (
    <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79Z" />
    </svg>
  ),
  Camera: () => (
    <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
      <path d="M23 19a2 2 0 0 1-2 2H3a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h4l2-3h6l2 3h4a2 2 0 0 1 2 2z" />
      <circle cx="12" cy="13" r="4" />
    </svg>
  ),
};

// ---------- Shared Components ----------

function ThumbnailArtwork({ video, className = '' }) {
  const thumbSrc = resolveMediaUrl(video.thumbnailUrl);
  if (thumbSrc) {
    return <img src={thumbSrc} alt={video.title} className={`thumb-media ${className}`} />;
  }
  return (
    <div
      className={`thumb-fallback ${className}`}
      style={{ background: video.accentGradient || 'linear-gradient(135deg, #334155, #1e293b)' }}
    >
      <span className="thumb-fallback-category">{video.category}</span>
      <span className="thumb-fallback-play">
        <Icon.Play />
      </span>
    </div>
  );
}

function AvatarArtwork({ src, letter, alt = '' }) {
  const resolved = resolveMediaUrl(src);
  if (resolved) {
    return <img src={resolved} alt={alt} className="avatar-img" />;
  }
  return (letter || 'Y').slice(0, 1).toUpperCase();
}

function Navbar({
  currentPage,
  searchQuery,
  profile,
  authUser,
  authSessions,
  theme,
  onToggleTheme,
  onSearchChange,
  onNavigateHome,
  onNavigateUpload,
  onNavigateProfile,
  onOpenAuth,
  onSwitchAccount,
  onSignOutAccount,
  onSignOut,
  onDeleteProfile,
}) {
  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef(null);

  useEffect(() => {
    if (!menuOpen) return undefined;
    const handleOutside = (e) => {
      if (menuRef.current && !menuRef.current.contains(e.target)) {
        setMenuOpen(false);
      }
    };
    const handleEsc = (e) => {
      if (e.key === 'Escape') setMenuOpen(false);
    };
    document.addEventListener('mousedown', handleOutside);
    document.addEventListener('keydown', handleEsc);
    return () => {
      document.removeEventListener('mousedown', handleOutside);
      document.removeEventListener('keydown', handleEsc);
    };
  }, [menuOpen]);

  const handleSubmit = (e) => {
    e.preventDefault();
    if (currentPage !== 'home') {
      onNavigateHome();
    }
  };

  const displayName = profile?.displayName || authUser?.username || 'Your Channel';
  const avatarLetter = (profile?.avatarLetter || displayName.slice(0, 1) || 'Y').toUpperCase();
  const activeAvatarSrc = resolveMediaUrl(profile?.avatarUrl || authUser?.avatarUrl);

  return (
    <header className="navbar">
      <div className="navbar-inner">
        <button type="button" className="brand-btn" onClick={onNavigateHome}>
          <span className="brand-badge">
            <Icon.Play />
          </span>
          <span className="brand-name">StreamFlow</span>
        </button>

        <form className="search-form" onSubmit={handleSubmit} role="search">
          <input
            type="search"
            className="search-input"
            placeholder="Search videos, channels, or tags..."
            value={searchQuery}
            onChange={(e) => onSearchChange(e.target.value)}
            aria-label="Search videos"
          />
          <button type="submit" className="search-btn" aria-label="Search">
            <Icon.Search />
          </button>
        </form>

        <div className="nav-actions">
          <button
            type="button"
            className="btn btn-secondary icon-btn"
            onClick={onToggleTheme}
            aria-label={theme === 'light' ? 'Switch to dark theme' : 'Switch to light theme'}
            title={theme === 'light' ? 'Switch to dark mode' : 'Switch to light mode'}
          >
            {theme === 'light' ? <Icon.Moon /> : <Icon.Sun />}
          </button>

          <button
            type="button"
            className={`btn ${currentPage === 'upload' ? 'btn-primary' : 'btn-secondary'}`}
            onClick={onNavigateUpload}
          >
            <Icon.Upload />
            <span>Upload</span>
          </button>

          {!authUser ? (
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => onOpenAuth('login', 'Sign in to upload, react, comment, or manage your channel.')}
            >
              <Icon.User />
              <span>Sign In</span>
            </button>
          ) : (
            <div className="profile-menu-wrap" ref={menuRef}>
              <button
                type="button"
                className={`user-avatar user-avatar-btn ${currentPage === 'profile' ? 'user-avatar-active' : ''}`}
                style={activeAvatarSrc ? undefined : { background: profile?.avatarColor || AVATAR_PRESETS[0] }}
                title={`${displayName} (${authUser.role})`}
                aria-label="User profile menu"
                aria-expanded={menuOpen}
                onClick={() => setMenuOpen((prev) => !prev)}
              >
                <AvatarArtwork src={activeAvatarSrc} letter={avatarLetter} alt={displayName} />
              </button>

              {menuOpen && (
                <div className="profile-dropdown" role="menu">
                  <div className="profile-dropdown-header">
                    <div
                      className="user-avatar"
                      style={activeAvatarSrc ? undefined : { background: profile?.avatarColor || AVATAR_PRESETS[0] }}
                    >
                      <AvatarArtwork src={activeAvatarSrc} letter={avatarLetter} alt={displayName} />
                    </div>
                    <div className="profile-dropdown-meta">
                      <div className="profile-name-badge-row">
                        <strong>{displayName}</strong>
                        <span className={`role-badge ${authUser.role === 'owner' ? 'role-badge-owner' : ''}`}>
                          {authUser.role}
                        </span>
                      </div>
                      <span>{profile?.handle || `@${authUser.username}`}</span>
                      <small>
                        {formatCompactNumber(profile?.subscribers ?? 0)} subscribers •{' '}
                        {profile?.videoCount ?? 0} videos
                      </small>
                    </div>
                  </div>

                  <div className="profile-dropdown-actions">
                    <button
                      type="button"
                      className="profile-menu-item"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false);
                        onNavigateProfile();
                      }}
                    >
                      <Icon.User />
                      <span>Your Profile &amp; Channel</span>
                    </button>
                    <button
                      type="button"
                      className="profile-menu-item"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false);
                        onNavigateUpload();
                      }}
                    >
                      <Icon.Upload />
                      <span>Upload Video</span>
                    </button>
                  </div>

                  <div className="account-switcher-section">
                    <div className="account-switcher-label">
                      <span>Switch Account</span>
                      <span>{authSessions.length} saved</span>
                    </div>
                    <div className="account-switcher-list">
                      {authSessions.map((session) => {
                        const sUser = session.user;
                        if (!sUser) return null;
                        const isActive = sUser.id === authUser.id;
                        const sAvatar = resolveMediaUrl(
                          isActive ? activeAvatarSrc || sUser.avatarUrl : sUser.avatarUrl
                        );
                        return (
                          <div key={sUser.id || session.token} className="account-switcher-row">
                            <button
                              type="button"
                              className={`account-switch-btn ${isActive ? 'account-switch-active' : ''}`}
                              onClick={() => {
                                setMenuOpen(false);
                                if (!isActive) onSwitchAccount(sUser.id);
                              }}
                            >
                              <span
                                className="user-avatar account-row-avatar"
                                style={sAvatar ? undefined : { background: AVATAR_PRESETS[0] }}
                              >
                                <AvatarArtwork
                                  src={sAvatar}
                                  letter={sUser.username}
                                  alt={sUser.username}
                                />
                              </span>
                              <span className="account-row-info">
                                <span className="account-row-name">{sUser.username}</span>
                                <span className={`role-badge ${sUser.role === 'owner' ? 'role-badge-owner' : ''}`}>
                                  {sUser.role}
                                </span>
                              </span>
                              {isActive && <span className="active-session-tag">Active</span>}
                            </button>
                            <button
                              type="button"
                              className="account-remove-btn"
                              aria-label={`Remove ${sUser.username} session`}
                              title={`Sign out ${sUser.username}`}
                              onClick={() => {
                                if (authSessions.length <= 1) setMenuOpen(false);
                                onSignOutAccount(sUser.id);
                              }}
                            >
                              ✕
                            </button>
                          </div>
                        );
                      })}
                    </div>
                    <button
                      type="button"
                      className="profile-menu-item account-add-btn"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false);
                        onOpenAuth(
                          'login',
                          'Sign in or register another account to add it to your switcher.'
                        );
                      }}
                    >
                      <Icon.User />
                      <span>Add another account</span>
                    </button>
                  </div>

                  <div className="profile-dropdown-actions">
                    <button
                      type="button"
                      className="profile-menu-item"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false);
                        onSignOut();
                      }}
                    >
                      <span>Sign Out Current Account</span>
                    </button>
                    <button
                      type="button"
                      className="profile-menu-item profile-menu-danger"
                      role="menuitem"
                      onClick={() => {
                        setMenuOpen(false);
                        onDeleteProfile(false);
                      }}
                    >
                      <Icon.Trash />
                      <span>Reset Profile Data</span>
                    </button>
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </header>
  );
}

function VideoCard({ video, onOpen }) {
  return (
    <article className="video-card">
      <button
        type="button"
        className="video-thumb-wrap"
        onClick={() => onOpen(video.id)}
        aria-label={`Watch ${video.title}`}
      >
        <ThumbnailArtwork video={video} />
        <span className="duration-badge">{video.duration}</span>
        {video.visibility !== 'Public' && (
          <span className="visibility-badge">{video.visibility}</span>
        )}
      </button>

      <div className="video-card-body">
        <div className="channel-avatar" aria-hidden="true">
          {video.channel.slice(0, 1).toUpperCase()}
        </div>
        <div className="video-card-meta">
          <h3 className="video-card-title">
            <button type="button" className="title-link" onClick={() => onOpen(video.id)}>
              {video.title}
            </button>
          </h3>
          <p className="video-card-channel">{video.channel}</p>
          <p className="video-card-stats">
            {formatCompactNumber(video.views)} views • {formatRelativeTime(video.createdAt)}
          </p>
        </div>
      </div>
    </article>
  );
}

// ---------- Page 1: Home Page ----------

function HomePage({
  videos,
  loadingVideos,
  searchQuery,
  selectedCategory,
  sortBy,
  onSelectCategory,
  onSortChange,
  onClearFilters,
  onOpenVideo,
  onNavigateUpload,
}) {
  const filteredVideos = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    const list = videos.filter((v) => {
      const matchesCategory = selectedCategory === 'All' || v.category === selectedCategory;
      if (!matchesCategory) return false;
      if (!q) return true;
      return (
        v.title.toLowerCase().includes(q) ||
        v.channel.toLowerCase().includes(q) ||
        v.category.toLowerCase().includes(q) ||
        v.tags.some((t) => t.toLowerCase().includes(q))
      );
    });

    return [...list].sort((a, b) =>
      sortBy === 'views' ? b.views - a.views : b.createdAt - a.createdAt
    );
  }, [videos, searchQuery, selectedCategory, sortBy]);

  return (
    <main className="page-container">
      <section className="filter-bar" aria-label="Video filters">
        <div className="category-chips">
          {CATEGORIES.map((cat) => (
            <button
              key={cat}
              type="button"
              className={`chip ${selectedCategory === cat ? 'chip-active' : ''}`}
              onClick={() => onSelectCategory(cat)}
            >
              {cat}
            </button>
          ))}
        </div>

        <label className="sort-control">
          <span>Sort:</span>
          <select value={sortBy} onChange={(e) => onSortChange(e.target.value)}>
            <option value="newest">Newest</option>
            <option value="views">Most Viewed</option>
          </select>
        </label>
      </section>

      {loadingVideos && videos.length === 0 ? (
        <div className="empty-state">
          <p>Loading videos...</p>
        </div>
      ) : videos.length === 0 ? (
        <div className="empty-state">
          <Icon.Film />
          <h2>No videos yet</h2>
          <p>Upload your first video to get started.</p>
          <div className="empty-actions">
            <button type="button" className="btn btn-primary" onClick={onNavigateUpload}>
              Upload Video
            </button>
          </div>
        </div>
      ) : filteredVideos.length === 0 ? (
        <div className="empty-state">
          <Icon.Film />
          <h2>No videos match your filter</h2>
          <p>Try a different keyword, reset your filters, or upload a new video.</p>
          <div className="empty-actions">
            <button type="button" className="btn btn-secondary" onClick={onClearFilters}>
              Reset Filters
            </button>
            <button type="button" className="btn btn-primary" onClick={onNavigateUpload}>
              Upload Video
            </button>
          </div>
        </div>
      ) : (
        <section className="video-grid" aria-label="Video feed">
          {filteredVideos.map((video) => (
            <VideoCard key={video.id} video={video} onOpen={onOpenVideo} />
          ))}
        </section>
      )}
    </main>
  );
}

// ---------- Page 2: Watch Page ----------

function WatchPage({
  video,
  allVideos,
  userVote,
  isSubscribed,
  isSaved,
  canDeleteVideo,
  canDeleteComment,
  onVote,
  onToggleSubscribe,
  onToggleSave,
  onShare,
  onAddComment,
  onDeleteComment,
  onDeleteVideo,
  onAddAudioTrack,
  onOpenVideo,
  onNavigateHome,
  onNavigateUpload,
}) {
  const videoRef = useRef(null);
  const pendingMediaResumeRef = useRef(null);
  const [playbackRate, setPlaybackRate] = useState(1);
  const [theaterMode, setTheaterMode] = useState(false);
  const [showFullDesc, setShowFullDesc] = useState(false);
  const [commentText, setCommentText] = useState('');
  const [submittingComment, setSubmittingComment] = useState(false);
  const [confirmDeleteVideo, setConfirmDeleteVideo] = useState(false);
  const [deletingVideo, setDeletingVideo] = useState(false);
  const [mediaError, setMediaError] = useState(false);
  const [localPreviewUrl, setLocalPreviewUrl] = useState('');
  const [selectedQuality, setSelectedQuality] = useState('original');
  const [selectedAudioIdx, setSelectedAudioIdx] = useState(null);
  const [switchingMedia, setSwitchingMedia] = useState(false);
  const [showAudioForm, setShowAudioForm] = useState(false);
  const [audioFile, setAudioFile] = useState(null);
  const [audioLang, setAudioLang] = useState('hin');
  const [audioTitle, setAudioTitle] = useState('');
  const [uploadingAudio, setUploadingAudio] = useState(false);
  const [trackedVideoId, setTrackedVideoId] = useState(video?.id);
  const [trackedStreamUrl, setTrackedStreamUrl] = useState('');

  // Reset transient player state when switching videos
  if (video?.id !== trackedVideoId) {
    setTrackedVideoId(video?.id);
    setMediaError(false);
    setShowFullDesc(false);
    setLocalPreviewUrl('');
    setConfirmDeleteVideo(false);
    setDeletingVideo(false);
    setSelectedQuality('original');
    setSelectedAudioIdx(null);
    setSwitchingMedia(false);
    setShowAudioForm(false);
    setAudioFile(null);
    setAudioTitle('');
  }

  // Revoke previous ad-hoc local preview URL on change or unmount
  useEffect(() => {
    return () => {
      if (localPreviewUrl) URL.revokeObjectURL(localPreviewUrl);
    };
  }, [localPreviewUrl]);

  // Keep playback speed synchronized with the video element
  useEffect(() => {
    if (videoRef.current) {
      videoRef.current.playbackRate = playbackRate;
    }
  }, [playbackRate, video?.id, localPreviewUrl]);

  const skipBy = useCallback((seconds) => {
    const el = videoRef.current;
    if (!el || !Number.isFinite(el.duration)) return;
    el.currentTime = Math.min(Math.max(0, el.currentTime + seconds), el.duration);
  }, []);

  // Keyboard shortcuts: J / Left Arrow (-10s) and L / Right Arrow (+10s)
  useEffect(() => {
    const onKeyDown = (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      const activeEl = document.activeElement;
      if (
        ['INPUT', 'TEXTAREA', 'SELECT'].includes(activeEl?.tagName) ||
        activeEl?.isContentEditable ||
        activeEl?.closest?.('[role="dialog"]')
      ) {
        return;
      }
      if (e.key === 'j' || e.key === 'J' || e.key === 'ArrowLeft') {
        if (e.key === 'ArrowLeft' && videoRef.current) e.preventDefault();
        skipBy(-10);
      } else if (e.key === 'l' || e.key === 'L' || e.key === 'ArrowRight') {
        if (e.key === 'ArrowRight' && videoRef.current) e.preventDefault();
        skipBy(10);
      }
    };
    window.addEventListener('keydown', onKeyDown, true);
    return () => window.removeEventListener('keydown', onKeyDown, true);
  }, [skipBy]);

  if (!video) {
    return (
      <main className="page-container">
        <div className="empty-state">
          <h2>Video not found</h2>
          <p>The video may have been removed or the link is invalid.</p>
          <button type="button" className="btn btn-primary" onClick={onNavigateHome}>
            Back to Home
          </button>
        </div>
      </main>
    );
  }

  const baseStreamUrl = resolveMediaUrl(video.streamUrl || '');
  const resolvedPosterUrl = resolveMediaUrl(video.thumbnailUrl || '');
  const isServerStream =
    !localPreviewUrl &&
    Boolean(baseStreamUrl) &&
    /\/api\/videos\/[^/]+\/stream/.test(baseStreamUrl);

  const audioTracks = Array.isArray(video.audioTracks) ? video.audioTracks : [];
  const defaultAudioIdx =
    audioTracks.find((t) => t.default)?.index ?? audioTracks[0]?.index ?? null;
  const effectiveAudioIdx = selectedAudioIdx !== null ? selectedAudioIdx : defaultAudioIdx;

  const rawResolutions =
    Array.isArray(video.resolutions) && video.resolutions.length > 0
      ? video.resolutions
      : ['original'];
  const resolutionOptions =
    isServerStream && rawResolutions.length <= 1 && !(video.sourceHeight > 0)
      ? ['original', '720p', '480p', '360p']
      : rawResolutions;
  const activeQuality = resolutionOptions.includes(selectedQuality)
    ? selectedQuality
    : 'original';

  let activeStreamUrl = localPreviewUrl || baseStreamUrl;
  if (isServerStream && activeStreamUrl) {
    const query = new URLSearchParams();
    if (activeQuality !== 'original') {
      query.set('quality', activeQuality);
    }
    if (
      effectiveAudioIdx !== null &&
      (selectedAudioIdx !== null
        ? selectedAudioIdx !== defaultAudioIdx || effectiveAudioIdx !== 0
        : effectiveAudioIdx !== 0)
    ) {
      query.set('audio', String(effectiveAudioIdx));
    }
    const qs = query.toString();
    if (qs) {
      activeStreamUrl = `${baseStreamUrl}${baseStreamUrl.includes('?') ? '&' : '?'}${qs}`;
    }
  }

  if (activeStreamUrl !== trackedStreamUrl) {
    setTrackedStreamUrl(activeStreamUrl);
    if (mediaError) {
      setMediaError(false);
    }
  }

  const switchMediaVariant = (nextQuality, nextAudioIdx) => {
    const el = videoRef.current;
    if (el) {
      pendingMediaResumeRef.current = {
        time: Number.isFinite(el.currentTime) ? el.currentTime : 0,
        autoPlay: !el.paused && !el.ended,
      };
    }
    setMediaError(false);
    setSwitchingMedia(true);
    setSelectedQuality(nextQuality);
    setSelectedAudioIdx(nextAudioIdx);
  };

  const handleAudioUploadSubmit = async (e) => {
    e.preventDefault();
    if (!audioFile || uploadingAudio || !onAddAudioTrack) return;
    setUploadingAudio(true);
    try {
      const updated = await onAddAudioTrack(video.id, audioFile, audioLang, audioTitle);
      if (updated) {
        const tracks = updated.audioTracks || [];
        const newestIdx = tracks.length > 0 ? tracks[tracks.length - 1].index : null;
        setShowAudioForm(false);
        setAudioFile(null);
        setAudioTitle('');
        if (newestIdx !== null) {
          switchMediaVariant(activeQuality, newestIdx);
        }
      }
    } finally {
      setUploadingAudio(false);
    }
  };

  const displayedLikes = video.likes;

  const upNextVideos = allVideos
    .filter((v) => v.id !== video.id)
    .sort((a, b) => {
      const aMatch = a.category === video.category ? 1 : 0;
      const bMatch = b.category === video.category ? 1 : 0;
      return bMatch - aMatch || b.views - a.views;
    });

  const handleQuickLocalTest = (e) => {
    const file = e.target.files?.[0];
    if (!file) return;
    setLocalPreviewUrl(URL.createObjectURL(file));
    setMediaError(false);
  };

  const handleCommentSubmit = async (e) => {
    e.preventDefault();
    const trimmed = commentText.trim();
    if (!trimmed || submittingComment) return;
    setSubmittingComment(true);
    try {
      const saved = await onAddComment(video.id, trimmed);
      if (saved !== false) {
        setCommentText('');
      }
    } finally {
      setSubmittingComment(false);
    }
  };

  return (
    <main className={`page-container watch-layout ${theaterMode ? 'watch-theater' : ''}`}>
      <section className="watch-primary">
        <div className="player-shell">
          {activeStreamUrl && !mediaError ? (
            // Note: For adaptive .m3u8 HLS streams, attach hls.js to videoRef.current here.
            <video
              ref={videoRef}
              key={activeStreamUrl}
              src={activeStreamUrl}
              poster={resolvedPosterUrl || undefined}
              controls
              playsInline
              preload="metadata"
              className="video-player"
              onLoadedMetadata={(e) => {
                const el = e.currentTarget;
                el.playbackRate = playbackRate;
                const resume = pendingMediaResumeRef.current;
                if (resume) {
                  pendingMediaResumeRef.current = null;
                  if (Number.isFinite(el.duration) && resume.time > 0) {
                    el.currentTime = Math.min(resume.time, el.duration);
                  }
                  if (resume.autoPlay) {
                    el.play().catch(() => {});
                  }
                }
              }}
              onCanPlay={() => setSwitchingMedia(false)}
              onError={() => {
                setSwitchingMedia(false);
                setMediaError(true);
              }}
            />
          ) : (
            <div className="player-placeholder">
              <ThumbnailArtwork video={video} className="placeholder-bg" />
              <div className="player-placeholder-overlay">
                <Icon.Film />
                <h3>
                  {mediaError
                    ? 'Unable to load stream URL'
                    : 'No video stream attached to this entry'}
                </h3>
                <p>
                  Upload a video on the Upload Page or pick a local file below to test live
                  HTML5 playback right now.
                </p>
                <div className="empty-actions">
                  <label className="btn btn-primary file-trigger">
                    Select Local Video
                    <input
                      type="file"
                      accept="video/*"
                      hidden
                      onChange={handleQuickLocalTest}
                    />
                  </label>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    onClick={onNavigateUpload}
                  >
                    Go to Upload Page
                  </button>
                </div>
              </div>
            </div>
          )}

          <div className="player-toolbar">
            <div className="player-toolbar-group">
              <span className="toolbar-label">Speed:</span>
              {[0.5, 1, 1.25, 1.5, 2].map((rate) => (
                <button
                  key={rate}
                  type="button"
                  className={`mini-pill ${playbackRate === rate ? 'mini-pill-active' : ''}`}
                  onClick={() => setPlaybackRate(rate)}
                >
                  {rate}x
                </button>
              ))}
              <button
                type="button"
                className="mini-pill"
                onClick={() => skipBy(-10)}
                aria-label="Rewind 10 seconds"
                title="Rewind 10 seconds (J or Left Arrow)"
              >
                -10s
              </button>
              <button
                type="button"
                className="mini-pill"
                onClick={() => skipBy(10)}
                aria-label="Forward 10 seconds"
                title="Forward 10 seconds (L or Right Arrow)"
              >
                +10s
              </button>
            </div>
            <div className="player-toolbar-group">
              {switchingMedia && (
                <span className="toolbar-label">Processing via FFmpeg...</span>
              )}
              {isServerStream && (
                <label className="toolbar-select-wrap">
                  <span className="toolbar-label">Quality:</span>
                  <select
                    className="toolbar-select"
                    aria-label="Video resolution"
                    value={activeQuality}
                    onChange={(e) => switchMediaVariant(e.target.value, effectiveAudioIdx)}
                  >
                    {resolutionOptions.map((resOpt) => (
                      <option key={resOpt} value={resOpt}>
                        {resOpt === 'original'
                          ? video.sourceHeight > 0
                            ? `Original (${video.sourceHeight}p)`
                            : 'Original'
                          : resOpt}
                      </option>
                    ))}
                  </select>
                </label>
              )}
              {isServerStream && audioTracks.length > 0 && (
                <label className="toolbar-select-wrap">
                  <span className="toolbar-label">Audio:</span>
                  <select
                    className="toolbar-select"
                    aria-label="Audio track language"
                    value={effectiveAudioIdx ?? 0}
                    onChange={(e) =>
                      switchMediaVariant(activeQuality, Number(e.target.value))
                    }
                  >
                    {audioTracks.map((track) => (
                      <option key={track.index} value={track.index}>
                        {track.label}
                        {track.language && track.language !== 'und'
                          ? ` (${track.language})`
                          : ''}
                      </option>
                    ))}
                  </select>
                </label>
              )}
              {canDeleteVideo && isServerStream && onAddAudioTrack && (
                <button
                  type="button"
                  className={`mini-pill ${showAudioForm ? 'mini-pill-active' : ''}`}
                  onClick={() => setShowAudioForm((prev) => !prev)}
                >
                  + Audio Track
                </button>
              )}
              <button
                type="button"
                className={`mini-pill ${theaterMode ? 'mini-pill-active' : ''}`}
                onClick={() => setTheaterMode((prev) => !prev)}
              >
                {theaterMode ? 'Exit Theater' : 'Theater Mode'}
              </button>
            </div>
          </div>
        </div>

        {showAudioForm && isServerStream && canDeleteVideo && (
          <form className="audio-track-panel" onSubmit={handleAudioUploadSubmit}>
            <div className="audio-track-panel-head">
              <strong>Add Multi-Audio Language Track (muxed with FFmpeg)</strong>
              <button
                type="button"
                className="text-btn"
                onClick={() => setShowAudioForm(false)}
              >
                Close
              </button>
            </div>
            <div className="audio-track-fields">
              <label className="btn btn-secondary file-trigger">
                <span>{audioFile ? audioFile.name : 'Choose Audio File (.mp3/.wav/.aac/.m4a)'}</span>
                <input
                  type="file"
                  accept="audio/*"
                  hidden
                  onChange={(e) => setAudioFile(e.target.files?.[0] || null)}
                />
              </label>
              <select
                className="toolbar-select audio-lang-select"
                aria-label="Audio language"
                value={audioLang}
                onChange={(e) => setAudioLang(e.target.value)}
              >
                <option value="eng">English (eng)</option>
                <option value="hin">Hindi (hin)</option>
                <option value="spa">Spanish (spa)</option>
                <option value="fra">French (fra)</option>
                <option value="deu">German (deu)</option>
                <option value="jpn">Japanese (jpn)</option>
                <option value="kor">Korean (kor)</option>
                <option value="tam">Tamil (tam)</option>
                <option value="tel">Telugu (tel)</option>
              </select>
              <input
                type="text"
                className="input-field audio-title-input"
                placeholder="Optional track label (e.g. Hindi Dub)"
                value={audioTitle}
                onChange={(e) => setAudioTitle(e.target.value)}
              />
              <button
                type="submit"
                className="btn btn-primary"
                disabled={!audioFile || uploadingAudio}
              >
                {uploadingAudio ? 'Muxing...' : 'Add Track'}
              </button>
            </div>
          </form>
        )}

        <h1 className="watch-title">{video.title}</h1>

        <div className="watch-actions-bar">
          <div className="channel-summary">
            <div className="channel-avatar channel-avatar-lg">
              {video.channel.slice(0, 1).toUpperCase()}
            </div>
            <div>
              <div className="channel-name">{video.channel}</div>
              <div className="channel-subs">
                {formatCompactNumber(video.subscribers)} subscribers
              </div>
            </div>
            <button
              type="button"
              className={`btn ${isSubscribed ? 'btn-secondary' : 'btn-primary'}`}
              onClick={() => onToggleSubscribe(video.channel)}
            >
              {isSubscribed ? 'Subscribed' : 'Subscribe'}
            </button>
          </div>

          <div className="engagement-buttons">
            <div className="vote-group">
              <button
                type="button"
                className={`btn btn-secondary ${userVote === 'like' ? 'btn-active' : ''}`}
                onClick={() => onVote(video.id, 'like')}
              >
                <Icon.ThumbUp />
                <span>{formatCompactNumber(displayedLikes)}</span>
              </button>
              <button
                type="button"
                className={`btn btn-secondary ${userVote === 'dislike' ? 'btn-active' : ''}`}
                onClick={() => onVote(video.id, 'dislike')}
                aria-label="Dislike"
              >
                <Icon.ThumbDown />
              </button>
            </div>

            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => onShare(video.id)}
            >
              <Icon.Share />
              <span>Share</span>
            </button>

            <button
              type="button"
              className={`btn btn-secondary ${isSaved ? 'btn-active' : ''}`}
              onClick={() => onToggleSave(video.id)}
            >
              <Icon.Bookmark />
              <span>{isSaved ? 'Saved' : 'Save'}</span>
            </button>

            {canDeleteVideo && (
              confirmDeleteVideo ? (
                <div className="delete-confirm-group">
                  <button
                    type="button"
                    className="btn btn-danger"
                    disabled={deletingVideo}
                    onClick={async () => {
                      setDeletingVideo(true);
                      const ok = await onDeleteVideo(video.id);
                      if (!ok) setDeletingVideo(false);
                    }}
                  >
                    <Icon.Trash />
                    <span>{deletingVideo ? 'Deleting...' : 'Confirm Delete'}</span>
                  </button>
                  <button
                    type="button"
                    className="btn btn-secondary"
                    disabled={deletingVideo}
                    onClick={() => setConfirmDeleteVideo(false)}
                  >
                    Cancel
                  </button>
                </div>
              ) : (
                <button
                  type="button"
                  className="btn btn-secondary btn-danger-outline"
                  onClick={() => setConfirmDeleteVideo(true)}
                >
                  <Icon.Trash />
                  <span>Delete</span>
                </button>
              )
            )}
          </div>
        </div>

        <div className="description-card">
          <div className="description-meta">
            <span>{formatCompactNumber(video.views)} views</span>
            <span>•</span>
            <span>{formatRelativeTime(video.createdAt)}</span>
            <span>•</span>
            <span>{video.category}</span>
            {video.visibility !== 'Public' && (
              <>
                <span>•</span>
                <span>{video.visibility}</span>
              </>
            )}
          </div>

          <p className={`description-text ${showFullDesc ? 'expanded' : ''}`}>
            {video.description || 'No description provided.'}
          </p>

          {video.tags.length > 0 && (
            <div className="tag-list">
              {video.tags.map((tag) => (
                <span key={tag} className="tag-pill">
                  #{tag}
                </span>
              ))}
            </div>
          )}

          {video.description && video.description.length > 110 && (
            <button
              type="button"
              className="text-btn"
              onClick={() => setShowFullDesc((prev) => !prev)}
            >
              {showFullDesc ? 'Show less' : 'Show more'}
            </button>
          )}
        </div>

        <section className="comments-section" aria-label="Comments">
          <h2>{video.comments.length} Comments</h2>

          <form className="comment-form" onSubmit={handleCommentSubmit}>
            <input
              type="text"
              className="input-field"
              placeholder="Add a comment..."
              value={commentText}
              onChange={(e) => setCommentText(e.target.value)}
            />
            <button
              type="submit"
              className="btn btn-primary"
              disabled={!commentText.trim() || submittingComment}
            >
              {submittingComment ? 'Posting...' : 'Comment'}
            </button>
          </form>

          <div className="comment-list">
            {video.comments.map((c) => (
              <div key={c.id} className="comment-item">
                <div className="channel-avatar">
                  {c.author.slice(0, 1).toUpperCase()}
                </div>
                <div className="comment-body">
                  <div className="comment-header">
                    <strong>{c.author}</strong>
                    <span>{c.createdAt}</span>
                    {canDeleteComment(c) && (
                      <button
                        type="button"
                        className="comment-delete-btn"
                        onClick={() => onDeleteComment(video.id, c.id)}
                        aria-label="Delete comment"
                        title="Delete comment"
                      >
                        <Icon.Trash />
                      </button>
                    )}
                  </div>
                  <p>{c.text}</p>
                </div>
              </div>
            ))}
          </div>
        </section>
      </section>

      <aside className="watch-sidebar" aria-label="Up next videos">
        <h2 className="sidebar-heading">Up Next</h2>
        <div className="up-next-list">
          {upNextVideos.map((item) => (
            <button
              key={item.id}
              type="button"
              className="up-next-card"
              onClick={() => onOpenVideo(item.id)}
            >
              <div className="up-next-thumb">
                <ThumbnailArtwork video={item} />
                <span className="duration-badge">{item.duration}</span>
              </div>
              <div className="up-next-info">
                <h3>{item.title}</h3>
                <p>{item.channel}</p>
                <p>
                  {formatCompactNumber(item.views)} views • {formatRelativeTime(item.createdAt)}
                </p>
              </div>
            </button>
          ))}
        </div>
      </aside>
    </main>
  );
}

// ---------- Page 3: Upload Page ----------

function UploadPage({ channelName, clientId, authToken, onAuthRequired, onPublishVideo, onCancel }) {
  const [sourceMode, setSourceMode] = useState('file'); // 'file' | 'url'
  const [videoFile, setVideoFile] = useState(null);
  const [previewUrl, setPreviewUrl] = useState('');
  const [remoteUrl, setRemoteUrl] = useState('');
  const [duration, setDuration] = useState('0:00');
  const [thumbnailUrl, setThumbnailUrl] = useState('');
  const [thumbnailFile, setThumbnailFile] = useState(null);
  const [title, setTitle] = useState('');
  const [description, setDescription] = useState('');
  const [category, setCategory] = useState('Tech');
  const [tagsInput, setTagsInput] = useState('');
  const [visibility, setVisibility] = useState('Public');
  const [isDragging, setIsDragging] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [progress, setProgress] = useState(0);
  const [uploadStatusText, setUploadStatusText] = useState('');
  const [pendingSession, setPendingSession] = useState(null);
  const [error, setError] = useState('');

  const isLocalUploadConnection =
    isLocalhostOrigin() ||
    API_BASE_URL.startsWith('http://localhost') ||
    API_BASE_URL.startsWith('http://127.0.0.1');

  // Track whether the preview ObjectURL was handed off to App state on publish
  const publishedRef = useRef(false);
  const previewUrlRef = useRef('');
  const uploadAbortRef = useRef({
    cancelled: false,
    xhrs: new Set(),
    pollController: null,
    pollTimeoutId: null,
    pollCancelReject: null,
    uploadId: '',
    inFinalization: false,
  });

  useEffect(() => {
    previewUrlRef.current = previewUrl;
  }, [previewUrl]);

  useEffect(() => {
    const abortState = uploadAbortRef.current;
    return () => {
      abortState.cancelled = true;
      abortState.xhrs.forEach((xhr) => xhr.abort());
      abortState.xhrs.clear();
      if (abortState.pollController) {
        abortState.pollController.abort();
        abortState.pollController = null;
      }
      if (abortState.pollCancelReject) {
        abortState.pollCancelReject();
      } else if (abortState.pollTimeoutId !== null) {
        clearTimeout(abortState.pollTimeoutId);
        abortState.pollTimeoutId = null;
      }
      if (!publishedRef.current && previewUrlRef.current) {
        URL.revokeObjectURL(previewUrlRef.current);
      }
    };
  }, []);

  const handleVideoFileSelect = async (file) => {
    if (!file) return;
    if (!file.type.startsWith('video/')) {
      setError('Please select a valid video file (MP4, WebM, MOV, MKV).');
      return;
    }

    setError('');
    setPendingSession(null);
    if (previewUrl) URL.revokeObjectURL(previewUrl);

    const objectUrl = URL.createObjectURL(file);
    setVideoFile(file);
    setPreviewUrl(objectUrl);

    if (!title.trim()) {
      const cleanName = file.name.replace(/\.[^/.]+$/, '').replace(/[_-]+/g, ' ');
      setTitle(cleanName);
    }

    const meta = await extractVideoMetadata(objectUrl);
    setDuration(meta.duration);
    if (meta.thumbnailUrl) {
      setThumbnailUrl((prev) => prev || meta.thumbnailUrl);
    }
  };

  const handleCustomThumbnail = (e) => {
    const imgFile = e.target.files?.[0];
    if (!imgFile) return;
    setThumbnailFile(imgFile);
    const reader = new FileReader();
    reader.onload = () => setThumbnailUrl(String(reader.result || ''));
    reader.readAsDataURL(imgFile);
  };

  const handleDrop = (e) => {
    e.preventDefault();
    setIsDragging(false);
    const dropped = e.dataTransfer.files?.[0];
    handleVideoFileSelect(dropped);
  };

  const cancelActiveUpload = () => {
    const ctrl = uploadAbortRef.current;
    ctrl.cancelled = true;
    ctrl.xhrs.forEach((xhr) => xhr.abort());
    ctrl.xhrs.clear();
    if (ctrl.pollController) {
      ctrl.pollController.abort();
      ctrl.pollController = null;
    }
    if (ctrl.pollCancelReject) {
      ctrl.pollCancelReject();
    } else if (ctrl.pollTimeoutId !== null) {
      clearTimeout(ctrl.pollTimeoutId);
      ctrl.pollTimeoutId = null;
    }
    const activeUploadId = ctrl.uploadId;
    ctrl.uploadId = '';
    ctrl.inFinalization = false;
    setPendingSession(null);
    if (activeUploadId && HAS_BACKEND && authToken) {
      fetch(`${API_BASE_URL}/api/uploads/${encodeURIComponent(activeUploadId)}`, {
        method: 'DELETE',
        headers: {
          Authorization: `Bearer ${authToken}`,
          'X-Client-Id': clientId,
        },
      }).catch(() => {});
    }
    setUploading(false);
    setProgress(0);
    setUploadStatusText('');
  };

  const sendBinaryChunk = (uploadId, chunkIndex, chunkBlob, onChunkProgress) => {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      const ctrl = uploadAbortRef.current;
      ctrl.xhrs.add(xhr);
      xhr.open(
        'PUT',
        `${API_BASE_URL}/api/uploads/${encodeURIComponent(uploadId)}/chunks/${chunkIndex}`
      );
      xhr.setRequestHeader('Content-Type', 'application/octet-stream');
      if (clientId) {
        xhr.setRequestHeader('X-Client-Id', clientId);
      }
      if (authToken) {
        xhr.setRequestHeader('Authorization', `Bearer ${authToken}`);
      }
      xhr.upload.onprogress = (evt) => {
        if (evt.lengthComputable && onChunkProgress) {
          onChunkProgress(evt.loaded);
        }
      };
      xhr.onload = () => {
        ctrl.xhrs.delete(xhr);
        if (xhr.status >= 200 && xhr.status < 300) {
          resolve();
          return;
        }
        let msg = `Chunk ${chunkIndex + 1} failed (${xhr.status})`;
        try {
          const parsed = JSON.parse(xhr.responseText);
          if (parsed?.detail) msg = parsed.detail;
        } catch {
          // ignore non-JSON error
        }
        const err = new Error(msg);
        err.status = xhr.status;
        reject(err);
      };
      xhr.onabort = () => {
        ctrl.xhrs.delete(xhr);
        const err = new Error('Upload cancelled.');
        err.aborted = true;
        reject(err);
      };
      xhr.onerror = () => {
        ctrl.xhrs.delete(xhr);
        reject(new Error(`Network error uploading chunk ${chunkIndex + 1}`));
      };
      xhr.send(chunkBlob);
    });
  };

  const sleepForPoll = (ms) => {
    return new Promise((resolve, reject) => {
      const ctrl = uploadAbortRef.current;
      if (ctrl.cancelled) {
        const abortErr = new Error('Upload cancelled.');
        abortErr.aborted = true;
        reject(abortErr);
        return;
      }
      const tid = window.setTimeout(() => {
        ctrl.pollTimeoutId = null;
        ctrl.pollCancelReject = null;
        if (ctrl.cancelled) {
          const abortErr = new Error('Upload cancelled.');
          abortErr.aborted = true;
          reject(abortErr);
          return;
        }
        resolve();
      }, ms);
      ctrl.pollTimeoutId = tid;
      ctrl.pollCancelReject = () => {
        clearTimeout(tid);
        ctrl.pollTimeoutId = null;
        ctrl.pollCancelReject = null;
        const abortErr = new Error('Upload cancelled.');
        abortErr.aborted = true;
        reject(abortErr);
      };
    });
  };

  const triggerCompleteOnce = async (uploadId) => {
    const ctrl = uploadAbortRef.current;
    const controller = new AbortController();
    ctrl.pollController = controller;
    try {
      return await fetch(
        `${API_BASE_URL}/api/uploads/${encodeURIComponent(uploadId)}/complete`,
        {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${authToken}`,
            'X-Client-Id': clientId,
          },
          signal: controller.signal,
        }
      );
    } finally {
      if (ctrl.pollController === controller) {
        ctrl.pollController = null;
      }
    }
  };

  const pollUploadStatus = async (uploadId, initialDelayMs = 400) => {
    const ctrl = uploadAbortRef.current;
    ctrl.inFinalization = true;
    let delayMs = initialDelayMs;
    let consecutiveTransientErrors = 0;
    let retriggerCount = 0;
    let retriggeredPendingStreak = false;

    while (!ctrl.cancelled) {
      if (delayMs > 0) {
        await sleepForPoll(delayMs);
      }
      delayMs = UPLOAD_STATUS_POLL_INTERVAL_MS;

      if (ctrl.cancelled) {
        const abortErr = new Error('Upload cancelled.');
        abortErr.aborted = true;
        throw abortErr;
      }

      const controller = new AbortController();
      ctrl.pollController = controller;
      let statusRes;
      try {
        statusRes = await fetch(
          `${API_BASE_URL}/api/uploads/${encodeURIComponent(uploadId)}`,
          {
            headers: {
              Authorization: `Bearer ${authToken}`,
              'X-Client-Id': clientId,
            },
            signal: controller.signal,
          }
        );
      } catch (fetchErr) {
        if (ctrl.cancelled || fetchErr?.name === 'AbortError') {
          const abortErr = new Error('Upload cancelled.', { cause: fetchErr });
          abortErr.aborted = true;
          throw abortErr;
        }
        consecutiveTransientErrors += 1;
        if (consecutiveTransientErrors > MAX_STATUS_POLL_ERRORS) {
          throw new Error(
            'Lost connection while checking upload status. Your chunks are preserved—click "Check Upload Status" to retry.',
            { cause: fetchErr }
          );
        }
        setUploadStatusText('Waiting to reconnect to check upload status...');
        continue;
      } finally {
        if (ctrl.pollController === controller) {
          ctrl.pollController = null;
        }
      }

      if (statusRes.status === 401) {
        const msg = await readErrorDetail(statusRes, 'Authentication required.');
        const err = new Error(msg);
        err.status = 401;
        throw err;
      }

      if (statusRes.status === 404) {
        setPendingSession(null);
        ctrl.uploadId = '';
        ctrl.inFinalization = false;
        const msg = await readErrorDetail(statusRes, 'Upload session not found.');
        const err = new Error(msg);
        err.status = 404;
        throw err;
      }

      if ([429, 502, 503, 504].includes(statusRes.status)) {
        consecutiveTransientErrors += 1;
        if (consecutiveTransientErrors > MAX_STATUS_POLL_ERRORS) {
          throw new Error(
            `Server returned ${statusRes.status} while checking upload status. Your chunks are preserved—click "Check Upload Status" to retry.`
          );
        }
        if (statusRes.status === 429) {
          const retryAfter = Number(statusRes.headers.get('Retry-After') || '0');
          if (Number.isFinite(retryAfter) && retryAfter > 0) {
            delayMs = Math.max(UPLOAD_STATUS_POLL_INTERVAL_MS, retryAfter * 1000);
          }
        }
        setUploadStatusText(
          `Server busy (${statusRes.status}) — continuing status check...`
        );
        continue;
      }

      if (!statusRes.ok) {
        const msg = await readErrorDetail(
          statusRes,
          `Could not check upload status (${statusRes.status})`
        );
        const err = new Error(msg);
        err.status = statusRes.status;
        throw err;
      }

      consecutiveTransientErrors = 0;
      const statusData = await statusRes.json();

      if (statusData.status === 'completed') {
        let publishedVideo = statusData.video;
        if ((!publishedVideo || !publishedVideo.id) && statusData.videoId) {
          const videoRes = await fetch(
            `${API_BASE_URL}/api/videos/${encodeURIComponent(statusData.videoId)}?count_view=false`
          );
          if (videoRes.ok) {
            publishedVideo = await videoRes.json();
          }
        }
        if (publishedVideo && publishedVideo.id) {
          ctrl.uploadId = '';
          ctrl.inFinalization = false;
          setPendingSession(null);
          setProgress(100);
          setUploadStatusText('Processing complete!');
          return publishedVideo;
        }
        throw new Error('Upload completed on server, but video details could not be loaded.');
      }

      if (statusData.status === 'failed') {
        ctrl.inFinalization = false;
        throw new Error(statusData.error || 'Server failed to assemble uploaded chunks.');
      }

      if (statusData.status === 'aborted') {
        ctrl.uploadId = '';
        ctrl.inFinalization = false;
        setPendingSession(null);
        const abortErr = new Error('Upload cancelled.');
        abortErr.aborted = true;
        throw abortErr;
      }

      if (statusData.status === 'pending') {
        if (!retriggeredPendingStreak && retriggerCount < 3) {
          retriggeredPendingStreak = true;
          retriggerCount += 1;
          setUploadStatusText('Retrying finalization request on server...');
          try {
            const retryComplete = await triggerCompleteOnce(uploadId);
            if (retryComplete.ok) {
              const retryData = await retryComplete.json();
              if (retryData?.status === 'completed' && retryData?.video?.id) {
                ctrl.uploadId = '';
                ctrl.inFinalization = false;
                setPendingSession(null);
                setProgress(100);
                setUploadStatusText('Processing complete!');
                return retryData.video;
              }
            } else if (![502, 503, 504].includes(retryComplete.status)) {
              const msg = await readErrorDetail(
                retryComplete,
                `Could not finalize upload (${retryComplete.status})`
              );
              const err = new Error(msg);
              err.status = retryComplete.status;
              throw err;
            }
          } catch (retryErr) {
            if (retryErr?.aborted || ctrl.cancelled || retryErr?.name === 'AbortError') {
              const abortErr = new Error('Upload cancelled.', { cause: retryErr });
              abortErr.aborted = true;
              throw abortErr;
            }
            if (retryErr?.status) {
              throw retryErr;
            }
          }
        } else if (
          Array.isArray(statusData.receivedChunks) &&
          statusData.totalChunks > 0 &&
          statusData.receivedChunks.length < statusData.totalChunks
        ) {
          throw new Error(
            `Upload incomplete (${statusData.receivedChunks.length} of ${statusData.totalChunks} chunks received on server).`
          );
        }
      } else {
        retriggeredPendingStreak = false;
        if (statusData.stage === 'probing') {
          setUploadStatusText('Inspecting video streams with FFprobe...');
        } else if (
          typeof statusData.assembledBytes === 'number' &&
          statusData.fileSize > 0
        ) {
          const mergePct = Math.min(
            99,
            Math.round((statusData.assembledBytes / statusData.fileSize) * 100)
          );
          setUploadStatusText(
            `Merging chunks on server (${formatBytes(statusData.assembledBytes)} / ${formatBytes(
              statusData.fileSize
            )}, ${mergePct}%)...`
          );
        } else {
          setUploadStatusText('Merging chunks on server in background...');
        }
      }
    }

    const abortErr = new Error('Upload cancelled.');
    abortErr.aborted = true;
    throw abortErr;
  };

  const finalizeChunkedUpload = async (uploadId, fileMeta = null) => {
    const ctrl = uploadAbortRef.current;
    ctrl.inFinalization = true;
    setProgress(99);
    setUploadStatusText('Starting background assembly on server...');
    setPendingSession({
      uploadId,
      fileName: fileMeta?.name || videoFile?.name || '',
      fileSize: fileMeta?.size || videoFile?.size || 0,
    });

    let completeRes = null;
    let completeNetworkError = null;
    try {
      completeRes = await triggerCompleteOnce(uploadId);
    } catch (err) {
      if (err?.aborted || ctrl.cancelled || err?.name === 'AbortError') {
        const abortErr = new Error('Upload cancelled.', { cause: err });
        abortErr.aborted = true;
        throw abortErr;
      }
      completeNetworkError = err;
    }

    // Never auto-call DELETE on 504/502/503/network timeout during finalization; poll status instead.
    if (
      completeNetworkError ||
      (completeRes && [502, 503, 504].includes(completeRes.status))
    ) {
      const reason = completeRes ? `HTTP ${completeRes.status}` : 'network timeout';
      setUploadStatusText(
        `Finalization returned ${reason} — polling server assembly status...`
      );
      return await pollUploadStatus(uploadId, 1000);
    }

    if (!completeRes.ok) {
      const msg = await readErrorDetail(
        completeRes,
        `Could not finalize upload (${completeRes.status})`
      );
      const err = new Error(msg);
      err.status = completeRes.status;
      throw err;
    }

    const completeData = await completeRes.json();
    if (completeData?.status === 'completed' && completeData?.video?.id) {
      ctrl.uploadId = '';
      ctrl.inFinalization = false;
      setPendingSession(null);
      setProgress(100);
      setUploadStatusText('Processing complete!');
      return completeData.video;
    }
    if (completeData?.id && completeData?.streamUrl) {
      ctrl.uploadId = '';
      ctrl.inFinalization = false;
      setPendingSession(null);
      setProgress(100);
      setUploadStatusText('Processing complete!');
      return completeData;
    }

    setUploadStatusText('Merging chunks on server in background...');
    return await pollUploadStatus(uploadId, 400);
  };

  const initChunkedSession = async (file, thumbBlob, metaFields, chunkSizeBytes) => {
    const initForm = new FormData();
    initForm.append('title', metaFields.title);
    initForm.append('description', metaFields.description);
    initForm.append('category', metaFields.category);
    initForm.append('visibility', metaFields.visibility);
    initForm.append('tags', metaFields.tags);
    initForm.append('duration', metaFields.duration);
    initForm.append('channel', metaFields.channel);
    initForm.append('filename', file.name || 'upload.mp4');
    initForm.append('fileSize', String(file.size));
    initForm.append('contentType', file.type || 'video/mp4');
    initForm.append('chunkSize', String(chunkSizeBytes));
    if (thumbBlob) {
      initForm.append('thumbnail', thumbBlob, thumbBlob.name || 'thumb.jpg');
    }

    return await fetch(`${API_BASE_URL}/api/uploads/init`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${authToken}`,
        'X-Client-Id': clientId,
      },
      body: initForm,
    });
  };

  const uploadViaChunks = async (file, thumbBlob, metaFields) => {
    const ctrl = uploadAbortRef.current;
    ctrl.cancelled = false;
    ctrl.uploadId = '';
    ctrl.inFinalization = false;
    setPendingSession(null);
    setUploadStatusText('Starting chunked upload session...');

    const preferredChunkSize = isLocalUploadConnection
      ? LOCAL_UPLOAD_CHUNK_SIZE_BYTES
      : UPLOAD_CHUNK_SIZE_BYTES;
    let initRes = await initChunkedSession(file, thumbBlob, metaFields, preferredChunkSize);
    if (initRes.status === 400 && preferredChunkSize > UPLOAD_CHUNK_SIZE_BYTES) {
      initRes = await initChunkedSession(file, thumbBlob, metaFields, UPLOAD_CHUNK_SIZE_BYTES);
    }

    if (!initRes.ok) {
      const msg = await readErrorDetail(initRes, `Could not start upload (${initRes.status})`);
      const err = new Error(msg);
      err.status = initRes.status;
      throw err;
    }

    const { uploadId, chunkSize, totalChunks } = await initRes.json();
    ctrl.uploadId = uploadId;

    const chunkLoadedBytes = new Array(totalChunks).fill(0);
    const updateOverallProgress = () => {
      let totalLoaded = 0;
      for (let i = 0; i < chunkLoadedBytes.length; i += 1) {
        totalLoaded += chunkLoadedBytes[i];
      }
      const overallPct = Math.min(99, Math.round((totalLoaded / file.size) * 99));
      setProgress(overallPct);
    };

    const concurrency = isLocalUploadConnection
      ? Math.min(LOCAL_CHUNK_UPLOAD_CONCURRENCY, totalChunks)
      : 1;
    let nextChunkIndex = 0;
    let completedChunks = 0;
    let uploadFailed = false;

    const uploadWorker = async () => {
      while (!ctrl.cancelled && !uploadFailed) {
        const chunkIndex = nextChunkIndex;
        if (chunkIndex >= totalChunks) return;
        nextChunkIndex += 1;

        const start = chunkIndex * chunkSize;
        const end = Math.min(file.size, start + chunkSize);
        const expectedLen = end - start;
        const slice = file.slice(start, end);

        let sent = false;
        let lastErr = null;
        for (let attempt = 0; attempt <= MAX_CHUNK_UPLOAD_RETRIES; attempt += 1) {
          if (ctrl.cancelled || uploadFailed) {
            const abortErr = new Error('Upload cancelled.');
            abortErr.aborted = true;
            throw abortErr;
          }
          setUploadStatusText(
            `Uploading chunk ${Math.min(completedChunks + 1, totalChunks)} of ${totalChunks}${
              attempt > 0 ? ` (retry ${attempt}/${MAX_CHUNK_UPLOAD_RETRIES})` : ''
            }...`
          );
          try {
            chunkLoadedBytes[chunkIndex] = 0;
            await sendBinaryChunk(uploadId, chunkIndex, slice, (loaded) => {
              chunkLoadedBytes[chunkIndex] = Math.min(loaded, expectedLen);
              updateOverallProgress();
            });
            chunkLoadedBytes[chunkIndex] = expectedLen;
            completedChunks += 1;
            updateOverallProgress();
            sent = true;
            break;
          } catch (err) {
            lastErr = err;
            if (err?.aborted) throw err;
            const status = err?.status;
            const retryable = !status || status >= 500 || status === 408 || status === 429;
            if (!retryable || attempt >= MAX_CHUNK_UPLOAD_RETRIES) {
              throw err;
            }
            await new Promise((r) => setTimeout(r, 1000 * 2 ** attempt));
          }
        }
        if (!sent && lastErr) throw lastErr;
      }
    };

    try {
      await Promise.all(Array.from({ length: concurrency }, () => uploadWorker()));
    } catch (err) {
      uploadFailed = true;
      ctrl.xhrs.forEach((xhr) => xhr.abort());
      ctrl.xhrs.clear();
      throw err;
    }

    if (ctrl.cancelled) {
      const abortErr = new Error('Upload cancelled.');
      abortErr.aborted = true;
      throw abortErr;
    }

    return await finalizeChunkedUpload(uploadId, file);
  };

  const handleCheckPendingUpload = async () => {
    if (!pendingSession?.uploadId || uploading) return;
    if (UPLOAD_API_ENDPOINT && !authToken) {
      onAuthRequired('sign in to check upload status.');
      return;
    }
    setError('');
    setUploading(true);
    setProgress(99);
    setUploadStatusText('Checking upload status on server...');
    const ctrl = uploadAbortRef.current;
    ctrl.cancelled = false;
    ctrl.uploadId = pendingSession.uploadId;
    ctrl.inFinalization = true;

    try {
      const videoResult = await pollUploadStatus(pendingSession.uploadId, 0);
      if (videoResult && videoResult.id) {
        onPublishVideo(videoResult);
      }
    } catch (err) {
      if (err?.aborted) {
        setUploading(false);
        setProgress(0);
        setUploadStatusText('');
        return;
      }
      if (err?.status === 401) {
        onAuthRequired('your session expired. Sign in to check upload status.');
      }
      setError(err.message || 'Could not check upload status.');
      setUploadStatusText('');
      setUploading(false);
    }
  };

  const uploadViaApiOrSimulate = (formData) => {
    return new Promise((resolve, reject) => {
      if (UPLOAD_API_ENDPOINT) {
        const xhr = new XMLHttpRequest();
        const ctrl = uploadAbortRef.current;
        ctrl.xhrs.add(xhr);
        xhr.open('POST', UPLOAD_API_ENDPOINT);
        if (clientId) {
          xhr.setRequestHeader('X-Client-Id', clientId);
        }
        if (authToken) {
          xhr.setRequestHeader('Authorization', `Bearer ${authToken}`);
        }
        xhr.upload.onprogress = (evt) => {
          if (evt.lengthComputable) {
            setProgress(Math.round((evt.loaded / evt.total) * 100));
          }
        };
        xhr.onload = () => {
          ctrl.xhrs.delete(xhr);
          if (xhr.status >= 200 && xhr.status < 300) {
            try {
              resolve(JSON.parse(xhr.responseText));
            } catch {
              resolve({});
            }
          } else {
            let msg = `Upload failed (${xhr.status})`;
            try {
              const parsed = JSON.parse(xhr.responseText);
              if (parsed?.detail) msg = parsed.detail;
            } catch {
              // ignore non-JSON error
            }
            const err = new Error(msg);
            err.status = xhr.status;
            reject(err);
          }
        };
        xhr.onabort = () => {
          ctrl.xhrs.delete(xhr);
          const err = new Error('Upload cancelled.');
          err.aborted = true;
          reject(err);
        };
        xhr.onerror = () => {
          ctrl.xhrs.delete(xhr);
          reject(new Error('Network error during upload'));
        };
        xhr.send(formData);
        return;
      }

      // Standalone browser simulation when no backend API is configured
      let pct = 0;
      const timer = setInterval(() => {
        pct = Math.min(100, pct + 15);
        setProgress(pct);
        if (pct >= 100) {
          clearInterval(timer);
          resolve({});
        }
      }, 120);
    });
  };

  const handleSubmit = async (e) => {
    e.preventDefault();
    setError('');

    if (UPLOAD_API_ENDPOINT && !authToken) {
      onAuthRequired('upload videos.');
      return;
    }

    const trimmedTitle = title.trim();
    if (!trimmedTitle) {
      setError('Please enter a video title.');
      return;
    }
    if (sourceMode === 'file' && !videoFile) {
      setError('Please choose a video file to upload.');
      return;
    }
    if (sourceMode === 'url' && !remoteUrl.trim()) {
      setError('Please provide a valid stream URL.');
      return;
    }

    setUploading(true);
    setProgress(0);
    setUploadStatusText('Uploading video...');

    try {
      const resolvedDuration = duration === '0:00' ? '0:10' : duration;
      let resolvedThumb = null;
      if (thumbnailFile) {
        resolvedThumb = thumbnailFile;
      } else if (thumbnailUrl) {
        resolvedThumb = dataUrlToBlob(thumbnailUrl);
      }

      let apiResponse;
      if (
        HAS_BACKEND &&
        sourceMode === 'file' &&
        videoFile &&
        videoFile.size >= CHUNK_UPLOAD_THRESHOLD_BYTES
      ) {
        apiResponse = await uploadViaChunks(videoFile, resolvedThumb, {
          title: trimmedTitle,
          description: description.trim(),
          category,
          visibility,
          tags: tagsInput,
          duration: resolvedDuration,
          channel: channelName || 'Your Channel',
        });
      } else {
        const formData = new FormData();
        formData.append('title', trimmedTitle);
        formData.append('description', description.trim());
        formData.append('category', category);
        formData.append('visibility', visibility);
        formData.append('tags', tagsInput);
        formData.append('duration', resolvedDuration);
        formData.append('channel', channelName || 'Your Channel');
        if (videoFile) formData.append('video', videoFile);
        else formData.append('streamUrl', remoteUrl.trim());

        if (resolvedThumb) {
          formData.append('thumbnail', resolvedThumb, resolvedThumb.name || 'thumb.jpg');
        }
        apiResponse = await uploadViaApiOrSimulate(formData);
      }

      if (apiResponse && apiResponse.id) {
        onPublishVideo(apiResponse);
        return;
      }

      const streamSource = sourceMode === 'file' ? previewUrl : remoteUrl.trim();
      if (sourceMode === 'file') {
        publishedRef.current = true;
      }

      const tags = tagsInput
        .split(',')
        .map((t) => t.trim().replace(/^#/, ''))
        .filter(Boolean);

      onPublishVideo({
        id: `vid-${Date.now()}`,
        title: trimmedTitle,
        description: description.trim(),
        channel: channelName || 'Your Channel',
        subscribers: 0,
        views: 0,
        createdAt: Date.now(),
        duration: resolvedDuration,
        category,
        tags,
        visibility,
        thumbnailUrl,
        accentGradient: 'linear-gradient(135deg, #e11d48 0%, #2563eb 100%)',
        streamUrl: streamSource,
        likes: 0,
        comments: [],
      });
    } catch (err) {
      if (err?.aborted) {
        setUploading(false);
        setProgress(0);
        setUploadStatusText('');
        return;
      }
      if (err?.status === 401) {
        onAuthRequired('your session expired. Sign in to upload.');
      }
      setError(err.message || 'Upload failed.');
      setUploadStatusText('');
      setUploading(false);
    }
  };

  const activePreview = sourceMode === 'file' ? previewUrl : remoteUrl.trim();

  return (
    <main className="page-container">
      <div className="upload-header">
        <div>
          <h1>Upload & Stream Video</h1>
          <p>Publish a local video file or attach a stream URL to watch immediately.</p>
        </div>
        <div className="mode-toggle" role="tablist">
          <button
            type="button"
            className={`mini-pill ${sourceMode === 'file' ? 'mini-pill-active' : ''}`}
            onClick={() => setSourceMode('file')}
          >
            Video File
          </button>
          <button
            type="button"
            className={`mini-pill ${sourceMode === 'url' ? 'mini-pill-active' : ''}`}
            onClick={() => setSourceMode('url')}
          >
            Stream URL
          </button>
        </div>
      </div>

      <form className="upload-grid" onSubmit={handleSubmit}>
        <section className="upload-media-col">
          {sourceMode === 'file' ? (
            <div
              className={`dropzone ${isDragging ? 'dropzone-active' : ''}`}
              onDragOver={(e) => {
                e.preventDefault();
                setIsDragging(true);
              }}
              onDragLeave={() => setIsDragging(false)}
              onDrop={handleDrop}
            >
              <Icon.Upload />
              <h3>{videoFile ? videoFile.name : 'Drag & drop your video file here'}</h3>
              <p>
                {videoFile
                  ? `${formatBytes(videoFile.size)} • Duration ${duration}${
                      videoFile.size >= CHUNK_UPLOAD_THRESHOLD_BYTES
                        ? isLocalUploadConnection
                          ? ' • Chunked 50 MB upload (direct localhost)'
                          : ' • Chunked 10 MB upload (Cloudflare Tunnel safe)'
                        : ''
                    }`
                  : isLocalUploadConnection
                    ? 'MP4, WebM, or MOV supported (multi-GB files upload directly in 50 MB chunks)'
                    : 'MP4, WebM, or MOV supported (multi-GB files upload automatically in 10 MB chunks)'}
              </p>
              <label className="btn btn-secondary file-trigger">
                {videoFile ? 'Choose Another File' : 'Browse Files'}
                <input
                  type="file"
                  accept="video/*"
                  hidden
                  onChange={(e) => handleVideoFileSelect(e.target.files?.[0])}
                />
              </label>
            </div>
          ) : (
            <div className="field-group">
              <label htmlFor="stream-url">Stream URL (MP4, WebM, or HLS .m3u8)</label>
              <input
                id="stream-url"
                type="url"
                className="input-field"
                placeholder="https://cdn.example.com/videos/demo.mp4"
                value={remoteUrl}
                onChange={(e) => setRemoteUrl(e.target.value)}
              />
            </div>
          )}

          <div className="preview-box">
            <div className="preview-box-label">Live Preview</div>
            {activePreview ? (
              <video
                src={activePreview}
                poster={thumbnailUrl || undefined}
                controls
                playsInline
                className="video-player"
              />
            ) : (
              <div className="preview-empty">Select a video to preview playback</div>
            )}
          </div>
        </section>

        <section className="upload-form-col">
          <div className="field-group">
            <label htmlFor="video-title">Title *</label>
            <input
              id="video-title"
              type="text"
              className="input-field"
              placeholder="Give your video a clear title"
              value={title}
              onChange={(e) => setTitle(e.target.value)}
              maxLength={120}
              required
            />
          </div>

          <div className="field-group">
            <label htmlFor="video-desc">Description</label>
            <textarea
              id="video-desc"
              rows={4}
              className="input-field"
              placeholder="Tell viewers what this video is about..."
              value={description}
              onChange={(e) => setDescription(e.target.value)}
            />
          </div>

          <div className="field-row">
            <div className="field-group">
              <label htmlFor="video-category">Category</label>
              <select
                id="video-category"
                className="input-field"
                value={category}
                onChange={(e) => setCategory(e.target.value)}
              >
                {CATEGORIES.filter((c) => c !== 'All').map((cat) => (
                  <option key={cat} value={cat}>
                    {cat}
                  </option>
                ))}
              </select>
            </div>

            <div className="field-group">
              <label htmlFor="video-visibility">Visibility</label>
              <select
                id="video-visibility"
                className="input-field"
                value={visibility}
                onChange={(e) => setVisibility(e.target.value)}
              >
                <option value="Public">Public</option>
                <option value="Unlisted">Unlisted</option>
                <option value="Private">Private</option>
              </select>
            </div>
          </div>

          <div className="field-group">
            <label htmlFor="video-tags">Tags (comma separated)</label>
            <input
              id="video-tags"
              type="text"
              className="input-field"
              placeholder="react, tutorial, streaming"
              value={tagsInput}
              onChange={(e) => setTagsInput(e.target.value)}
            />
          </div>

          <div className="field-group">
            <label>Thumbnail (auto-captured from video or custom)</label>
            <div className="thumb-upload-row">
              <div className="thumb-mini-preview">
                {thumbnailUrl ? (
                  <img src={thumbnailUrl} alt="Thumbnail preview" />
                ) : (
                  <span>Auto</span>
                )}
              </div>
              <label className="btn btn-secondary file-trigger">
                Upload Custom Thumbnail
                <input
                  type="file"
                  accept="image/*"
                  hidden
                  onChange={handleCustomThumbnail}
                />
              </label>
            </div>
          </div>

          {!isLocalUploadConnection &&
            sourceMode === 'file' &&
            videoFile &&
            videoFile.size >= LARGE_FILE_TUNNEL_NOTICE_BYTES && (
              <div className="form-info">
                Large file detected ({formatBytes(videoFile.size)}). Uploading over a tunnel
                can take hours—if you are on your own PC, open{' '}
                <a href="http://localhost" target="_blank" rel="noreferrer">
                  http://localhost
                </a>{' '}
                to upload directly (~3–5 min for 30 GB).
              </div>
            )}

          {error && <div className="form-error">{error}</div>}

          {pendingSession && !uploading && (
            <div className="form-info">
              <span>
                Chunks are uploaded for{' '}
                <strong>{pendingSession.fileName || pendingSession.uploadId}</strong>. You can
                poll the server without re-uploading.
              </span>
            </div>
          )}

          {uploading && (
            <div className="progress-wrap" aria-live="polite">
              <div className="progress-labels">
                <span>
                  {uploadStatusText ||
                    (progress < 100 ? 'Uploading video...' : 'Processing complete!')}
                </span>
                <span>{progress}%</span>
              </div>
              <div className="progress-track">
                <div className="progress-fill" style={{ width: `${progress}%` }} />
              </div>
            </div>
          )}

          <div className="form-actions">
            <button
              type="button"
              className="btn btn-secondary"
              onClick={() => {
                if (uploading) {
                  cancelActiveUpload();
                } else {
                  onCancel();
                }
              }}
            >
              {uploading ? 'Cancel Upload' : 'Cancel'}
            </button>
            {pendingSession && !uploading && (
              <button
                type="button"
                className="btn btn-secondary"
                onClick={handleCheckPendingUpload}
              >
                Check Upload Status
              </button>
            )}
            <button type="submit" className="btn btn-primary" disabled={uploading}>
              {uploading ? 'Publishing...' : 'Publish Video'}
            </button>
          </div>
        </section>
      </form>
    </main>
  );
}

// ---------- Page 4: Profile Page ----------

function ProfilePage({
  profile,
  authUser,
  loadingProfile,
  onUpdateProfile,
  onUploadAvatar,
  onDeleteAvatar,
  onDeleteProfile,
  onDeleteVideo,
  onToggleSubscribe,
  onOpenVideo,
  onNavigateUpload,
  onNavigateHome,
}) {
  const [activeTab, setActiveTab] = useState('videos'); // 'videos' | 'saved' | 'liked' | 'subscriptions'
  const [editing, setEditing] = useState(false);
  const [editName, setEditName] = useState(profile.displayName || 'Your Channel');
  const [editHandle, setEditHandle] = useState(profile.handle || '@yourchannel');
  const [editBio, setEditBio] = useState(profile.bio || '');
  const [editColor, setEditColor] = useState(profile.avatarColor || AVATAR_PRESETS[0]);
  const [savingProfile, setSavingProfile] = useState(false);
  const [uploadingAvatar, setUploadingAvatar] = useState(false);
  const [confirmReset, setConfirmReset] = useState(false);
  const [resetting, setResetting] = useState(false);
  const [confirmDeleteId, setConfirmDeleteId] = useState(null);
  const [deletingId, setDeletingId] = useState(null);

  const profileAvatarSrc = resolveMediaUrl(profile.avatarUrl || authUser?.avatarUrl);

  const handleAvatarFileSelect = async (e) => {
    const file = e.target.files?.[0];
    e.target.value = '';
    if (!file || uploadingAvatar) return;
    setUploadingAvatar(true);
    try {
      await onUploadAvatar(file);
    } finally {
      setUploadingAvatar(false);
    }
  };

  const handleRemoveAvatarClick = async () => {
    if (uploadingAvatar) return;
    setUploadingAvatar(true);
    try {
      await onDeleteAvatar();
    } finally {
      setUploadingAvatar(false);
    }
  };

  const openEditor = () => {
    setEditName(profile.displayName || 'Your Channel');
    setEditHandle(profile.handle || '@yourchannel');
    setEditBio(profile.bio || '');
    setEditColor(profile.avatarColor || AVATAR_PRESETS[0]);
    setEditing(true);
  };

  const handleSaveProfile = async (e) => {
    e.preventDefault();
    if (!editName.trim() || savingProfile) return;
    setSavingProfile(true);
    try {
      const ok = await onUpdateProfile({
        displayName: editName.trim(),
        handle: editHandle.trim(),
        bio: editBio.trim(),
        avatarColor: editColor,
      });
      if (ok) setEditing(false);
    } finally {
      setSavingProfile(false);
    }
  };

  const handleConfirmDeleteProfile = async (deleteVideos) => {
    if (resetting) return;
    setResetting(true);
    try {
      await onDeleteProfile(deleteVideos);
      setConfirmReset(false);
      setEditing(false);
    } finally {
      setResetting(false);
    }
  };

  const myVideos = profile.videos || [];
  const savedVideos = profile.savedVideos || [];
  const likedVideos = profile.likedVideos || [];
  const subscriptions = profile.subscriptions || [];

  const renderVideoList = (items, allowDelete) => {
    if (loadingProfile && items.length === 0) {
      return <div className="empty-state"><p>Loading profile data...</p></div>;
    }
    if (items.length === 0) {
      return (
        <div className="empty-state">
          <Icon.Film />
          <h3>Nothing here yet</h3>
          <p>
            {allowDelete
              ? 'Upload your first video to populate your channel.'
              : 'Videos you interact with will appear here.'}
          </p>
          <div className="empty-actions">
            <button type="button" className="btn btn-secondary" onClick={onNavigateHome}>
              Browse Videos
            </button>
            {allowDelete && (
              <button type="button" className="btn btn-primary" onClick={onNavigateUpload}>
                Upload Video
              </button>
            )}
          </div>
        </div>
      );
    }

    return (
      <div className="profile-video-list">
        {items.map((item) => (
          <div key={item.id} className="profile-video-row">
            <button
              type="button"
              className="profile-video-thumb"
              onClick={() => onOpenVideo(item.id)}
              aria-label={`Watch ${item.title}`}
            >
              <ThumbnailArtwork video={item} />
              <span className="duration-badge">{item.duration}</span>
            </button>

            <div className="profile-video-info">
              <button
                type="button"
                className="title-link profile-video-title"
                onClick={() => onOpenVideo(item.id)}
              >
                {item.title}
              </button>
              <p className="video-card-channel">
                {item.channel} • {item.category} • {item.visibility}
              </p>
              <p className="video-card-stats">
                {formatCompactNumber(item.views)} views •{' '}
                {formatCompactNumber(item.likes)} likes •{' '}
                {(item.comments || []).length} comments
              </p>
            </div>

            <div className="profile-video-actions">
              <button
                type="button"
                className="btn btn-secondary"
                onClick={() => onOpenVideo(item.id)}
              >
                Watch
              </button>
              {allowDelete && (
                confirmDeleteId === item.id ? (
                  <div className="delete-confirm-group">
                    <button
                      type="button"
                      className="btn btn-danger"
                      disabled={deletingId === item.id}
                      onClick={async () => {
                        setDeletingId(item.id);
                        await onDeleteVideo(item.id);
                        setDeletingId(null);
                        setConfirmDeleteId(null);
                      }}
                    >
                      {deletingId === item.id ? 'Deleting...' : 'Confirm'}
                    </button>
                    <button
                      type="button"
                      className="btn btn-secondary"
                      disabled={deletingId === item.id}
                      onClick={() => setConfirmDeleteId(null)}
                    >
                      Cancel
                    </button>
                  </div>
                ) : (
                  <button
                    type="button"
                    className="btn btn-secondary btn-danger-outline"
                    onClick={() => setConfirmDeleteId(item.id)}
                  >
                    <Icon.Trash />
                    <span>Delete</span>
                  </button>
                )
              )}
            </div>
          </div>
        ))}
      </div>
    );
  };

  return (
    <main className="page-container">
      <section className="profile-banner">
        <div className="profile-identity">
          <div className="profile-avatar-block">
            <div
              className="profile-avatar-xl"
              style={profileAvatarSrc ? undefined : { background: profile.avatarColor || AVATAR_PRESETS[0] }}
            >
              <AvatarArtwork
                src={profileAvatarSrc}
                letter={profile.avatarLetter || profile.displayName}
                alt={profile.displayName}
              />
            </div>
            <label className="avatar-upload-pill file-trigger" title="Upload profile picture">
              <Icon.Camera />
              <span>{uploadingAvatar ? 'Uploading...' : 'Change Photo'}</span>
              <input
                type="file"
                accept="image/jpeg,image/png,image/webp,image/gif,image/*"
                hidden
                disabled={uploadingAvatar}
                onChange={handleAvatarFileSelect}
              />
            </label>
          </div>
          <div className="profile-summary">
            <h1>{profile.displayName}</h1>
            <div className="profile-handle-row">
              <span>{profile.handle}</span>
              <span>•</span>
              <span>{formatCompactNumber(profile.subscribers)} subscribers</span>
              <span>•</span>
              <span>{profile.videoCount} videos</span>
              <span>•</span>
              <span>{formatCompactNumber(profile.totalViews)} views</span>
            </div>
            {profile.bio && <p className="profile-bio">{profile.bio}</p>}
          </div>
        </div>

        <div className="profile-header-actions">
          <button type="button" className="btn btn-secondary" onClick={openEditor}>
            Edit Profile
          </button>
          <button type="button" className="btn btn-primary" onClick={onNavigateUpload}>
            <Icon.Upload />
            <span>Upload Video</span>
          </button>
          <button
            type="button"
            className="btn btn-secondary btn-danger-outline"
            onClick={() => setConfirmReset((prev) => !prev)}
          >
            <Icon.Trash />
            <span>Delete Profile</span>
          </button>
        </div>
      </section>

      {confirmReset && (
        <section className="profile-panel profile-danger-panel">
          <div>
            <h3>Reset or Delete Profile Data</h3>
            <p>
              Resetting removes your profile details, votes, and subscriptions from PostgreSQL.
              You can also delete all videos you uploaded.
            </p>
          </div>
          <div className="form-actions">
            <button
              type="button"
              className="btn btn-secondary"
              disabled={resetting}
              onClick={() => setConfirmReset(false)}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn btn-secondary btn-danger-outline"
              disabled={resetting}
              onClick={() => handleConfirmDeleteProfile(false)}
            >
              {resetting ? 'Resetting...' : 'Reset Profile Only'}
            </button>
            <button
              type="button"
              className="btn btn-danger"
              disabled={resetting}
              onClick={() => handleConfirmDeleteProfile(true)}
            >
              {resetting ? 'Deleting...' : 'Delete Profile & My Videos'}
            </button>
          </div>
        </section>
      )}

      {editing && (
        <form className="profile-panel" onSubmit={handleSaveProfile}>
          <h3>Edit Profile</h3>
          <div className="field-row">
            <div className="field-group">
              <label htmlFor="profile-name">Channel / Display Name</label>
              <input
                id="profile-name"
                type="text"
                className="input-field"
                value={editName}
                onChange={(e) => setEditName(e.target.value)}
                maxLength={60}
                required
              />
            </div>
            <div className="field-group">
              <label htmlFor="profile-handle">Handle</label>
              <input
                id="profile-handle"
                type="text"
                className="input-field"
                value={editHandle}
                onChange={(e) => setEditHandle(e.target.value)}
                maxLength={40}
              />
            </div>
          </div>

          <div className="field-group">
            <label htmlFor="profile-bio">Bio</label>
            <textarea
              id="profile-bio"
              rows={2}
              className="input-field"
              placeholder="Tell viewers about your channel..."
              value={editBio}
              onChange={(e) => setEditBio(e.target.value)}
              maxLength={300}
            />
          </div>

          <div className="field-group">
            <label>Profile Picture (stored in PostgreSQL)</label>
            <div className="avatar-edit-row">
              <label className="btn btn-secondary file-trigger">
                <Icon.Camera />
                <span>{uploadingAvatar ? 'Uploading...' : 'Upload New Photo'}</span>
                <input
                  type="file"
                  accept="image/jpeg,image/png,image/webp,image/gif,image/*"
                  hidden
                  disabled={uploadingAvatar}
                  onChange={handleAvatarFileSelect}
                />
              </label>
              {profileAvatarSrc && (
                <button
                  type="button"
                  className="btn btn-secondary btn-danger-outline"
                  disabled={uploadingAvatar}
                  onClick={handleRemoveAvatarClick}
                >
                  Remove Photo
                </button>
              )}
            </div>
          </div>

          <div className="field-group">
            <label>Fallback Avatar Color</label>
            <div className="avatar-swatches">
              {AVATAR_PRESETS.map((gradient) => (
                <button
                  key={gradient}
                  type="button"
                  className={`avatar-swatch ${editColor === gradient ? 'avatar-swatch-active' : ''}`}
                  style={{ background: gradient }}
                  onClick={() => setEditColor(gradient)}
                  aria-label="Select avatar gradient"
                />
              ))}
            </div>
          </div>

          <div className="form-actions">
            <button
              type="button"
              className="btn btn-secondary"
              disabled={savingProfile}
              onClick={() => setEditing(false)}
            >
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={savingProfile}>
              {savingProfile ? 'Saving...' : 'Save Changes'}
            </button>
          </div>
        </form>
      )}

      <div className="profile-tabs" role="tablist">
        <button
          type="button"
          className={`chip ${activeTab === 'videos' ? 'chip-active' : ''}`}
          onClick={() => setActiveTab('videos')}
        >
          My Videos ({myVideos.length})
        </button>
        <button
          type="button"
          className={`chip ${activeTab === 'saved' ? 'chip-active' : ''}`}
          onClick={() => setActiveTab('saved')}
        >
          Saved ({savedVideos.length})
        </button>
        <button
          type="button"
          className={`chip ${activeTab === 'liked' ? 'chip-active' : ''}`}
          onClick={() => setActiveTab('liked')}
        >
          Liked ({likedVideos.length})
        </button>
        <button
          type="button"
          className={`chip ${activeTab === 'subscriptions' ? 'chip-active' : ''}`}
          onClick={() => setActiveTab('subscriptions')}
        >
          Subscriptions ({subscriptions.length})
        </button>
      </div>

      {activeTab === 'videos' && renderVideoList(myVideos, true)}
      {activeTab === 'saved' && renderVideoList(savedVideos, false)}
      {activeTab === 'liked' && renderVideoList(likedVideos, false)}
      {activeTab === 'subscriptions' && (
        subscriptions.length === 0 ? (
          <div className="empty-state">
            <h3>No channel subscriptions yet</h3>
            <p>Subscribe to channels on the Watch page to see them here.</p>
          </div>
        ) : (
          <div className="subscription-grid">
            {subscriptions.map((sub) => (
              <div key={sub.channel} className="subscription-card">
                <div className="channel-avatar channel-avatar-lg">
                  {sub.channel.slice(0, 1).toUpperCase()}
                </div>
                <div className="subscription-meta">
                  <strong>{sub.channel}</strong>
                  <span>{formatCompactNumber(sub.subscribers)} subscribers</span>
                </div>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => onToggleSubscribe(sub.channel)}
                >
                  Unsubscribe
                </button>
              </div>
            ))}
          </div>
        )
      )}
    </main>
  );
}

// ---------- Auth Modal (Sign In / Register) ----------

function AuthModal({ initialMode, promptMessage, onClose, onSuccess }) {
  const [mode, setMode] = useState(initialMode || 'login');
  const [username, setUsername] = useState('');
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    const onKeyDown = (e) => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [onClose]);

  const switchMode = (nextMode) => {
    setMode(nextMode);
    setError('');
  };

  const handleSubmit = async (e) => {
    e.preventDefault();
    const cleanUser = username.trim();
    const cleanEmail = email.trim();
    if (!cleanUser) {
      setError('Username is required.');
      return;
    }
    if (mode === 'register' && !cleanEmail) {
      setError('Email is required to create an account.');
      return;
    }
    if (password.length < 6) {
      setError('Password must be at least 6 characters.');
      return;
    }
    if (!HAS_BACKEND) {
      setError('Backend API is not configured.');
      return;
    }

    setSubmitting(true);
    setError('');
    try {
      const endpoint = mode === 'register' ? '/auth/register' : '/auth/login';
      const body =
        mode === 'register'
          ? { username: cleanUser, email: cleanEmail, password }
          : { username: cleanUser, password };

      const res = await fetch(`${API_BASE_URL}${endpoint}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });

      if (!res.ok) {
        const msg = await readErrorDetail(
          res,
          mode === 'register'
            ? `Registration failed (${res.status})`
            : `Sign in failed (${res.status})`
        );
        setError(msg);
        return;
      }

      const data = await res.json();
      onSuccess(data);
    } catch (err) {
      console.error('Auth request failed:', err);
      setError('Could not reach the authentication server.');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      className="auth-modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-labelledby="auth-modal-title"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="auth-modal">
        <div className="auth-modal-header">
          <div>
            <h2 id="auth-modal-title">
              {mode === 'login' ? 'Sign in to StreamFlow' : 'Create your account'}
            </h2>
            <p className="auth-modal-subtitle">
              {promptMessage || 'Sign in as the site owner or register a new creator account.'}
            </p>
          </div>
          <button
            type="button"
            className="auth-close-btn"
            onClick={onClose}
            aria-label="Close sign in dialog"
          >
            ✕
          </button>
        </div>

        <div className="auth-tabs" role="tablist">
          <button
            type="button"
            className={`chip ${mode === 'login' ? 'chip-active' : ''}`}
            onClick={() => switchMode('login')}
          >
            Sign In
          </button>
          <button
            type="button"
            className={`chip ${mode === 'register' ? 'chip-active' : ''}`}
            onClick={() => switchMode('register')}
          >
            Create Account
          </button>
        </div>

        <form className="auth-form" onSubmit={handleSubmit}>
          <div className="field-group">
            <label htmlFor="auth-username">Username</label>
            <input
              id="auth-username"
              type="text"
              className="input-field"
              placeholder={mode === 'login' ? 'owner or your username' : 'e.g. alice'}
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              autoComplete="username"
              autoFocus
            />
          </div>

          {mode === 'register' && (
            <div className="field-group">
              <label htmlFor="auth-email">Email</label>
              <input
                id="auth-email"
                type="email"
                className="input-field"
                placeholder="alice@example.com"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                autoComplete="email"
              />
            </div>
          )}

          <div className="field-group">
            <label htmlFor="auth-password">Password</label>
            <input
              id="auth-password"
              type="password"
              className="input-field"
              placeholder="At least 6 characters"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              autoComplete={mode === 'login' ? 'current-password' : 'new-password'}
            />
          </div>

          {error && <div className="form-error">{error}</div>}

          <div className="form-actions">
            <button type="button" className="btn btn-secondary" onClick={onClose}>
              Cancel
            </button>
            <button type="submit" className="btn btn-primary" disabled={submitting}>
              {submitting
                ? mode === 'login'
                  ? 'Signing in...'
                  : 'Creating account...'
                : mode === 'login'
                  ? 'Sign In'
                  : 'Create Account'}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

// ---------- Root App ----------

export default function App() {
  const [videos, setVideos] = useState([]);
  const [loadingVideos, setLoadingVideos] = useState(() => HAS_BACKEND);
  const [route, setRoute] = useState(() => parseHashRoute(window.location.hash));
  const [searchQuery, setSearchQuery] = useState('');
  const [selectedCategory, setSelectedCategory] = useState('All');
  const [sortBy, setSortBy] = useState('newest');
  const [votes, setVotes] = useState({});
  const [subscribed, setSubscribed] = useState([]);
  const [savedIds, setSavedIds] = useState([]);
  const [profile, setProfile] = useState(DEFAULT_PROFILE);
  const [loadingProfile, setLoadingProfile] = useState(false);
  const [theme, setTheme] = useState(() => getStoredTheme());
  const [authState, setAuthState] = useState(() => loadAuthSessionsState());
  const authToken = authState.activeToken;
  const authUser = authState.activeUser;
  const authSessions = authState.sessions;
  const [authModal, setAuthModal] = useState({
    open: false,
    mode: 'login',
    message: '',
    key: 0,
  });
  const [toast, setToast] = useState('');
  const toastTimerRef = useRef(null);
  const [clientId] = useState(() => getClientId());
  const freshWatchVideoRef = useRef(new Map());
  const watchFetchCacheRef = useRef(null);
  const pendingVotesRef = useRef(new Set());
  const pendingSubsRef = useRef(new Set());

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme);
    setStoredTheme(theme);
  }, [theme]);

  const handleToggleTheme = () => {
    setTheme((prev) => (prev === 'light' ? 'dark' : 'light'));
  };

  const openAuthModal = (mode = 'login', message = '') => {
    setAuthModal((prev) => ({ open: true, mode, message, key: prev.key + 1 }));
  };

  const closeAuthModal = () => {
    setAuthModal((prev) => ({ ...prev, open: false }));
  };

  const clearAuthSession = (message = '') => {
    setAuthState((prev) => {
      const remaining = removeAuthSession(prev.sessions, prev.activeUser?.id, prev.activeToken);
      const nextActive = remaining[0] || null;
      const nextToken = nextActive?.token || '';
      const nextUser = nextActive?.user || null;
      persistAuthSessionsState(remaining, nextToken, nextUser);
      return { sessions: remaining, activeToken: nextToken, activeUser: nextUser };
    });
    setVotes({});
    setSubscribed([]);
    setSavedIds([]);
    setProfile(DEFAULT_PROFILE);
    if (message) showToast(message);
  };

  const handleAuthSuccess = (tokenPayload) => {
    const token = tokenPayload?.access_token || '';
    const user = tokenPayload?.user || null;
    setAuthState((prev) => {
      const nextSessions = upsertAuthSession(prev.sessions, user, token);
      persistAuthSessionsState(nextSessions, token, user);
      return { sessions: nextSessions, activeToken: token, activeUser: user };
    });
    setVotes({});
    setSubscribed([]);
    setSavedIds([]);
    setProfile(DEFAULT_PROFILE);
    closeAuthModal();
    if (user) {
      showToast(`Signed in as ${user.username} (${user.role})`);
    } else {
      showToast('Signed in');
    }
  };

  const handleSwitchAccount = (targetUserId) => {
    const target = authState.sessions.find((s) => s.user?.id === targetUserId);
    if (!target || target.token === authToken) return;
    persistAuthSessionsState(authState.sessions, target.token, target.user || null);
    setAuthState((prev) => ({
      ...prev,
      activeToken: target.token,
      activeUser: target.user || null,
    }));
    setVotes({});
    setSubscribed([]);
    setSavedIds([]);
    setProfile(DEFAULT_PROFILE);
    showToast(`Switched to ${target.user?.username || 'account'}`);
  };

  const handleSignOutAccount = (targetUserId) => {
    const isRemovingActive = authUser?.id === targetUserId;
    const remaining = removeAuthSession(authState.sessions, targetUserId);
    const nextActive = isRemovingActive
      ? remaining[0] || null
      : authState.sessions.find((s) => s.token === authToken) || remaining[0] || null;
    const nextToken = nextActive?.token || '';
    const nextUser = nextActive?.user || null;
    persistAuthSessionsState(remaining, nextToken, nextUser);
    setAuthState({ sessions: remaining, activeToken: nextToken, activeUser: nextUser });

    if (isRemovingActive) {
      setVotes({});
      setSubscribed([]);
      setSavedIds([]);
      setProfile(DEFAULT_PROFILE);
      if (!nextToken && (route.page === 'upload' || route.page === 'profile')) {
        navigate({ page: 'home', videoId: null });
      }
      showToast(nextUser ? `Signed out. Active account: ${nextUser.username}` : 'Signed out');
    } else {
      showToast('Removed saved account');
    }
  };

  const handleSignOut = () => {
    const targetId = authUser?.id || '';
    if (targetId) {
      handleSignOutAccount(targetId);
    } else {
      clearAuthSession('Signed out');
      if (route.page === 'upload' || route.page === 'profile') {
        navigate({ page: 'home', videoId: null });
      }
    }
  };

  const handleUploadAvatar = async (file) => {
    if (!requireAuth('Sign in to change your profile picture.')) return false;
    if (!HAS_BACKEND) {
      const localUrl = URL.createObjectURL(file);
      setProfile((prev) => ({ ...prev, avatarUrl: localUrl }));
      showToast('Profile picture updated locally');
      return true;
    }

    try {
      const formData = new FormData();
      formData.append('file', file, file.name || 'avatar.jpg');
      const res = await fetch(`${API_BASE_URL}/api/auth/me/avatar`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${authToken}` },
        body: formData,
      });
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Avatar upload failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const updatedUser = await res.json();
      setAuthState((prev) => {
        const nextSessions = upsertAuthSession(prev.sessions, updatedUser, authToken);
        persistAuthSessionsState(nextSessions, authToken, updatedUser);
        return { ...prev, sessions: nextSessions, activeUser: updatedUser };
      });
      setProfile((prev) => ({ ...prev, avatarUrl: updatedUser.avatarUrl || '' }));
      showToast('Profile picture updated');
      return true;
    } catch (err) {
      console.error('Avatar upload failed:', err);
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to update your profile picture.');
      } else {
        showToast(err?.message || 'Could not upload profile picture');
      }
      return false;
    }
  };

  const handleDeleteAvatar = async () => {
    if (!requireAuth('Sign in to remove your profile picture.')) return false;
    if (!HAS_BACKEND) {
      setProfile((prev) => ({ ...prev, avatarUrl: null }));
      showToast('Profile picture removed');
      return true;
    }

    try {
      const res = await fetch(`${API_BASE_URL}/api/auth/me/avatar`, {
        method: 'DELETE',
        headers: { Authorization: `Bearer ${authToken}` },
      });
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Remove avatar failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const updatedUser = await res.json();
      setAuthState((prev) => {
        const nextSessions = upsertAuthSession(prev.sessions, updatedUser, authToken);
        persistAuthSessionsState(nextSessions, authToken, updatedUser);
        return { ...prev, sessions: nextSessions, activeUser: updatedUser };
      });
      setProfile((prev) => ({ ...prev, avatarUrl: null }));
      showToast('Profile picture removed');
      return true;
    } catch (err) {
      console.error('Avatar delete failed:', err);
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to update your profile picture.');
      } else {
        showToast(err?.message || 'Could not remove profile picture');
      }
      return false;
    }
  };

  const requireAuth = (reason = 'Sign in to continue.') => {
    if (!HAS_BACKEND) return true;
    if (authToken) return true;
    openAuthModal('login', reason);
    return false;
  };

  const handleApiUnauthorized = (message = 'Session expired. Please sign in again.') => {
    clearAuthSession('');
    openAuthModal('login', message);
  };

  const refreshProfile = async (tokenOverride = authToken) => {
    if (!HAS_BACKEND || !tokenOverride) return null;
    setLoadingProfile(true);
    try {
      const res = await fetch(`${API_BASE_URL}/api/profile`, {
        headers: {
          Authorization: `Bearer ${tokenOverride}`,
          'X-Client-Id': clientId,
        },
      });
      if (res.status === 401) {
        clearAuthSession('');
        return null;
      }
      if (!res.ok) throw new Error(`Failed to fetch profile (${res.status})`);
      const data = await res.json();
      setProfile(data);
      if (Array.isArray(data.savedVideoIds)) {
        setSavedIds(data.savedVideoIds);
      }
      return data;
    } catch (err) {
      console.error('Fetch profile failed:', err);
      return null;
    } finally {
      setLoadingProfile(false);
    }
  };

  useEffect(() => {
    if (!HAS_BACKEND) return;
    let cancelled = false;

    fetch(`${API_BASE_URL}/api/videos`)
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (cancelled || !data) return;
        const list = Array.isArray(data) ? data : data.videos || data.items || [];
        setVideos(list.map((v) => freshWatchVideoRef.current.get(v.id) || v));
      })
      .catch((err) => console.error('Fetch videos failed:', err))
      .finally(() => {
        if (!cancelled) setLoadingVideos(false);
      });

    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (!HAS_BACKEND || !authToken) return undefined;
    let cancelled = false;
    const headers = {
      Authorization: `Bearer ${authToken}`,
      'X-Client-Id': clientId,
    };

    fetch(`${API_BASE_URL}/auth/me`, {
      headers: { Authorization: `Bearer ${authToken}` },
    })
      .then(async (res) => {
        if (cancelled) return;
        if (res.status === 401) {
          setAuthState((prev) => {
            const remaining = removeAuthSession(prev.sessions, '', authToken);
            const nextActive = remaining[0] || null;
            const nextToken = nextActive?.token || '';
            const nextUser = nextActive?.user || null;
            persistAuthSessionsState(remaining, nextToken, nextUser);
            return { sessions: remaining, activeToken: nextToken, activeUser: nextUser };
          });
          return;
        }
        if (res.ok) {
          const userData = await res.json();
          if (!cancelled) {
            setAuthState((prev) => {
              if (prev.activeToken !== authToken) return prev;
              const nextSessions = upsertAuthSession(prev.sessions, userData, authToken);
              persistAuthSessionsState(nextSessions, authToken, userData);
              return { ...prev, sessions: nextSessions, activeUser: userData };
            });
          }
        }
      })
      .catch((err) => console.error('Fetch current user failed:', err));

    fetch(`${API_BASE_URL}/api/engagement`, { headers })
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (cancelled || !data) return;
        if (data.votes && typeof data.votes === 'object') {
          setVotes(data.votes);
        }
        if (Array.isArray(data.subscriptions)) {
          setSubscribed(data.subscriptions);
        }
      })
      .catch((err) => console.error('Fetch engagement failed:', err));

    fetch(`${API_BASE_URL}/api/profile`, { headers })
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (cancelled || !data) return;
        setProfile(data);
        if (Array.isArray(data.savedVideoIds)) {
          setSavedIds(data.savedVideoIds);
        }
      })
      .catch((err) => console.error('Fetch profile failed:', err));

    return () => {
      cancelled = true;
    };
  }, [authToken, clientId]);

  useEffect(() => {
    if (!HAS_BACKEND || route.page !== 'watch' || !route.videoId) return;
    let cancelled = false;
    const targetId = route.videoId;
    const now = Date.now();

    let watchPromise;
    if (
      watchFetchCacheRef.current &&
      watchFetchCacheRef.current.videoId === targetId &&
      now - watchFetchCacheRef.current.timestamp < 1000
    ) {
      watchPromise = watchFetchCacheRef.current.promise;
    } else {
      watchPromise = fetch(
        `${API_BASE_URL}/api/videos/${encodeURIComponent(targetId)}`
      ).then((res) => {
        if (!res.ok) throw new Error(`Failed to fetch video (${res.status})`);
        return res.json();
      });
      watchFetchCacheRef.current = {
        videoId: targetId,
        timestamp: now,
        promise: watchPromise,
      };
    }

    watchPromise
      .then((detail) => {
        if (cancelled || !detail || !detail.id) return;
        const { upNext, ...cleanVideo } = detail;
        freshWatchVideoRef.current.set(cleanVideo.id, cleanVideo);
        setVideos((prev) => {
          const exists = prev.some((v) => v.id === cleanVideo.id);
          const next = exists
            ? prev.map((v) => (v.id === cleanVideo.id ? cleanVideo : v))
            : [cleanVideo, ...prev];
          if (Array.isArray(upNext) && upNext.length > 0) {
            const seen = new Set(next.map((v) => v.id));
            const additions = upNext.filter((u) => !seen.has(u.id));
            return additions.length > 0 ? [...next, ...additions] : next;
          }
          return next;
        });
      })
      .catch((err) => console.error('Fetch watch video failed:', err));

    return () => {
      cancelled = true;
    };
  }, [route.page, route.videoId]);
  useEffect(() => {
    const onHashChange = () => setRoute(parseHashRoute(window.location.hash));
    window.addEventListener('hashchange', onHashChange);
    return () => {
      window.removeEventListener('hashchange', onHashChange);
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    };
  }, []);

  const showToast = (msg) => {
    if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    setToast(msg);
    toastTimerRef.current = setTimeout(() => setToast(''), 2600);
  };

  const navigate = (nextRoute) => {
    const targetHash =
      nextRoute.page === 'upload'
        ? '#/upload'
        : nextRoute.page === 'profile'
          ? '#/profile'
          : nextRoute.page === 'watch'
            ? `#/watch/${encodeURIComponent(nextRoute.videoId)}`
            : '#/';

    if (window.location.hash !== targetHash) {
      window.location.hash = targetHash;
    }
    setRoute(nextRoute);
    if (nextRoute.page === 'profile') {
      refreshProfile();
    }
    window.scrollTo({ top: 0, behavior: 'smooth' });
  };

  const openVideo = (videoId) => {
    watchFetchCacheRef.current = null;
    if (!HAS_BACKEND) {
      setVideos((prev) =>
        prev.map((v) => (v.id === videoId ? { ...v, views: v.views + 1 } : v))
      );
    }
    navigate({ page: 'watch', videoId });
  };

  const handleVote = async (videoId, type) => {
    if (!requireAuth('Sign in to like or dislike videos.')) return;
    if (pendingVotesRef.current.has(videoId)) return;

    const prevVote = votes[videoId] || null;
    let action;
    let nextVote;
    if (type === 'like') {
      if (prevVote === 'like') {
        action = 'unlike';
        nextVote = null;
      } else {
        action = 'like';
        nextVote = 'like';
      }
    } else if (prevVote === 'dislike') {
      action = 'undislike';
      nextVote = null;
    } else {
      action = 'dislike';
      nextVote = 'dislike';
    }

    const prevLikes = videos.find((v) => v.id === videoId)?.likes ?? 0;
    const likeDelta = (nextVote === 'like' ? 1 : 0) - (prevVote === 'like' ? 1 : 0);

    setVotes((prev) => ({ ...prev, [videoId]: nextVote }));
    if (likeDelta !== 0) {
      setVideos((prev) =>
        prev.map((v) =>
          v.id === videoId ? { ...v, likes: Math.max(0, v.likes + likeDelta) } : v
        )
      );
    }

    if (!HAS_BACKEND) return;
    pendingVotesRef.current.add(videoId);
    try {
      const res = await fetch(
        `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}/vote`,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${authToken}`,
            'X-Client-Id': clientId,
          },
          body: JSON.stringify({ action }),
        }
      );
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Vote failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const data = await res.json();
      setVideos((prev) =>
        prev.map((v) => {
          if (v.id !== videoId) return v;
          const updated = { ...v, likes: data.likes };
          if (freshWatchVideoRef.current.has(videoId)) {
            freshWatchVideoRef.current.set(videoId, updated);
          }
          return updated;
        })
      );
      if ('userVote' in data) {
        setVotes((prev) => ({ ...prev, [videoId]: data.userVote }));
      }
      refreshProfile();
    } catch (err) {
      console.error('Vote update failed:', err);
      setVotes((prev) => ({ ...prev, [videoId]: prevVote }));
      setVideos((prev) =>
        prev.map((v) => (v.id === videoId ? { ...v, likes: prevLikes } : v))
      );
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to save your reaction.');
      } else {
        showToast(err?.message || 'Could not save reaction');
      }
    } finally {
      pendingVotesRef.current.delete(videoId);
    }
  };

  const handleToggleSubscribe = async (channel) => {
    if (!requireAuth('Sign in to subscribe to channels.')) return;
    if (pendingSubsRef.current.has(channel)) return;

    const currentlySubscribed = subscribed.includes(channel);
    const action = currentlySubscribed ? 'unsubscribe' : 'subscribe';
    const prevSubscribed = subscribed;
    const prevSubsByVideo = new Map(
      videos.filter((v) => v.channel === channel).map((v) => [v.id, v.subscribers])
    );

    setSubscribed((prev) =>
      currentlySubscribed ? prev.filter((c) => c !== channel) : [...prev, channel]
    );
    setVideos((prev) =>
      prev.map((v) =>
        v.channel === channel
          ? {
              ...v,
              subscribers: Math.max(0, v.subscribers + (currentlySubscribed ? -1 : 1)),
            }
          : v
      )
    );

    if (!HAS_BACKEND) return;
    pendingSubsRef.current.add(channel);
    try {
      const res = await fetch(`${API_BASE_URL}/api/subscriptions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${authToken}`,
          'X-Client-Id': clientId,
        },
        body: JSON.stringify({ channel, action }),
      });
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Subscribe failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const data = await res.json();
      setSubscribed((prev) => {
        const has = prev.includes(channel);
        if (data.subscribed && !has) return [...prev, channel];
        if (!data.subscribed && has) return prev.filter((c) => c !== channel);
        return prev;
      });
      setVideos((prev) =>
        prev.map((v) => {
          if (v.channel !== channel) return v;
          const updated = { ...v, subscribers: data.subscribers };
          if (freshWatchVideoRef.current.has(v.id)) {
            freshWatchVideoRef.current.set(v.id, updated);
          }
          return updated;
        })
      );
      showToast(
        data.subscribed ? `Subscribed to ${channel}` : `Unsubscribed from ${channel}`
      );
      refreshProfile();
    } catch (err) {
      console.error('Subscribe update failed:', err);
      setSubscribed(prevSubscribed);
      setVideos((prev) =>
        prev.map((v) =>
          prevSubsByVideo.has(v.id)
            ? { ...v, subscribers: prevSubsByVideo.get(v.id) }
            : v
        )
      );
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to manage channel subscriptions.');
      } else {
        showToast(err?.message || 'Could not update subscription');
      }
    } finally {
      pendingSubsRef.current.delete(channel);
    }
  };

  const handleToggleSave = async (videoId) => {
    if (!requireAuth('Sign in to save videos to Watch Later.')) return;
    const currentlySaved = savedIds.includes(videoId);
    const nextAction = currentlySaved ? 'unsave' : 'save';

    setSavedIds((prev) =>
      currentlySaved ? prev.filter((id) => id !== videoId) : [videoId, ...prev]
    );

    if (!HAS_BACKEND) {
      showToast(currentlySaved ? 'Removed from Watch Later' : 'Saved to Watch Later');
      return;
    }

    try {
      const res = await fetch(
        `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}/save`,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${authToken}`,
            'X-Client-Id': clientId,
          },
          body: JSON.stringify({ action: nextAction }),
        }
      );
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Save failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const data = await res.json();
      setSavedIds(data.savedVideoIds || []);
      showToast(data.saved ? 'Saved to Watch Later' : 'Removed from Watch Later');
      refreshProfile();
    } catch (err) {
      console.error('Save toggle failed:', err);
      setSavedIds((prev) =>
        currentlySaved ? [videoId, ...prev] : prev.filter((id) => id !== videoId)
      );
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to save videos.');
      } else {
        showToast(err?.message || 'Could not update saved videos');
      }
    }
  };

  const handleShare = async (videoId) => {
    const url = `${window.location.origin}${window.location.pathname}#/watch/${encodeURIComponent(videoId)}`;
    try {
      await navigator.clipboard.writeText(url);
      showToast('Video link copied to clipboard');
    } catch {
      showToast('Share link ready in address bar');
    }
  };

  const handleAddComment = async (videoId, text) => {
    if (!requireAuth('Sign in to post a comment.')) return false;
    const authorName = profile?.displayName || authUser?.username || 'You';
    if (!HAS_BACKEND) {
      const newComment = {
        id: `c-${Date.now()}`,
        author: authorName,
        text,
        createdAt: 'Just now',
        likes: 0,
      };
      setVideos((prev) =>
        prev.map((v) =>
          v.id === videoId ? { ...v, comments: [newComment, ...v.comments] } : v
        )
      );
      return true;
    }

    try {
      const res = await fetch(
        `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}/comments`,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${authToken}`,
            'X-Client-Id': clientId,
          },
          body: JSON.stringify({ author: authorName, text }),
        }
      );
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Comment failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const savedComment = await res.json();
      setVideos((prev) =>
        prev.map((v) => {
          if (v.id !== videoId) return v;
          const updated = { ...v, comments: [savedComment, ...(v.comments || [])] };
          if (freshWatchVideoRef.current.has(videoId)) {
            freshWatchVideoRef.current.set(videoId, updated);
          }
          return updated;
        })
      );
      return true;
    } catch (err) {
      console.error('Add comment failed:', err);
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to post comments.');
      } else {
        showToast(err?.message || 'Could not post comment');
      }
      return false;
    }
  };

  const handleDeleteComment = async (videoId, commentId) => {
    if (!requireAuth('Sign in to delete comments.')) return false;
    if (HAS_BACKEND) {
      try {
        const res = await fetch(
          `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}/comments/${encodeURIComponent(commentId)}`,
          {
            method: 'DELETE',
            headers: {
              Authorization: `Bearer ${authToken}`,
              'X-Client-Id': clientId,
            },
          }
        );
        if (!res.ok) {
          const msg = await readErrorDetail(res, `Delete comment failed (${res.status})`);
          const err = new Error(msg);
          err.status = res.status;
          throw err;
        }
      } catch (err) {
        console.error('Delete comment failed:', err);
        if (err?.status === 401) {
          handleApiUnauthorized('Sign in to delete comments.');
        } else {
          showToast(err?.message || 'Could not delete comment');
        }
        return false;
      }
    }

    setVideos((prev) =>
      prev.map((v) => {
        if (v.id !== videoId) return v;
        const updated = {
          ...v,
          comments: (v.comments || []).filter((c) => c.id !== commentId),
        };
        if (freshWatchVideoRef.current.has(videoId)) {
          freshWatchVideoRef.current.set(videoId, updated);
        }
        return updated;
      })
    );
    showToast('Comment deleted');
    return true;
  };

  const handleDeleteVideo = async (videoId) => {
    if (!requireAuth('Sign in to delete videos.')) return false;
    if (HAS_BACKEND) {
      try {
        const res = await fetch(
          `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}`,
          {
            method: 'DELETE',
            headers: {
              Authorization: `Bearer ${authToken}`,
              'X-Client-Id': clientId,
            },
          }
        );
        if (!res.ok) {
          const msg = await readErrorDetail(res, `Delete failed (${res.status})`);
          const err = new Error(msg);
          err.status = res.status;
          throw err;
        }
      } catch (err) {
        console.error('Delete video failed:', err);
        if (err?.status === 401) {
          handleApiUnauthorized('Sign in to delete videos.');
        } else {
          showToast(err?.message || 'Could not delete video');
        }
        return false;
      }
    }

    freshWatchVideoRef.current.delete(videoId);
    setVideos((prev) => prev.filter((v) => v.id !== videoId));
    setSavedIds((prev) => prev.filter((id) => id !== videoId));
    setProfile((prev) => ({
      ...prev,
      videos: (prev.videos || []).filter((v) => v.id !== videoId),
      likedVideos: (prev.likedVideos || []).filter((v) => v.id !== videoId),
      savedVideos: (prev.savedVideos || []).filter((v) => v.id !== videoId),
      savedVideoIds: (prev.savedVideoIds || []).filter((id) => id !== videoId),
      videoCount: Math.max(0, (prev.videos || []).filter((v) => v.id !== videoId).length),
    }));
    showToast('Video deleted');
    if (route.page === 'watch' && route.videoId === videoId) {
      navigate({ page: 'home', videoId: null });
    } else {
      refreshProfile();
    }
    return true;
  };

  const handleUpdateProfile = async (updates) => {
    if (!requireAuth('Sign in to update your profile.')) return false;
    if (!HAS_BACKEND) {
      setProfile((prev) => ({
        ...prev,
        ...updates,
        avatarLetter: (updates.displayName || prev.displayName || 'Y').slice(0, 1).toUpperCase(),
      }));
      showToast('Profile updated');
      return true;
    }

    try {
      const res = await fetch(`${API_BASE_URL}/api/profile`, {
        method: 'PUT',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${authToken}`,
          'X-Client-Id': clientId,
        },
        body: JSON.stringify(updates),
      });
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Profile update failed (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const updated = await res.json();
      setProfile(updated);

      const vidsRes = await fetch(`${API_BASE_URL}/api/videos`);
      if (vidsRes.ok) {
        const listData = await vidsRes.json();
        const list = Array.isArray(listData) ? listData : listData.videos || [];
        freshWatchVideoRef.current.clear();
        setVideos(list);
      }
      showToast('Profile saved to PostgreSQL');
      return true;
    } catch (err) {
      console.error('Update profile failed:', err);
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to update your profile.');
      } else {
        showToast(err?.message || 'Could not update profile');
      }
      return false;
    }
  };

  const handleDeleteProfile = async (deleteVideos = false) => {
    if (!requireAuth('Sign in to reset or delete your profile.')) return false;
    if (HAS_BACKEND) {
      try {
        const res = await fetch(
          `${API_BASE_URL}/api/profile?delete_videos=${deleteVideos ? 'true' : 'false'}`,
          {
            method: 'DELETE',
            headers: {
              Authorization: `Bearer ${authToken}`,
              'X-Client-Id': clientId,
            },
          }
        );
        if (!res.ok) {
          const msg = await readErrorDetail(res, `Delete profile failed (${res.status})`);
          const err = new Error(msg);
          err.status = res.status;
          throw err;
        }
      } catch (err) {
        console.error('Delete profile failed:', err);
        if (err?.status === 401) {
          handleApiUnauthorized('Sign in to delete your profile.');
        } else {
          showToast(err?.message || 'Could not reset profile');
        }
        return false;
      }
    }

    setVotes({});
    setSubscribed([]);
    setSavedIds([]);
    freshWatchVideoRef.current.clear();

    if (HAS_BACKEND) {
      const [vidsRes, prof] = await Promise.all([
        fetch(`${API_BASE_URL}/api/videos`),
        refreshProfile(),
      ]);
      if (vidsRes.ok) {
        const listData = await vidsRes.json();
        const list = Array.isArray(listData) ? listData : listData.videos || [];
        setVideos(list);
      }
      if (!prof) setProfile(DEFAULT_PROFILE);
    } else {
      setProfile(DEFAULT_PROFILE);
    }

    showToast(deleteVideos ? 'Profile and uploaded videos deleted' : 'Profile data reset');
    return true;
  };

  const handleAddAudioTrack = async (videoId, audioFile, language, title = '') => {
    if (!requireAuth('Sign in to add audio tracks.')) return null;
    if (!HAS_BACKEND) {
      showToast('Backend API required for FFmpeg audio muxing');
      return null;
    }

    try {
      const formData = new FormData();
      formData.append('audio', audioFile, audioFile.name || 'track.mp3');
      formData.append('language', language || 'eng');
      formData.append('title', title || '');

      const res = await fetch(
        `${API_BASE_URL}/api/videos/${encodeURIComponent(videoId)}/audio-tracks`,
        {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${authToken}`,
            'X-Client-Id': clientId,
          },
          body: formData,
        }
      );
      if (!res.ok) {
        const msg = await readErrorDetail(res, `Failed to add audio track (${res.status})`);
        const err = new Error(msg);
        err.status = res.status;
        throw err;
      }
      const updatedVideo = await res.json();
      freshWatchVideoRef.current.set(videoId, updatedVideo);
      setVideos((prev) => prev.map((v) => (v.id === videoId ? updatedVideo : v)));
      refreshProfile();
      showToast(`Audio track (${language}) added with FFmpeg`);
      return updatedVideo;
    } catch (err) {
      console.error('Add audio track failed:', err);
      if (err?.status === 401) {
        handleApiUnauthorized('Sign in to add audio tracks.');
      } else {
        showToast(err?.message || 'Could not mux audio track');
      }
      return null;
    }
  };

  const handlePublishVideo = (newVideo) => {
    watchFetchCacheRef.current = null;
    setVideos((prev) => [newVideo, ...prev]);
    refreshProfile();
    showToast('Video published!');
    navigate({ page: 'watch', videoId: newVideo.id });
  };

  const activeVideo =
    route.page === 'watch'
      ? videos.find((v) => v.id === route.videoId) || null
      : null;

  const canDeleteVideo = Boolean(
    !HAS_BACKEND ||
      (authUser &&
        activeVideo &&
        (authUser.role === 'owner' ||
          activeVideo.ownerClientId === authUser.id ||
          (!activeVideo.ownerClientId && activeVideo.channel === profile.displayName)))
  );

  const canDeleteComment = (comment) =>
    Boolean(
      !HAS_BACKEND ||
        (authUser &&
          comment &&
          (authUser.role === 'owner' ||
            comment.ownerClientId === authUser.id ||
            (!comment.ownerClientId && comment.author === profile.displayName)))
    );

  const handleGuardedNavigateUpload = () => {
    if (!requireAuth('Sign in to upload a video.')) return;
    navigate({ page: 'upload', videoId: null });
  };

  const handleGuardedNavigateProfile = () => {
    if (!requireAuth('Sign in to view your channel profile.')) return;
    navigate({ page: 'profile', videoId: null });
  };

  return (
    <div className="app-shell">
      <style>{STYLES}</style>

      <Navbar
        currentPage={route.page}
        searchQuery={searchQuery}
        profile={profile}
        authUser={authUser}
        authSessions={authSessions}
        theme={theme}
        onToggleTheme={handleToggleTheme}
        onSearchChange={(val) => {
          setSearchQuery(val);
          if (route.page !== 'home') navigate({ page: 'home', videoId: null });
        }}
        onNavigateHome={() => navigate({ page: 'home', videoId: null })}
        onNavigateUpload={handleGuardedNavigateUpload}
        onNavigateProfile={handleGuardedNavigateProfile}
        onOpenAuth={openAuthModal}
        onSwitchAccount={handleSwitchAccount}
        onSignOutAccount={handleSignOutAccount}
        onSignOut={handleSignOut}
        onDeleteProfile={handleDeleteProfile}
      />

      {route.page === 'home' && (
        <HomePage
          videos={videos}
          loadingVideos={loadingVideos}
          searchQuery={searchQuery}
          selectedCategory={selectedCategory}
          sortBy={sortBy}
          onSelectCategory={setSelectedCategory}
          onSortChange={setSortBy}
          onClearFilters={() => {
            setSearchQuery('');
            setSelectedCategory('All');
          }}
          onOpenVideo={openVideo}
          onNavigateUpload={handleGuardedNavigateUpload}
        />
      )}

      {route.page === 'watch' && (
        <WatchPage
          video={activeVideo}
          allVideos={videos}
          userVote={activeVideo ? votes[activeVideo.id] || null : null}
          isSubscribed={activeVideo ? subscribed.includes(activeVideo.channel) : false}
          isSaved={activeVideo ? savedIds.includes(activeVideo.id) : false}
          canDeleteVideo={canDeleteVideo}
          canDeleteComment={canDeleteComment}
          onVote={handleVote}
          onToggleSubscribe={handleToggleSubscribe}
          onToggleSave={handleToggleSave}
          onShare={handleShare}
          onAddComment={handleAddComment}
          onDeleteComment={handleDeleteComment}
          onDeleteVideo={handleDeleteVideo}
          onAddAudioTrack={handleAddAudioTrack}
          onOpenVideo={openVideo}
          onNavigateHome={() => navigate({ page: 'home', videoId: null })}
          onNavigateUpload={handleGuardedNavigateUpload}
        />
      )}

      {route.page === 'upload' && (
        HAS_BACKEND && !authToken ? (
          <main className="page-container">
            <div className="empty-state">
              <Icon.Upload />
              <h2>Sign in required to upload</h2>
              <p>Sign in with your account or register to publish videos to StreamFlow.</p>
              <div className="empty-actions">
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => openAuthModal('login', 'Sign in to upload videos.')}
                >
                  Sign In
                </button>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => navigate({ page: 'home', videoId: null })}
                >
                  Back to Home
                </button>
              </div>
            </div>
          </main>
        ) : (
          <UploadPage
            channelName={profile.displayName || authUser?.username}
            clientId={clientId}
            authToken={authToken}
            onAuthRequired={(msg) => openAuthModal('login', msg)}
            onPublishVideo={handlePublishVideo}
            onCancel={() => navigate({ page: 'home', videoId: null })}
          />
        )
      )}

      {route.page === 'profile' && (
        HAS_BACKEND && !authToken ? (
          <main className="page-container">
            <div className="empty-state">
              <Icon.User />
              <h2>Sign in to view your channel</h2>
              <p>Your profile, saved videos, likes, and subscriptions require authentication.</p>
              <div className="empty-actions">
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={() => openAuthModal('login', 'Sign in to access your profile.')}
                >
                  Sign In
                </button>
                <button
                  type="button"
                  className="btn btn-secondary"
                  onClick={() => navigate({ page: 'home', videoId: null })}
                >
                  Back to Home
                </button>
              </div>
            </div>
          </main>
        ) : (
          <ProfilePage
            profile={profile}
            authUser={authUser}
            loadingProfile={loadingProfile}
            onUpdateProfile={handleUpdateProfile}
            onUploadAvatar={handleUploadAvatar}
            onDeleteAvatar={handleDeleteAvatar}
            onDeleteProfile={handleDeleteProfile}
            onDeleteVideo={handleDeleteVideo}
            onToggleSubscribe={handleToggleSubscribe}
            onOpenVideo={openVideo}
            onNavigateUpload={handleGuardedNavigateUpload}
            onNavigateHome={() => navigate({ page: 'home', videoId: null })}
          />
        )
      )}

      {authModal.open && (
        <AuthModal
          key={authModal.key}
          initialMode={authModal.mode}
          promptMessage={authModal.message}
          onClose={closeAuthModal}
          onSuccess={handleAuthSuccess}
        />
      )}

      {toast && (
        <div className="toast" role="status">
          {toast}
        </div>
      )}
    </div>
  );
}

// ---------- Embedded Styles ----------

const STYLES = `
:root {
  --bg: #0d0f14;
  --surface: #161922;
  --surface-hover: #1f2430;
  --navbar-bg: rgba(13, 15, 20, 0.9);
  --border: rgba(255, 255, 255, 0.09);
  --text: #f3f4f6;
  --text-soft: #d1d5db;
  --muted: #9ca3af;
  --accent: #ef4444;
  --accent-hover: #dc2626;
  --chip-active-text: #111827;
  --active-border: #60a5fa;
  --active-text: #93c5fd;
  --tag-bg: rgba(59, 130, 246, 0.14);
  --danger-text: #fca5a5;
  --danger-border: rgba(239, 68, 68, 0.35);
  --danger-bg-hover: rgba(239, 68, 68, 0.14);
  --track-bg: #0b0d12;
  --toast-bg: #1f2937;
  --toast-text: #fff;
  --shadow-lg: 0 16px 40px rgba(0, 0, 0, 0.55);
  --badge-bg: rgba(148, 163, 184, 0.16);
  --radius: 12px;
}

[data-theme="light"] {
  --bg: #f8fafc;
  --surface: #ffffff;
  --surface-hover: #f1f5f9;
  --navbar-bg: rgba(255, 255, 255, 0.92);
  --border: rgba(15, 23, 42, 0.12);
  --text: #0f172a;
  --text-soft: #334155;
  --muted: #64748b;
  --accent: #ef4444;
  --accent-hover: #dc2626;
  --chip-active-text: #ffffff;
  --active-border: #2563eb;
  --active-text: #1d4ed8;
  --tag-bg: rgba(37, 99, 235, 0.1);
  --danger-text: #b91c1c;
  --danger-border: rgba(220, 38, 38, 0.35);
  --danger-bg-hover: rgba(220, 38, 38, 0.08);
  --track-bg: #e2e8f0;
  --toast-bg: #0f172a;
  --toast-text: #f8fafc;
  --shadow-lg: 0 16px 40px rgba(15, 23, 42, 0.14);
  --badge-bg: rgba(15, 23, 42, 0.06);
}

* {
  box-sizing: border-box;
}

body {
  margin: 0;
  font-family: Inter, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
  background: var(--bg);
  color: var(--text);
  transition: background 0.18s ease, color 0.18s ease;
}

button,
input,
select,
textarea {
  font: inherit;
  color: inherit;
}

/* Navbar */
.navbar {
  position: sticky;
  top: 0;
  z-index: 20;
  background: var(--navbar-bg);
  backdrop-filter: blur(10px);
  border-bottom: 1px solid var(--border);
}

.navbar-inner {
  max-width: 1400px;
  margin: 0 auto;
  padding: 12px 20px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
}

.brand-btn {
  display: flex;
  align-items: center;
  gap: 10px;
  background: none;
  border: none;
  cursor: pointer;
  padding: 0;
}

.brand-badge {
  width: 34px;
  height: 34px;
  border-radius: 9px;
  background: var(--accent);
  display: grid;
  place-items: center;
  color: #fff;
}

.brand-name {
  font-size: 1.15rem;
  font-weight: 700;
  letter-spacing: -0.02em;
}

.search-form {
  flex: 1;
  max-width: 520px;
  display: flex;
  border: 1px solid var(--border);
  border-radius: 999px;
  background: var(--surface);
  overflow: hidden;
}

.search-input {
  flex: 1;
  border: none;
  background: transparent;
  padding: 9px 16px;
  outline: none;
}

.search-btn {
  border: none;
  background: var(--surface-hover);
  padding: 0 16px;
  cursor: pointer;
  display: grid;
  place-items: center;
}

.nav-actions {
  display: flex;
  align-items: center;
  gap: 12px;
}

.user-avatar,
.channel-avatar {
  width: 34px;
  height: 34px;
  border-radius: 50%;
  background: linear-gradient(135deg, #3b82f6, #8b5cf6);
  color: #fff;
  display: grid;
  place-items: center;
  font-weight: 700;
  font-size: 0.9rem;
  flex-shrink: 0;
  overflow: hidden;
  padding: 0;
}

.avatar-img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  display: block;
}

.icon-btn {
  padding: 8px 11px;
}

.channel-avatar-lg {
  width: 42px;
  height: 42px;
}

/* Shared Buttons & Inputs */
.btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 9px 16px;
  border-radius: 999px;
  border: 1px solid transparent;
  cursor: pointer;
  font-weight: 600;
  font-size: 0.9rem;
  transition: background 0.15s ease, border-color 0.15s ease;
}

.btn:disabled {
  opacity: 0.55;
  cursor: not-allowed;
}

.btn-primary {
  background: var(--accent);
  color: #fff;
}

.btn-primary:hover:not(:disabled) {
  background: var(--accent-hover);
}

.btn-secondary {
  background: var(--surface);
  border-color: var(--border);
}

.btn-secondary:hover:not(:disabled) {
  background: var(--surface-hover);
}

.btn-active {
  border-color: var(--active-border);
  color: var(--active-text);
}

.text-btn {
  background: none;
  border: none;
  color: var(--active-text);
  cursor: pointer;
  padding: 4px 0 0;
  font-weight: 600;
}

.input-field {
  width: 100%;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 10px 12px;
  outline: none;
}

.input-field:focus {
  border-color: var(--active-border);
}

.file-trigger {
  cursor: pointer;
}

/* Layout */
.page-container {
  max-width: 1400px;
  margin: 0 auto;
  padding: 20px;
}

/* Home Page */
.filter-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 22px;
}

.category-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.chip,
.mini-pill {
  border: 1px solid var(--border);
  background: var(--surface);
  padding: 7px 14px;
  border-radius: 999px;
  cursor: pointer;
  font-size: 0.85rem;
  font-weight: 500;
}

.mini-pill {
  padding: 5px 10px;
  font-size: 0.8rem;
}

.chip-active,
.mini-pill-active {
  background: var(--text);
  color: var(--chip-active-text);
  border-color: var(--text);
}

.sort-control {
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--muted);
  font-size: 0.9rem;
}

.sort-control select {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 6px 10px;
}

.video-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(280px, 1fr));
  gap: 24px 18px;
}

.video-card {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.video-thumb-wrap {
  position: relative;
  aspect-ratio: 16 / 9;
  width: 100%;
  border-radius: var(--radius);
  overflow: hidden;
  border: 1px solid var(--border);
  padding: 0;
  cursor: pointer;
  background: #000;
}

.thumb-media,
.thumb-fallback {
  width: 100%;
  height: 100%;
  object-fit: cover;
  display: block;
}

.thumb-fallback {
  display: grid;
  place-items: center;
  position: relative;
}

.thumb-fallback-category {
  position: absolute;
  top: 10px;
  left: 10px;
  background: rgba(0, 0, 0, 0.55);
  padding: 3px 8px;
  border-radius: 6px;
  font-size: 0.75rem;
  font-weight: 600;
}

.thumb-fallback-play {
  width: 46px;
  height: 46px;
  border-radius: 50%;
  background: rgba(0, 0, 0, 0.55);
  display: grid;
  place-items: center;
  color: #fff;
}

.duration-badge,
.visibility-badge {
  position: absolute;
  bottom: 8px;
  background: rgba(0, 0, 0, 0.8);
  padding: 2px 7px;
  border-radius: 5px;
  font-size: 0.75rem;
  font-weight: 600;
}

.duration-badge {
  right: 8px;
}

.visibility-badge {
  left: 8px;
  background: rgba(239, 68, 68, 0.9);
}

.video-card-body {
  display: flex;
  gap: 12px;
}

.video-card-meta {
  min-width: 0;
}

.video-card-title {
  margin: 0 0 4px;
  font-size: 0.98rem;
  line-height: 1.35;
}

.title-link {
  background: none;
  border: none;
  padding: 0;
  text-align: left;
  cursor: pointer;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

.video-card-channel,
.video-card-stats {
  margin: 0;
  color: var(--muted);
  font-size: 0.84rem;
  line-height: 1.4;
}

/* Watch Page */
.watch-layout {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 360px;
  gap: 24px;
  align-items: start;
}

.watch-layout.watch-theater {
  grid-template-columns: 1fr;
}

.player-shell {
  background: #000;
  border-radius: var(--radius);
  overflow: hidden;
  border: 1px solid var(--border);
}

.video-player {
  width: 100%;
  aspect-ratio: 16 / 9;
  display: block;
  background: #000;
}

.player-placeholder {
  position: relative;
  aspect-ratio: 16 / 9;
  overflow: hidden;
}

.placeholder-bg {
  filter: brightness(0.45) blur(2px);
}

.player-placeholder-overlay {
  position: absolute;
  inset: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  text-align: center;
  padding: 24px;
  gap: 8px;
  color: #f3f4f6;
  background: rgba(13, 15, 20, 0.55);
}

.player-placeholder-overlay h3 {
  margin: 0;
}

.player-placeholder-overlay p {
  margin: 0 0 8px;
  color: #cbd5e1;
  max-width: 460px;
}

.player-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 10px 14px;
  background: var(--surface);
  border-top: 1px solid var(--border);
}

.player-toolbar-group {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}

.toolbar-label {
  color: var(--muted);
  font-size: 0.85rem;
  margin-right: 4px;
}

.watch-title {
  margin: 16px 0 12px;
  font-size: 1.35rem;
  line-height: 1.3;
}

.watch-actions-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 14px;
  margin-bottom: 16px;
}

.channel-summary,
.engagement-buttons,
.vote-group {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}

.channel-name {
  font-weight: 700;
}

.channel-subs {
  color: var(--muted);
  font-size: 0.82rem;
}

.description-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 14px 16px;
  margin-bottom: 24px;
}

.description-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 0.86rem;
  font-weight: 600;
  margin-bottom: 8px;
}

.description-text {
  margin: 0;
  color: var(--text-soft);
  line-height: 1.5;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

.description-text.expanded {
  display: block;
}

.tag-list {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 10px;
}

.tag-pill {
  font-size: 0.8rem;
  color: var(--active-text);
  background: var(--tag-bg);
  padding: 3px 9px;
  border-radius: 999px;
}

.comments-section h2 {
  font-size: 1.1rem;
  margin: 0 0 14px;
}

.comment-form {
  display: flex;
  gap: 10px;
  margin-bottom: 20px;
}

.comment-list {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.comment-item {
  display: flex;
  gap: 12px;
}

.comment-header {
  display: flex;
  gap: 8px;
  align-items: baseline;
  margin-bottom: 4px;
}

.comment-header span {
  font-size: 0.8rem;
  color: var(--muted);
}

.comment-body p {
  margin: 0;
  color: var(--text-soft);
  line-height: 1.45;
}

.sidebar-heading {
  margin: 0 0 12px;
  font-size: 1.05rem;
}

.up-next-list {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.up-next-card {
  display: grid;
  grid-template-columns: 156px minmax(0, 1fr);
  gap: 10px;
  background: transparent;
  border: none;
  padding: 6px;
  border-radius: 10px;
  cursor: pointer;
  text-align: left;
}

.up-next-card:hover {
  background: var(--surface);
}

.up-next-thumb {
  position: relative;
  aspect-ratio: 16 / 9;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid var(--border);
}

.up-next-info h3 {
  margin: 0 0 4px;
  font-size: 0.88rem;
  line-height: 1.3;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}

.up-next-info p {
  margin: 0;
  font-size: 0.78rem;
  color: var(--muted);
}

/* Upload Page */
.upload-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 22px;
}

.upload-header h1 {
  margin: 0 0 4px;
  font-size: 1.5rem;
}

.upload-header p {
  margin: 0;
  color: var(--muted);
}

.mode-toggle {
  display: flex;
  gap: 8px;
}

.upload-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 24px;
  align-items: start;
}

.upload-media-col,
.upload-form-col {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.dropzone {
  border: 2px dashed var(--border);
  border-radius: var(--radius);
  background: var(--surface);
  padding: 32px 20px;
  text-align: center;
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
  transition: border-color 0.15s ease, background 0.15s ease;
}

.dropzone-active {
  border-color: var(--accent);
  background: rgba(239, 68, 68, 0.08);
}

.dropzone h3 {
  margin: 4px 0 0;
  font-size: 1rem;
  word-break: break-word;
}

.dropzone p {
  margin: 0 0 8px;
  color: var(--muted);
  font-size: 0.88rem;
}

.preview-box {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  overflow: hidden;
}

.preview-box-label {
  padding: 8px 12px;
  font-size: 0.82rem;
  color: var(--muted);
  border-bottom: 1px solid var(--border);
}

.preview-empty {
  aspect-ratio: 16 / 9;
  display: grid;
  place-items: center;
  color: var(--muted);
  font-size: 0.9rem;
}

.field-group {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.field-group label {
  font-size: 0.86rem;
  font-weight: 600;
  color: var(--text-soft);
}

.field-row {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}

.thumb-upload-row {
  display: flex;
  align-items: center;
  gap: 12px;
}

.thumb-mini-preview {
  width: 112px;
  aspect-ratio: 16 / 9;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid var(--border);
  background: var(--surface);
  display: grid;
  place-items: center;
  font-size: 0.78rem;
  color: var(--muted);
}

.thumb-mini-preview img {
  width: 100%;
  height: 100%;
  object-fit: cover;
}

.progress-wrap {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 12px;
}

.progress-labels {
  display: flex;
  justify-content: space-between;
  font-size: 0.85rem;
  margin-bottom: 8px;
}

.progress-track {
  height: 8px;
  background: var(--track-bg);
  border-radius: 999px;
  overflow: hidden;
}

.progress-fill {
  height: 100%;
  background: var(--accent);
  transition: width 0.12s linear;
}

.form-error {
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--danger-bg-hover);
  border: 1px solid var(--danger-border);
  color: var(--danger-text);
  font-size: 0.88rem;
}

.form-info {
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--tag-bg);
  border: 1px solid var(--active-border);
  color: var(--active-text);
  font-size: 0.86rem;
  line-height: 1.45;
}

.form-info a {
  color: inherit;
  font-weight: 600;
  text-decoration: underline;
}

.form-actions,
.empty-actions {
  display: flex;
  gap: 10px;
  justify-content: flex-end;
  flex-wrap: wrap;
}

.empty-state {
  text-align: center;
  padding: 64px 20px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 10px;
}

.empty-state h2,
.empty-state p {
  margin: 0;
}

.empty-state p {
  color: var(--muted);
}

.toast {
  position: fixed;
  bottom: 20px;
  right: 20px;
  background: var(--toast-bg);
  color: var(--toast-text);
  border: 1px solid var(--border);
  padding: 10px 16px;
  border-radius: 10px;
  box-shadow: 0 12px 30px rgba(0, 0, 0, 0.35);
  z-index: 50;
}

/* Profile Menu & Page + Delete Controls */
.profile-menu-wrap {
  position: relative;
}

.user-avatar-btn {
  border: 2px solid transparent;
  cursor: pointer;
  color: #fff;
  transition: transform 0.15s ease, border-color 0.15s ease;
}

.user-avatar-btn:hover,
.user-avatar-active {
  border-color: var(--text);
  transform: scale(1.04);
}

.profile-dropdown {
  position: absolute;
  right: 0;
  top: calc(100% + 10px);
  width: 300px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  box-shadow: var(--shadow-lg);
  z-index: 40;
  overflow: hidden;
}

.profile-dropdown-header {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 14px;
  border-bottom: 1px solid var(--border);
}

.profile-dropdown-meta {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.profile-dropdown-meta strong {
  font-size: 0.95rem;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.profile-dropdown-meta span,
.profile-dropdown-meta small {
  color: var(--muted);
  font-size: 0.8rem;
}

.profile-dropdown-actions {
  display: flex;
  flex-direction: column;
  padding: 6px;
}

.profile-menu-item {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
  background: none;
  border: none;
  border-radius: 8px;
  padding: 9px 10px;
  text-align: left;
  cursor: pointer;
  font-size: 0.88rem;
}

.profile-menu-item:hover {
  background: var(--surface-hover);
}

.profile-menu-danger {
  color: var(--danger-text);
}

.btn-danger {
  background: #dc2626;
  color: #fff;
}

.btn-danger:hover:not(:disabled) {
  background: #b91c1c;
}

.btn-danger-outline {
  color: var(--danger-text);
  border-color: var(--danger-border);
}

.btn-danger-outline:hover:not(:disabled) {
  background: var(--danger-bg-hover);
}

.delete-confirm-group {
  display: inline-flex;
  align-items: center;
  gap: 8px;
}

.comment-delete-btn {
  margin-left: auto;
  background: none;
  border: none;
  color: var(--muted);
  cursor: pointer;
  padding: 2px 6px;
  border-radius: 6px;
  display: inline-flex;
  align-items: center;
}

.comment-delete-btn:hover {
  color: var(--danger-text);
  background: var(--danger-bg-hover);
}

.comment-body {
  flex: 1;
  min-width: 0;
}

.profile-banner {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 22px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 18px;
  margin-bottom: 20px;
}

.profile-identity {
  display: flex;
  align-items: center;
  gap: 18px;
  min-width: 0;
  flex: 1;
}

.profile-avatar-block {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}

.profile-avatar-xl {
  width: 72px;
  height: 72px;
  border-radius: 50%;
  display: grid;
  place-items: center;
  font-size: 1.8rem;
  font-weight: 700;
  color: #fff;
  flex-shrink: 0;
  overflow: hidden;
  border: 2px solid var(--border);
}

.avatar-upload-pill {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 0.75rem;
  font-weight: 600;
  padding: 4px 10px;
  border-radius: 999px;
  background: var(--surface-hover);
  border: 1px solid var(--border);
  color: var(--text);
}

.avatar-upload-pill:hover {
  border-color: var(--active-border);
}

.avatar-edit-row {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  align-items: center;
}

.profile-summary h1 {
  margin: 0 0 6px;
  font-size: 1.45rem;
}

.profile-handle-row {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  color: var(--muted);
  font-size: 0.88rem;
}

.profile-bio {
  margin: 8px 0 0;
  color: var(--text-soft);
  font-size: 0.92rem;
}

.profile-header-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
}

.profile-panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 18px;
  display: flex;
  flex-direction: column;
  gap: 14px;
  margin-bottom: 20px;
}

.profile-panel h3 {
  margin: 0;
}

.profile-danger-panel {
  border-color: rgba(239, 68, 68, 0.4);
}

.profile-danger-panel p {
  margin: 6px 0 0;
  color: var(--muted);
  font-size: 0.9rem;
}

.avatar-swatches {
  display: flex;
  gap: 10px;
  flex-wrap: wrap;
}

.avatar-swatch {
  width: 32px;
  height: 32px;
  border-radius: 50%;
  border: 2px solid transparent;
  cursor: pointer;
}

.avatar-swatch-active {
  border-color: var(--text);
  transform: scale(1.1);
}

.profile-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 18px;
}

.profile-video-list {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.profile-video-row {
  display: grid;
  grid-template-columns: 180px minmax(0, 1fr) auto;
  gap: 16px;
  align-items: center;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 12px;
}

.profile-video-thumb {
  position: relative;
  aspect-ratio: 16 / 9;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid var(--border);
  padding: 0;
  background: #000;
  cursor: pointer;
}

.profile-video-info {
  min-width: 0;
}

.profile-video-title {
  font-size: 1rem;
  font-weight: 600;
  margin-bottom: 4px;
}

.profile-video-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.subscription-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
  gap: 14px;
}

.subscription-card {
  display: flex;
  align-items: center;
  gap: 12px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 14px;
}

.subscription-meta {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-width: 0;
}

.subscription-meta span {
  color: var(--muted);
  font-size: 0.82rem;
}

/* Auth Modal & Role Badges */
.auth-modal-backdrop {
  position: fixed;
  inset: 0;
  z-index: 60;
  background: rgba(5, 7, 11, 0.78);
  backdrop-filter: blur(6px);
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 20px;
}

.auth-modal {
  width: 100%;
  max-width: 440px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 22px;
  box-shadow: 0 24px 60px rgba(0, 0, 0, 0.55);
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.auth-modal-header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}

.auth-modal-header h2 {
  margin: 0;
  font-size: 1.2rem;
}

.auth-modal-subtitle {
  margin: 6px 0 0;
  color: var(--muted);
  font-size: 0.88rem;
  line-height: 1.4;
}

.auth-close-btn {
  background: transparent;
  border: 1px solid var(--border);
  border-radius: 8px;
  color: var(--muted);
  width: 32px;
  height: 32px;
  cursor: pointer;
  flex-shrink: 0;
}

.auth-close-btn:hover {
  color: var(--text);
  background: var(--surface-hover);
}

.auth-tabs {
  display: flex;
  gap: 8px;
}

.auth-form {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.profile-name-badge-row {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.role-badge {
  font-size: 0.7rem;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  padding: 2px 7px;
  border-radius: 999px;
  background: var(--badge-bg);
  color: var(--text);
  border: 1px solid var(--border);
}

.role-badge-owner {
  background: rgba(239, 68, 68, 0.18);
  color: var(--danger-text);
  border-color: rgba(239, 68, 68, 0.45);
}

.account-switcher-section {
  border-top: 1px solid var(--border);
  border-bottom: 1px solid var(--border);
  padding: 8px 6px 6px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.account-switcher-label {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 2px 8px 4px;
  font-size: 0.74rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--muted);
}

.account-switcher-list {
  display: flex;
  flex-direction: column;
  gap: 3px;
  max-height: 180px;
  overflow-y: auto;
}

.account-switcher-row {
  display: flex;
  align-items: center;
  gap: 4px;
}

.account-switch-btn {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  gap: 8px;
  background: none;
  border: 1px solid transparent;
  border-radius: 8px;
  padding: 6px 8px;
  cursor: pointer;
  text-align: left;
}

.account-switch-btn:hover {
  background: var(--surface-hover);
}

.account-switch-active {
  background: var(--surface-hover);
  border-color: var(--active-border);
}

.account-row-avatar {
  width: 26px;
  height: 26px;
  font-size: 0.78rem;
}

.account-row-info {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  flex: 1;
}

.account-row-name {
  font-size: 0.85rem;
  font-weight: 600;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.active-session-tag {
  font-size: 0.7rem;
  font-weight: 700;
  color: var(--active-text);
}

.account-remove-btn {
  background: none;
  border: none;
  color: var(--muted);
  cursor: pointer;
  padding: 6px 8px;
  border-radius: 6px;
  font-size: 0.8rem;
}

.account-remove-btn:hover {
  color: var(--danger-text);
  background: var(--danger-bg-hover);
}

.account-add-btn {
  color: var(--active-text);
}

.toolbar-select-wrap {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}

.toolbar-select {
  background: var(--surface-hover);
  border: 1px solid var(--border);
  border-radius: 999px;
  padding: 4px 10px;
  font-size: 0.8rem;
  font-weight: 500;
  color: var(--text);
  cursor: pointer;
}

.toolbar-select:focus {
  outline: none;
  border-color: var(--active-border);
}

.audio-track-panel {
  margin-top: 12px;
  padding: 14px 16px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.audio-track-panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  font-size: 0.9rem;
}

.audio-track-fields {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
}

.audio-lang-select {
  padding: 9px 12px;
  border-radius: 10px;
}

.audio-title-input {
  flex: 1;
  min-width: 180px;
}

@media (max-width: 760px) {
  .profile-video-row {
    grid-template-columns: 1fr;
  }
}

@media (max-width: 1024px) {
  .watch-layout,
  .upload-grid {
    grid-template-columns: 1fr;
  }
}

@media (max-width: 640px) {
  .navbar-inner {
    flex-wrap: wrap;
  }
  .search-form {
    order: 3;
    max-width: none;
    width: 100%;
  }
  .field-row {
    grid-template-columns: 1fr;
  }
}
`;