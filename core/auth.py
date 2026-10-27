"""
Dashboard login: one account (DASHBOARD_USERNAME / DASHBOARD_PASSWORD_HASH in
.env), sessions in the dashboard_sessions table, and a lockout after repeated
wrong passwords.

- Passwords are hashed with scrypt (core/password_hash.py, standard library
  only, so the setup script runs with a plain `python3`); only the hash is
  ever stored.
- A session is a random token in an HttpOnly cookie; the database keeps only
  its SHA-256, so a leaked database row can't be replayed as a cookie.
  Logging out deletes the row.
"""
import hashlib
import hmac
import secrets
import time
from collections import defaultdict, deque
from datetime import timedelta
from typing import Deque, Dict, Optional, Tuple

from sqlalchemy import text

from core.password_hash import hash_password, verify_password  # noqa: F401  (re-exported)
from core.time_utils import utcnow

COOKIE_NAME = "nxs_session"
SESSION_DAYS = 7
SESSION_LIFETIME = timedelta(days=SESSION_DAYS)

# Lockout: this many wrong passwords from one address, or for one username,
# within the window locks that address / username out for the window.
MAX_FAILURES = 5
FAILURE_WINDOW_SECONDS = 15 * 60


def is_configured(cfg) -> bool:
    return bool(cfg.DASHBOARD_USERNAME and cfg.DASHBOARD_PASSWORD_HASH)


def check_credentials(cfg, username: str, password: str) -> bool:
    """Constant-time on the username too, and always runs the hash, so a
    wrong username takes as long as a wrong password."""
    stored = cfg.DASHBOARD_PASSWORD_HASH or hash_password("x", b"0" * 16)
    password_ok = verify_password(password, stored)
    username_ok = hmac.compare_digest((username or "").encode(), (cfg.DASHBOARD_USERNAME or "").encode())
    return bool(cfg.DASHBOARD_USERNAME) and password_ok and username_ok


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


async def create_session(session, username: str, user_agent: str = "") -> Tuple[str, "datetime"]:
    token = secrets.token_urlsafe(32)
    now = utcnow()
    expires = now + SESSION_LIFETIME
    await session.execute(text("""
        INSERT INTO dashboard_sessions (token_hash, username, created_at, expires_at, last_seen_at, user_agent)
        VALUES (:h, :u, :now, :exp, :now, :ua)
    """), {"h": _token_hash(token), "u": username, "now": now, "exp": expires, "ua": (user_agent or "")[:300]})
    # Old, expired sessions are swept whenever someone logs in.
    await session.execute(text("DELETE FROM dashboard_sessions WHERE expires_at < :now"), {"now": now})
    await session.commit()
    return token, expires


# A valid token is re-checked against the database at most this often per
# process, so the dashboard's many polls don't each cost a query.
_CACHE_SECONDS = 30.0
_cache: Dict[str, Tuple[float, Optional[str]]] = {}


async def session_user(session, token: Optional[str]) -> Optional[str]:
    """The username of a live session, or None."""
    if not token:
        return None
    key = _token_hash(token)
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < _CACHE_SECONDS:
        return hit[1]
    row = (await session.execute(text(
        "SELECT username FROM dashboard_sessions WHERE token_hash = :h AND expires_at > :now"
    ), {"h": key, "now": utcnow()})).first()
    user = row[0] if row else None
    if user:
        await session.execute(text("UPDATE dashboard_sessions SET last_seen_at = :now WHERE token_hash = :h"),
                              {"h": key, "now": utcnow()})
        await session.commit()
    _cache[key] = (time.monotonic(), user)
    return user


async def end_session(session, token: Optional[str]) -> None:
    if not token:
        return
    key = _token_hash(token)
    _cache.pop(key, None)
    await session.execute(text("DELETE FROM dashboard_sessions WHERE token_hash = :h"), {"h": key})
    await session.commit()


def forget_cached_sessions() -> None:
    _cache.clear()


class LoginThrottle:
    """Wrong-password counts per client address and per username (in memory:
    the API is one process; a restart clearing it is acceptable)."""

    def __init__(self, max_failures: int = MAX_FAILURES, window_seconds: float = FAILURE_WINDOW_SECONDS):
        self.max_failures = max_failures
        self.window = window_seconds
        self._failures: Dict[str, Deque[float]] = defaultdict(deque)

    def _recent(self, key: str, now: float) -> Deque[float]:
        q = self._failures[key]
        while q and now - q[0] > self.window:
            q.popleft()
        return q

    def locked_for(self, *keys: str) -> int:
        """Seconds until the most locked of these keys may try again (0 = may try)."""
        now = time.monotonic()
        waits = [int(self.window - (now - q[0])) + 1 for q in (self._recent(k, now) for k in keys)
                 if len(q) >= self.max_failures]
        return max(waits, default=0)

    def failed(self, *keys: str) -> None:
        now = time.monotonic()
        for k in keys:
            self._recent(k, now).append(now)

    def succeeded(self, *keys: str) -> None:
        for k in keys:
            self._failures.pop(k, None)
