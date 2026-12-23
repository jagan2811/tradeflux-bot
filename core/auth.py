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
- A forgotten password is reset with a one-time code sent to the alert channel
  (ALERT_WEBHOOK_URL). The API can't write .env, so the new hash is kept in
  dashboard_password, tied to the .env hash it replaced: running
  scripts/set_dashboard_password.py afterwards takes over again.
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


def username_matches(cfg, username: str) -> bool:
    return bool(cfg.DASHBOARD_USERNAME) and hmac.compare_digest(
        (username or "").encode(), cfg.DASHBOARD_USERNAME.encode())


def check_credentials(cfg, username: str, password: str, stored_hash: Optional[str] = None) -> bool:
    """Constant-time on the username too, and always runs the hash, so a
    wrong username takes as long as a wrong password. `stored_hash` is
    current_password_hash(); without it, .env's."""
    stored = stored_hash or cfg.DASHBOARD_PASSWORD_HASH or hash_password("x", b"0" * 16)
    password_ok = verify_password(password, stored)
    return username_matches(cfg, username) and password_ok


def _env_hash_id(cfg) -> str:
    return hashlib.sha256((cfg.DASHBOARD_PASSWORD_HASH or "").encode("utf-8")).hexdigest()


async def current_password_hash(session, cfg) -> str:
    """The hash to check a login against: the last reset's, unless .env's has
    been changed since (the setup script was run again), else .env's."""
    row = (await session.execute(text(
        "SELECT password_hash FROM dashboard_password WHERE id = 1 AND replaces_env_hash = :e"
    ), {"e": _env_hash_id(cfg)})).first()
    return row[0] if row else cfg.DASHBOARD_PASSWORD_HASH


async def set_password(session, cfg, password: str) -> None:
    """Stores a new password's hash and signs out every device."""
    await session.execute(text("""
        INSERT INTO dashboard_password (id, password_hash, replaces_env_hash, changed_at)
        VALUES (1, :h, :e, :now)
        ON CONFLICT (id) DO UPDATE SET password_hash = EXCLUDED.password_hash,
            replaces_env_hash = EXCLUDED.replaces_env_hash, changed_at = EXCLUDED.changed_at
    """), {"h": hash_password(password), "e": _env_hash_id(cfg), "now": utcnow()})
    await session.execute(text("DELETE FROM dashboard_sessions"))
    await session.commit()
    forget_cached_sessions()


# Reset codes: 8 characters without look-alikes (0/O, 1/I), about 10^12
# possibilities against RESET_MAX_TRIES guesses.
RESET_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
RESET_CODE_LENGTH = 8
RESET_CODE_MINUTES = 10
RESET_MAX_TRIES = 5
RESET_RESEND_SECONDS = 60
RESET_MAX_CODES_PER_HOUR = 5


class ResetCodes:
    """The one outstanding reset code (in memory, as a hash: the API is one
    process, and a restart just means asking for another). Limits are global
    rather than per address, so changing address doesn't get round them."""

    def __init__(self):
        self._hash: Optional[str] = None
        self._expires = 0.0
        self._tries = 0
        self._issued: Deque[float] = deque()

    @staticmethod
    def _normalise(code: str) -> str:
        return "".join(c for c in (code or "").upper() if c.isalnum())

    def issue(self) -> Optional[str]:
        """A new code, replacing the last one -- or None if one was sent within
        the last minute or too many were sent this hour."""
        now = time.monotonic()
        while self._issued and now - self._issued[0] > 3600:
            self._issued.popleft()
        if self._issued and (now - self._issued[-1] < RESET_RESEND_SECONDS
                             or len(self._issued) >= RESET_MAX_CODES_PER_HOUR):
            return None
        code = "".join(secrets.choice(RESET_CODE_ALPHABET) for _ in range(RESET_CODE_LENGTH))
        self._hash, self._expires, self._tries = _token_hash(code), now + RESET_CODE_MINUTES * 60, 0
        self._issued.append(now)
        return f"{code[:4]}-{code[4:]}"

    def redeem(self, code: str) -> bool:
        """True once for the right code. Expired, used, or guessed at
        RESET_MAX_TRIES times, it's gone."""
        if self._hash is None or time.monotonic() >= self._expires:
            self._hash = None
            return False
        if hmac.compare_digest(_token_hash(self._normalise(code)), self._hash):
            self._hash = None
            return True
        self._tries += 1
        if self._tries >= RESET_MAX_TRIES:
            self._hash = None
        return False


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
