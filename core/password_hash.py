"""
Dashboard password hashing -- standard library only, so the setup script
(scripts/set_dashboard_password.py) runs with a plain `python3` on the server.

Format: scrypt:N:r:p:<salt>:<digest>, URL-safe base64 without padding -- no
'$', which docker compose would try to expand when it reads .env.
"""
import base64
import hashlib
import hmac
import secrets
from typing import Optional

# ~16 MB and ~50-100 ms per hash: slow for a guesser, quick for one login.
SCRYPT_N, SCRYPT_R, SCRYPT_P = 2 ** 14, 8, 1
PREFIX = "scrypt"
MIN_PASSWORD_LENGTH = 10


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def hash_password(password: str, salt: Optional[bytes] = None) -> str:
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=SCRYPT_N, r=SCRYPT_R, p=SCRYPT_P, dklen=32)
    return f"{PREFIX}:{SCRYPT_N}:{SCRYPT_R}:{SCRYPT_P}:{_b64(salt)}:{_b64(digest)}"


def verify_password(password: str, stored: str) -> bool:
    try:
        prefix, n, r, p, salt, digest = stored.split(":")
        if prefix != PREFIX:
            return False
        expected = _unb64(digest)
        got = hashlib.scrypt(password.encode("utf-8"), salt=_unb64(salt), n=int(n), r=int(r), p=int(p),
                             dklen=len(expected), maxmem=64 * 1024 * 1024)
        return hmac.compare_digest(got, expected)
    except Exception:
        return False
