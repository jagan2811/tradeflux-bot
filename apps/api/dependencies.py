import hmac
import ipaddress
from typing import AsyncGenerator

from fastapi import Request, HTTPException, status

from database.connection import AsyncSessionLocal
from core.config.settings import Settings, settings
from core.logging import setup_logger

logger = setup_logger("APIDependencies")

# RFC1918 private ranges + loopback — used only as a defense-in-depth
# backstop for local/docker-network access, NOT as the primary control.
# The primary control is verify_api_key below.
_PRIVATE_NETWORKS = [
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("::1/128"),
]


async def get_db_session() -> AsyncGenerator:
    """
    FastAPI dependency that provides an async SQLAlchemy session.
    Automatically rolls back transactions on errors and closes the
    connection when the request finishes.
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception as e:
            await session.rollback()
            logger.error(f"Database session rolled back due to error: {e}")
            raise
        finally:
            await session.close()


def get_current_settings() -> Settings:
    """
    FastAPI dependency to inject application settings.
    Using a dependency for settings makes it much easier to mock
    or override configurations during unit testing via app.dependency_overrides.
    """
    return settings


async def verify_local_access(request: Request):
    """
    Defense-in-depth only: restricts a request to a private/loopback
    source address using real CIDR matching (ipaddress.ip_network),
    replacing the old `client_ip.startswith("172.")` check — that
    matched ANY address starting with "172", including public internet
    addresses far outside Docker's actual 172.16.0.0/12 private range,
    which made the check nearly meaningless.

    This is NOT sufficient access control on its own (a client IP is
    trivially spoofable behind a misconfigured proxy) — every mutating
    endpoint should also depend on verify_api_key.
    """
    client_ip = request.client.host if request.client else None
    if not client_ip:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Could not determine client address.")

    try:
        addr = ipaddress.ip_address(client_ip)
    except ValueError:
        logger.warning(f"Unparseable client address rejected: {client_ip}")
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Invalid client address.")

    if not any(addr in network for network in _PRIVATE_NETWORKS):
        logger.warning(f"Unauthorized access attempt from {client_ip}")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Endpoint restricted to internal dashboard access only.",
        )


async def verify_api_key(request: Request):
    """
    Primary access control for every mutating dashboard endpoint (bot
    actions, settings, emergency stop/reset): requires a matching
    `X-API-Key` header.

    If settings.INTERNAL_API_KEY is left empty (the out-of-the-box
    default), this fails CLOSED with a clear startup-configuration error
    rather than silently allowing every request through — an empty
    secret must never be treated as "authentication disabled".
    """
    # Logged in to the dashboard (apps/api/auth_gate.py put the user on the
    # request): that authorises control actions in place of the API key.
    # The X-Requested-With header proves the dashboard's own code sent it --
    # a page on another site can't add custom headers to a request, so the
    # session cookie alone can't be ridden (CSRF), on top of SameSite=Strict.
    if getattr(request.state, "dashboard_user", None) and request.headers.get("X-Requested-With") == "nexus-dashboard":
        return

    if not settings.INTERNAL_API_KEY:
        logger.error(
            "INTERNAL_API_KEY is not configured — refusing this mutating request. "
            "Set INTERNAL_API_KEY in .env to enable dashboard control endpoints."
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Server misconfiguration: INTERNAL_API_KEY is not set.",
        )

    provided = request.headers.get("X-API-Key")
    # Constant-time comparison -- a plain `!=` short-circuits on the first
    # mismatched byte, which leaks (via response timing) how many leading
    # characters of a guess were correct. Low real-world risk for a
    # LAN-only internal tool, but the fix is free.
    if provided is None or not hmac.compare_digest(provided, settings.INTERNAL_API_KEY):
        logger.warning(f"Rejected request with invalid/missing API key from {request.client.host if request.client else 'unknown'}")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid or missing API key.")
