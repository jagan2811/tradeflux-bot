from typing import AsyncGenerator
from fastapi import Request, HTTPException, status

# Assuming you have set up SQLAlchemy async session maker in database/connection.py
from database.connection import AsyncSessionLocal 
from core.config.settings import Settings, settings
from core.logging import setup_logger

logger = setup_logger("APIDependencies")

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
    Optional security dependency. 
    Restricts certain endpoints (like the Emergency Stop or Bot Creation) 
    so they can only be called from the local network or the internal dashboard.
    """
    client_ip = request.client.host
    # Very basic local check; expand with proper subnet checks or JWT auth for production
    allowed_ips = ["127.0.0.1", "::1", "localhost"]
    
    # If running in a Docker container, the client IP might be the Docker gateway.
    # Adjust this logic based on your exact deployment topology.
    if client_ip not in allowed_ips and not client_ip.startswith("192.168.") and not client_ip.startswith("172."):
        logger.warning(f"Unauthorized access attempt from {client_ip}")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Endpoint restricted to internal dashboard access only."
        )