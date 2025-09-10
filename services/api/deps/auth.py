"""Authentication dependencies for the API."""

from fastapi import Header, HTTPException, status

from services.common.config import settings


async def verify_auth_token(authorization: str = Header(None)):
    """
    Verify the Authorization Bearer token if authentication is required.

    Raises HTTPException 401 if authentication is required and the token is
    missing or invalid.
    """
    if settings.REQUIRE_AUTH:
        if authorization is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Authorization header is missing",
            )
        # In a real application, you would validate the token here (e.g., decode JWT,
        # check against DB)
        # For this stub, any non-empty token is considered valid if REQUIRE_AUTH is True
        if not authorization.startswith("Bearer "):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid authorization scheme. Expected 'Bearer'.",
            )
        token = authorization.split(" ")[1]
        if not token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED, detail="Token is missing"
            )
    return True
