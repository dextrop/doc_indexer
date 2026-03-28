import os
import jwt
import logging
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse

logger = logging.getLogger(__name__)
SECRET_KEY = os.environ.get("SECRET_KEY", "")

# Paths that don't require a token
PUBLIC_PATHS = {
    "/health/",
    "/tenant/register",
    "/tenant/login",
}


class AuthMiddleware(BaseHTTPMiddleware):
    """
    JWT authentication middleware.

    Expects:  Authorization: Bearer <token>

    On success: sets request.state.tenant_id and request.state.tenant_email
    On failure: returns 401 JSON response
    """

    async def dispatch(self, request: Request, call_next):
        if request.url.path in PUBLIC_PATHS:
            return await call_next(request)

        auth_header = request.headers.get("Authorization", "")
        if not auth_header.startswith("Bearer "):
            return JSONResponse(
                status_code=401,
                content={"detail": "Missing or invalid Authorization header"},
            )

        token = auth_header.removeprefix("Bearer ").strip()

        try:
            payload = jwt.decode(token, SECRET_KEY, algorithms=["HS256"])
        except jwt.ExpiredSignatureError:
            return JSONResponse(
                status_code=401,
                content={"detail": "Token has expired"},
            )
        except jwt.InvalidTokenError:
            return JSONResponse(
                status_code=401,
                content={"detail": "Invalid token"},
            )

        tenant_id = payload.get("tenant_id")
        if not tenant_id:
            return JSONResponse(
                status_code=401,
                content={"detail": "Token missing tenant_id claim"},
            )

        request.state.tenant_id    = tenant_id
        request.state.tenant_email = payload.get("email", "")

        return await call_next(request)
