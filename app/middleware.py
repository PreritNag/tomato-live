"""Sliding-window / token-bucket rate limiting middleware."""

import time
from collections import defaultdict, deque
from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.config import get_settings
from app.errors import error_payload


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Per-client sliding-window rate limiter (bonus feature)."""

    def __init__(self, app) -> None:
        super().__init__(app)
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    async def dispatch(self, request: Request, call_next):
        settings = get_settings()
        if not settings.rate_limit_enabled or request.url.path in ("/docs", "/openapi.json", "/health"):
            return await call_next(request)

        # Key by Authorization token prefix (if present) or client IP
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            key = f"tok:{auth_header[-16:]}"
        else:
            client_host = request.client.host if request.client else "unknown"
            key = f"ip:{client_host}"

        now = time.monotonic()
        window = 60.0
        limit = settings.rate_limit_rpm
        q = self._hits[key]
        while q and q[0] <= now - window:
            q.popleft()

        if len(q) >= limit:
            retry_after = max(1, int(window - (now - q[0])))
            return JSONResponse(
                status_code=429,
                content=error_payload(
                    "RATE_LIMIT_EXCEEDED",
                    f"Rate limit of {limit} requests per minute exceeded",
                ),
                headers={"Retry-After": str(retry_after)},
            )

        q.append(now)
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(max(0, limit - len(q)))
        return response
