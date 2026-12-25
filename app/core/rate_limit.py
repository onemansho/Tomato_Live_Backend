import os
from fastapi import Request
from fastapi.responses import JSONResponse
from app.db.database import redis_client

RATE_LIMIT_REQUESTS = int(os.getenv("RATE_LIMIT_REQUESTS", "120"))
RATE_LIMIT_WINDOW_SECONDS = int(os.getenv("RATE_LIMIT_WINDOW_SECONDS", "60"))
EXCLUDED_PATHS = {"/health", "/docs", "/redoc", "/openapi.json"}


async def rate_limit_middleware(request: Request, call_next):
    if request.url.path in EXCLUDED_PATHS:
        return await call_next(request)

    client_ip = request.client.host if request.client else "unknown"
    key = f"ratelimit:{client_ip}:{request.url.path}"

    try:
        current = await redis_client.incr(key)
        if current == 1:
            await redis_client.expire(key, RATE_LIMIT_WINDOW_SECONDS)

        if current > RATE_LIMIT_REQUESTS:
            return JSONResponse(
                status_code=429,
                content={"detail": "Rate limit exceeded. Try again shortly."},
                headers={"Retry-After": str(RATE_LIMIT_WINDOW_SECONDS)},
            )
    except Exception:
        # Fail open so a transient Redis hiccup doesn't take down the API
        pass

    return await call_next(request)