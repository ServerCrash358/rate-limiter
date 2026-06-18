"""
demo_fastapi.py — wiring the limiter into a real API as a dependency.

Run:
    pip install -r requirements.txt
    docker run -p 6379:6379 redis:7-alpine        # or reuse any Redis
    uvicorn demo_fastapi:app --reload

Test (the 6th call within 10s gets a 429):
    for i in $(seq 1 6); do curl -s -o /dev/null -w "%{http_code}\n" localhost:8000/ping; done

Standard practice: identify the caller by API key or client IP, return HTTP 429
with a Retry-After header when blocked, and surface remaining quota via
X-RateLimit-* headers so well-behaved clients can self-throttle.
"""

from __future__ import annotations

from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse

from limiter import SlidingWindowLimiter

LIMIT = 5            # 5 requests...
WINDOW_SECONDS = 10  # ...per rolling 10 seconds, per client


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = redis.from_url("redis://localhost:6379/0")
    app.state.limiter = SlidingWindowLimiter(
        app.state.redis, limit=LIMIT, window_seconds=WINDOW_SECONDS
    )
    yield
    await app.state.redis.aclose()


app = FastAPI(lifespan=lifespan)


async def rate_limit(request: Request, response: Response) -> None:
    # Identify the client. Behind a proxy you'd trust X-Forwarded-For; here we
    # use the socket peer for the demo.
    identity = request.client.host if request.client else "anonymous"
    decision = await request.app.state.limiter.hit(identity)

    response.headers["X-RateLimit-Limit"] = str(LIMIT)
    response.headers["X-RateLimit-Remaining"] = str(decision.remaining)

    if not decision.allowed:
        # Raising here short-circuits the endpoint. We return 429 Too Many
        # Requests — the correct status — with Retry-After.
        raise _TooManyRequests()


class _TooManyRequests(Exception):
    pass


@app.exception_handler(_TooManyRequests)
async def _handle_429(request: Request, exc: _TooManyRequests):
    return JSONResponse(
        status_code=429,
        content={"detail": "rate limit exceeded"},
        headers={"Retry-After": str(WINDOW_SECONDS)},
    )


@app.get("/ping", dependencies=[Depends(rate_limit)])
async def ping():
    return {"pong": True}
