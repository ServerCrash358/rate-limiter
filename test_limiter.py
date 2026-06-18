"""
test_limiter.py — proves the limiter's behaviour against a real Redis.

    docker run -d -p 6379:6379 redis:7-alpine
    pip install -r requirements.txt
    pytest -v
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
import redis.asyncio as redis

from limiter import SlidingWindowLimiter


@pytest.fixture
async def client():
    c = redis.from_url("redis://localhost:6379/0")
    yield c
    await c.aclose()


async def test_allows_up_to_limit_then_blocks(client):
    limiter = SlidingWindowLimiter(client, limit=3, window_seconds=10)
    who = f"user-{uuid.uuid4()}"  # fresh identity so the test is isolated

    results = [await limiter.hit(who) for _ in range(4)]

    assert [r.allowed for r in results] == [True, True, True, False]
    # remaining counts down 2,1,0 then stays 0 when blocked
    assert [r.remaining for r in results] == [2, 1, 0, 0]


async def test_window_slides(client):
    # With a 1s window, requests should be allowed again after the window passes.
    limiter = SlidingWindowLimiter(client, limit=1, window_seconds=1)
    who = f"user-{uuid.uuid4()}"

    assert (await limiter.hit(who)).allowed is True
    assert (await limiter.hit(who)).allowed is False   # blocked immediately
    await asyncio.sleep(1.1)                            # let the window slide past
    assert (await limiter.hit(who)).allowed is True     # allowed again


async def test_identities_are_independent(client):
    limiter = SlidingWindowLimiter(client, limit=1, window_seconds=10)
    a, b = f"a-{uuid.uuid4()}", f"b-{uuid.uuid4()}"

    assert (await limiter.hit(a)).allowed is True
    assert (await limiter.hit(b)).allowed is True       # different key, own budget
    assert (await limiter.hit(a)).allowed is False       # a is now exhausted
