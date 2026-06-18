"""
limiter.py — a distributed sliding-window rate limiter backed by Redis.

THE PROBLEM WITH FIXED WINDOWS
  The naive limiter is "max N requests per calendar minute": INCR a key like
  ratelimit:user:12:202406181530 with a 60s TTL. It's cheap but has a burst
  bug at the boundary — a client can send N requests at 12:00:59 and N more at
  12:01:00 (a new bucket), i.e. 2N requests in one second while never exceeding
  "N per minute".

THE SLIDING WINDOW LOG (what this implements)
  Store a timestamp for every request in a Redis SORTED SET, scored by time.
  On each request:
    1. Drop entries older than `now - window`  (ZREMRANGEBYSCORE).
    2. Count what's left                        (ZCARD).
    3. If count < limit, add this request       (ZADD) and allow; else reject.
  The "window" always means *the last N milliseconds from right now*, so there
  is no boundary to game. It's exact, at the cost of storing one member per
  request within the window.

WHY A LUA SCRIPT
  Those three Redis commands MUST be atomic. If two app servers (or two
  coroutines) interleave their check-then-add, both can read count = limit-1 and
  both add — letting limit+1 through. Redis runs a Lua script as a single
  atomic unit on the server, so the read-modify-write can't interleave. This is
  what makes the limiter correct across *many* distributed clients sharing one
  Redis — the whole point of "distributed" rate limiting.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass

import redis.asyncio as redis

# KEYS[1] = the per-identity bucket key
# ARGV[1] = now (ms)   ARGV[2] = window (ms)   ARGV[3] = limit   ARGV[4] = unique member id
_SLIDING_WINDOW_LUA = """
local key    = KEYS[1]
local now    = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit  = tonumber(ARGV[3])
local member = ARGV[4]

-- 1. evict timestamps older than the window
redis.call('ZREMRANGEBYSCORE', key, 0, now - window)

-- 2. how many requests remain inside the window?
local count = redis.call('ZCARD', key)

if count < limit then
    -- 3a. room left: record this request and allow it
    redis.call('ZADD', key, now, member)
    -- keep the key from living forever once the client goes quiet
    redis.call('PEXPIRE', key, window)
    return {1, limit - count - 1}   -- {allowed, remaining}
else
    -- 3b. full: reject without recording (so a blocked client can't extend its own window)
    return {0, 0}
end
"""


@dataclass
class Decision:
    allowed: bool
    remaining: int       # requests left in the current window (0 when blocked)


class SlidingWindowLimiter:
    def __init__(self, client: redis.Redis, *, limit: int, window_seconds: float):
        self._redis = client
        self._limit = limit
        self._window_ms = int(window_seconds * 1000)
        # register_script lets redis-py use EVALSHA (cached on the server) and
        # transparently fall back to EVAL the first time — fast and atomic.
        self._script = client.register_script(_SLIDING_WINDOW_LUA)

    async def hit(self, identity: str) -> Decision:
        """Record one request for `identity`; return whether it's allowed."""
        now_ms = int(time.time() * 1000)
        # A unique member per request so two requests in the same millisecond
        # don't collide into one ZSET entry (which would undercount).
        member = f"{now_ms}-{uuid.uuid4().hex}"
        allowed, remaining = await self._script(
            keys=[f"ratelimit:{identity}"],
            args=[now_ms, self._window_ms, self._limit, member],
        )
        return Decision(allowed=bool(allowed), remaining=int(remaining))
