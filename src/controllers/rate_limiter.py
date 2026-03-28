"""
rate_limiter.py

Redis-based sliding window rate limiter scoped per tenant and action.
Uses a sorted set where each member is a timestamp of a past request.
"""

import time
import logging

import redis.asyncio as aioredis
from fastapi import HTTPException

logger = logging.getLogger(__name__)


class RateLimiter:
    """
    Sliding window rate limiter backed by Redis sorted sets.

    Usage:
        await RateLimiter(redis).check(tenant_id, "search", limit=100, window_seconds=60)

    Raises HTTPException 429 if the tenant exceeds `limit` calls within `window_seconds`.
    """

    def __init__(self, redis: aioredis.Redis):
        self.redis = redis

    async def check(
        self,
        tenant_id:      str,
        action:         str,
        limit:          int,
        window_seconds: int = 60,
    ) -> None:
        key          = f"ratelimit:{action}:{tenant_id}"
        now          = time.time()
        window_start = now - window_seconds

        pipe = self.redis.pipeline()
        pipe.zremrangebyscore(key, 0, window_start)   # drop expired entries
        pipe.zadd(key, {str(now): now})               # record this request
        pipe.zcard(key)                                # count requests in window
        pipe.expire(key, window_seconds)               # auto-cleanup
        results = await pipe.execute()

        count = results[2]
        if count > limit:
            logger.warning(f"[{tenant_id}] Rate limit hit: action={action} count={count}/{limit}")
            raise HTTPException(
                status_code=429,
                detail=f"Rate limit exceeded: {limit} requests per {window_seconds}s allowed for '{action}'.",
            )
