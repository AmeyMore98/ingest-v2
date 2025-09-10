import json
from typing import Any

import redis.asyncio as redis
from redis.asyncio.client import Redis

from services.common.config import settings

"""Redis client and helper functions."""

redis_client = redis.from_url(
    settings.REDIS_URL, encoding="utf-8", decode_responses=True
)


async def get_redis_client() -> Redis:
    """Return the shared Redis client instance."""
    return redis_client


async def redis_healthcheck() -> dict[str, str]:
    """Perform a healthcheck on Redis."""
    await redis_client.ping()
    return {"status": "ok"}


async def set_json(client: Redis, key: str, data: Any, ttl_seconds: int | None = None):
    """Set a JSON value in Redis."""
    await client.set(key, json.dumps(data), ex=ttl_seconds)


async def get_json(client: Redis, key: str) -> Any | None:
    """Get a JSON value from Redis."""
    value = await client.get(key)
    if value:
        return json.loads(value)
    return None


async def close_redis_client():
    """Close the shared Redis client."""
    await redis_client.close()
