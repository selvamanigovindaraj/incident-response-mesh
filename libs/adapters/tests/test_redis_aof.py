from __future__ import annotations

import os

import pytest
from redis.asyncio import Redis

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@pytest.mark.asyncio
async def test_redis_aof_is_enabled() -> None:
    """Confirm Redis AOF persistence is active (required by ADR 0003 for fencing durability)."""
    client: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        config = await client.config_get("appendonly")
        assert config.get("appendonly") == "yes"
    finally:
        await client.aclose()
