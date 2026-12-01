from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import TYPE_CHECKING, Protocol

from pydantic import BaseModel, ConfigDict, Field

if TYPE_CHECKING:
    from redis.asyncio import Redis

logger = logging.getLogger("worker.heartbeat")

HEARTBEAT_KEY_PREFIX = "mesh:workers:heartbeat:"


def heartbeat_key(worker_id: str) -> str:
    """Return the canonical Redis key for a worker's heartbeat."""
    return f"{HEARTBEAT_KEY_PREFIX}{worker_id}"


class HeartbeatRecord(BaseModel):
    """Serialized heartbeat payload published periodically by each worker."""

    model_config = ConfigDict(frozen=True)

    worker_id: str
    hostname: str
    topic: str
    group: str
    active_runs: int = Field(ge=0)
    max_concurrency: int = Field(ge=1)
    started_at: datetime
    last_seen: datetime


class HeartbeatStore(Protocol):
    """Persistence contract for worker heartbeats."""

    async def publish(self, record: HeartbeatRecord, ttl_seconds: float) -> None: ...

    async def delete(self, worker_id: str) -> None: ...

    async def list_workers(self) -> list[HeartbeatRecord]: ...


class RedisHeartbeatStore:
    """Redis-backed heartbeat store using SET ... PX / DELETE / SCAN."""

    def __init__(self, redis_client: Redis) -> None:
        self._redis = redis_client

    async def publish(self, record: HeartbeatRecord, ttl_seconds: float) -> None:
        px_ms = max(1, int(ttl_seconds * 1000))
        await self._redis.set(
            heartbeat_key(record.worker_id),
            record.model_dump_json(),
            px=px_ms,
        )

    async def delete(self, worker_id: str) -> None:
        await self._redis.delete(heartbeat_key(worker_id))

    async def list_workers(self) -> list[HeartbeatRecord]:
        keys: list[bytes | str] = []
        async for key in self._redis.scan_iter(match=f"{HEARTBEAT_KEY_PREFIX}*"):
            keys.append(key)
        if not keys:
            return []

        raw_values = await self._redis.mget(keys)
        records: list[HeartbeatRecord] = []
        for raw in raw_values:
            if raw is None:
                continue
            try:
                text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
                records.append(HeartbeatRecord.model_validate_json(text))
            except Exception:  # noqa: BLE001
                logger.warning("skipping malformed heartbeat payload in Redis")
        records.sort(key=lambda r: r.worker_id)
        return records


class InMemoryHeartbeatStore:
    """In-memory TTL heartbeat store for unit tests and local memory mode."""

    def __init__(self) -> None:
        self._records: dict[str, tuple[HeartbeatRecord, float]] = {}

    async def publish(self, record: HeartbeatRecord, ttl_seconds: float) -> None:
        expires_at = time.monotonic() + ttl_seconds
        self._records[record.worker_id] = (record, expires_at)

    async def delete(self, worker_id: str) -> None:
        self._records.pop(worker_id, None)

    async def list_workers(self) -> list[HeartbeatRecord]:
        now = time.monotonic()
        expired = [wid for wid, (_rec, exp) in self._records.items() if now >= exp]
        for wid in expired:
            self._records.pop(wid, None)
        records = [rec for rec, _exp in self._records.values()]
        records.sort(key=lambda r: r.worker_id)
        return records
