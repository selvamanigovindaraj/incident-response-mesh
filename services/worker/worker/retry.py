from __future__ import annotations

import json
import time
import uuid
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from ports.interfaces import Queue
from ports.types import Message

if TYPE_CHECKING:
    from redis.asyncio import Redis

_INTERNAL_HEADER_KEYS = frozenset(
    {"_delivery_count", "_receipt_handle", "_group", "_topic"}
)

_PROMOTE_DUE_LUA = """
local zset_key = KEYS[1]
local topic = KEYS[2]
local now_ms = ARGV[1]
local limit = tonumber(ARGV[2])
local maxlen = ARGV[3]

local members = redis.call('ZRANGEBYSCORE', zset_key, '-inf', now_ms, 'LIMIT', 0, limit)
local promoted = 0
for _, member in ipairs(members) do
  local removed = redis.call('ZREM', zset_key, member)
  if removed == 1 then
    local envelope = cjson.decode(member)
    local fields = envelope['fields']
    if type(fields) == 'table' then
      local args = {}
      for k, v in pairs(fields) do
        table.insert(args, k)
        table.insert(args, tostring(v))
      end
      if #args > 0 then
        redis.call('XADD', topic, 'MAXLEN', '~', maxlen, '*', unpack(args))
        promoted = promoted + 1
      end
    end
  end
end
return promoted
"""


def retry_zset_key(topic: str, group: str) -> str:
    """Return the canonical Redis sorted-set key for delayed retries."""
    return f"retry:{topic}:{group}"


def compute_backoff_seconds(base_delay: float, attempt: int) -> float:
    """Compute exponential backoff delay: base_delay * (2 ** attempt)."""
    if base_delay <= 0:
        raise ValueError("base_delay must be positive")
    if attempt < 0:
        raise ValueError("attempt must be non-negative")
    return float(base_delay * (2**attempt))


def _clean_headers(headers: dict[str, str]) -> dict[str, str]:
    return {
        k: v
        for k, v in headers.items()
        if not k.startswith("_redis_") and k not in _INTERNAL_HEADER_KEYS
    }


def _serialize_stream_fields(msg: Message) -> dict[str, str]:
    msg_dict = msg.model_dump()
    cleaned = _clean_headers(dict(msg_dict["headers"]))
    return {
        "payload": json.dumps(msg_dict["payload"]),
        "headers": json.dumps(cleaned),
        "trace_context": json.dumps(msg_dict["trace_context"]),
        "idempotency_key": str(msg_dict["idempotency_key"]),
        "schema_version": str(msg_dict["schema_version"]),
    }


@runtime_checkable
class RetryScheduler(Protocol):
    """Delayed retry scheduler backed by a sorted set or in-memory queue."""

    async def schedule(
        self,
        topic: str,
        group: str,
        msg: Message,
        *,
        delay_seconds: float,
    ) -> None: ...

    async def promote_due(
        self,
        topic: str,
        group: str,
        *,
        batch_size: int = 100,
    ) -> int: ...

    async def depth(self, topic: str, group: str) -> int: ...


class RedisRetryScheduler:
    """Redis ZSET retry scheduler with atomic Lua promotion onto Redis Streams."""

    def __init__(self, redis_client: Redis, *, maxlen: int = 100000) -> None:
        self._redis = redis_client
        self._maxlen = maxlen
        self._promote_script: Any = redis_client.register_script(_PROMOTE_DUE_LUA)

    async def schedule(
        self,
        topic: str,
        group: str,
        msg: Message,
        *,
        delay_seconds: float,
    ) -> None:
        ready_at_ms = int((time.time() + max(0.0, delay_seconds)) * 1000)
        envelope = {
            "nonce": uuid.uuid4().hex,
            "fields": _serialize_stream_fields(msg),
        }
        member = json.dumps(envelope, separators=(",", ":"))
        await self._redis.zadd(
            retry_zset_key(topic, group),
            {member: float(ready_at_ms)},
        )

    async def promote_due(
        self,
        topic: str,
        group: str,
        *,
        batch_size: int = 100,
    ) -> int:
        now_ms = int(time.time() * 1000)
        promoted = await self._promote_script(
            keys=[retry_zset_key(topic, group), topic],
            args=[str(now_ms), str(batch_size), str(self._maxlen)],
        )
        return int(promoted)

    async def depth(self, topic: str, group: str) -> int:
        return int(await self._redis.zcard(retry_zset_key(topic, group)))


class InMemoryRetryScheduler:
    """In-memory retry scheduler for unit tests and local memory queue mode."""

    def __init__(self, queue: Queue | None = None) -> None:
        self._queue = queue
        self._entries: dict[tuple[str, str], list[tuple[float, Message]]] = {}

    async def schedule(
        self,
        topic: str,
        group: str,
        msg: Message,
        *,
        delay_seconds: float,
    ) -> None:
        clean_msg = msg.model_copy(
            update={"headers": _clean_headers(dict(msg.headers))}
        )
        ready_at = time.monotonic() + max(0.0, delay_seconds)
        bucket = self._entries.setdefault((topic, group), [])
        bucket.append((ready_at, clean_msg))

    async def promote_due(
        self,
        topic: str,
        group: str,
        *,
        batch_size: int = 100,
    ) -> int:
        bucket = self._entries.get((topic, group))
        if not bucket:
            return 0
        now = time.monotonic()
        due: list[Message] = []
        remaining: list[tuple[float, Message]] = []
        for ready_at, msg in bucket:
            if ready_at <= now and len(due) < batch_size:
                due.append(msg)
            else:
                remaining.append((ready_at, msg))
        self._entries[(topic, group)] = remaining

        if self._queue is not None:
            dedup_records = getattr(self._queue, "_dedup_records", None)
            for msg in due:
                # Mirror RedisRetryScheduler's direct XADD by bypassing producer dedup
                # on promoted retries so default dedup_window_seconds never drops them.
                if isinstance(dedup_records, dict) and msg.idempotency_key:
                    dedup_records.pop((topic, msg.idempotency_key), None)
                await self._queue.publish(topic, msg)
        return len(due)

    async def depth(self, topic: str, group: str) -> int:
        return len(self._entries.get((topic, group), []))

    def scheduled_messages(self, topic: str, group: str) -> list[Message]:
        """Inspect currently pending scheduled messages (useful in unit tests)."""
        return [msg for _ready_at, msg in self._entries.get((topic, group), [])]
