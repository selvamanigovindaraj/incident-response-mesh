import asyncio
import json
import os
from collections.abc import AsyncGenerator
from datetime import datetime
from typing import Any

import pytest
import pytest_asyncio
from ports.types import Message
from ports_testing.contracts.queue import (
    QueueConfig,  # noqa: F401
    queue_config,  # noqa: F401
    test_queue_consumer_group_fanout,  # noqa: F401
    test_queue_dlq_routing_after_max_retries,  # noqa: F401
    test_queue_idempotency_deduplication,  # noqa: F401
    test_queue_nack_redelivery,  # noqa: F401
    test_queue_nack_without_requeue_routes_to_dlq,  # noqa: F401
    test_queue_publish_and_consume,  # noqa: F401
    test_queue_visibility_timeout_redelivery,  # noqa: F401
)
from redis.asyncio import Redis

from adapters.redis_queue import RedisStreamQueue

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@pytest_asyncio.fixture
async def redis_client() -> AsyncGenerator[Redis, None]:
    client: Redis = Redis.from_url(REDIS_URL)
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


@pytest.fixture
def queue_adapter(redis_client: Redis) -> RedisStreamQueue:
    return RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.5,
        visibility_timeout=0.2,
        max_deliveries=2,
        dlq_suffix=".dlq",
    )


@pytest.mark.asyncio
async def test_fractional_dedup_window_px_precision(redis_client: Redis) -> None:
    queue = RedisStreamQueue(redis_client=redis_client, dedup_window=1.5)
    msg = Message(payload={"data": 1}, idempotency_key="dedup-fractional-1")
    await queue.publish("test-dedup-topic", msg)

    # In Redis, the TTL in milliseconds should be approximately 1500ms (> 1000ms)
    pttl = await redis_client.pttl("dedup:test-dedup-topic:dedup-fractional-1")
    assert pttl > 1000, f"Expected pttl > 1000ms for 1.5s window, got {pttl}"
    assert pttl <= 1500


@pytest.mark.asyncio
async def test_delivery_key_scoped_by_topic_and_group(redis_client: Redis) -> None:
    queue = RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.5,
        visibility_timeout=0.2,
        max_deliveries=3,
    )
    topic = "scoped-topic"
    msg = Message(payload={"key": "val"}, idempotency_key="scoped-msg-1")
    await queue.publish(topic, msg)

    consumer_a = queue.consume(topic, "group-a")
    delivered_a = await asyncio.wait_for(anext(consumer_a), timeout=2.0)
    msg_id = delivered_a.headers["_redis_msg_id"]

    # Delivery key must be scoped by topic, group, and msg_id
    delivery_key_a = f"delivery_counts:{topic}:group-a:{msg_id}"
    count_a = await redis_client.hget(delivery_key_a, "count")
    assert count_a in (b"1", "1")

    # Delivery key must have a positive TTL
    ttl_a = await redis_client.ttl(delivery_key_a)
    assert 0 < ttl_a <= 86400

    # Independent group-b
    consumer_b = queue.consume(topic, "group-b")
    delivered_b = await asyncio.wait_for(anext(consumer_b), timeout=2.0)
    delivery_key_b = f"delivery_counts:{topic}:group-b:{msg_id}"
    count_b = await redis_client.hget(delivery_key_b, "count")
    assert count_b in (b"1", "1")

    # Acking group A removes group A's delivery key, but leaves group B's delivery key intact
    await queue.ack(delivered_a)
    assert not await redis_client.exists(delivery_key_a)
    assert await redis_client.exists(delivery_key_b)

    await queue.ack(delivered_b)
    assert not await redis_client.exists(delivery_key_b)


async def _read_single_dlq_headers(
    redis_client: Redis, dlq_topic: str
) -> dict[str, Any]:
    entries = await redis_client.xrange(dlq_topic)
    assert entries is not None
    assert len(entries) == 1
    _dlq_id, raw_fields = entries[0]
    assert raw_fields is not None
    raw_headers = raw_fields[b"headers"]
    headers_str = (
        raw_headers.decode() if isinstance(raw_headers, bytes) else str(raw_headers)
    )
    parsed = json.loads(headers_str)
    assert isinstance(parsed, dict)
    return parsed


@pytest.mark.asyncio
async def test_delivery_count_header_increments_and_is_stripped_on_serialize(
    redis_client: Redis,
) -> None:
    queue = RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.0,
        visibility_timeout=0.1,
        max_deliveries=3,
    )
    topic = "delivery-count-topic"
    group = "delivery-count-group"
    msg = Message(
        payload={"step": 1},
        headers={"x-custom": "keep-me"},
        idempotency_key="delivery-count-1",
    )
    await queue.publish(topic, msg)

    consumer = queue.consume(topic, group)
    try:
        first = await asyncio.wait_for(anext(consumer), timeout=2.0)
        assert first.headers["_delivery_count"] == "1"
        assert first.headers["x-custom"] == "keep-me"

        serialized = queue._serialize_message(first)
        serialized_headers = json.loads(serialized["headers"])
        assert "_delivery_count" not in serialized_headers
        assert not any(k.startswith("_redis_") for k in serialized_headers)
        assert serialized_headers["x-custom"] == "keep-me"

        await queue.nack(first, requeue=True)
        await asyncio.sleep(0.15)

        second = await asyncio.wait_for(anext(consumer), timeout=2.0)
        assert second.headers["_delivery_count"] == "2"
        await queue.ack(second)
    finally:
        if isinstance(consumer, AsyncGenerator):
            await consumer.aclose()


@pytest.mark.asyncio
async def test_nack_without_requeue_preserves_dlq_headers_and_fills_defaults(
    redis_client: Redis,
) -> None:
    queue = RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.0,
        visibility_timeout=0.2,
        max_deliveries=3,
        dlq_suffix=".dlq",
    )
    topic = "nack-dlq-headers-topic"
    group = "nack-dlq-headers-group"
    msg = Message(
        payload={"alert": "oom"},
        headers={"x-correlation-id": "corr-42", "x-replay-count": "1"},
        idempotency_key="nack-dlq-1",
    )
    await queue.publish(topic, msg)

    consumer = queue.consume(topic, group)
    try:
        delivered = await asyncio.wait_for(anext(consumer), timeout=2.0)
        assert delivered.headers["_delivery_count"] == "1"
        delivered.headers["dlq_reason"] = "terminal_error"
        delivered.headers["dlq_error_kind"] = "terminal"
        delivered.headers["dlq_error_type"] = "TerminalRuntimeError"
        delivered.headers["dlq_error_message"] = "invalid schema"
        delivered.headers["dlq_node_name"] = "triage"
        delivered.headers["dlq_worker_id"] = "worker-01"

        await queue.nack(delivered, requeue=False)
    finally:
        if isinstance(consumer, AsyncGenerator):
            await consumer.aclose()

    dlq_headers = await _read_single_dlq_headers(redis_client, f"{topic}.dlq")

    assert dlq_headers["dlq_reason"] == "terminal_error"
    assert dlq_headers["dlq_error_kind"] == "terminal"
    assert dlq_headers["dlq_error_type"] == "TerminalRuntimeError"
    assert dlq_headers["dlq_error_message"] == "invalid schema"
    assert dlq_headers["dlq_node_name"] == "triage"
    assert dlq_headers["dlq_worker_id"] == "worker-01"
    assert dlq_headers["x-correlation-id"] == "corr-42"
    assert dlq_headers["x-replay-count"] == "1"
    assert dlq_headers["dlq_source_topic"] == topic
    assert dlq_headers["dlq_source_group"] == group
    assert dlq_headers["dlq_delivery_count"] == "1"
    assert dlq_headers["dlq_failed_at"].endswith("Z")
    datetime.fromisoformat(dlq_headers["dlq_failed_at"])
    assert "_delivery_count" not in dlq_headers
    assert not any(k.startswith("_redis_") for k in dlq_headers)


@pytest.mark.asyncio
async def test_nack_preserves_caller_provided_dlq_metadata_fields(
    redis_client: Redis,
) -> None:
    queue = RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.0,
        visibility_timeout=0.2,
        max_deliveries=3,
    )
    topic = "nack-custom-meta-topic"
    group = "nack-custom-meta-group"
    await queue.publish(topic, Message(payload={"k": "v"}, idempotency_key="meta-1"))

    consumer = queue.consume(topic, group)
    try:
        delivered = await asyncio.wait_for(anext(consumer), timeout=2.0)
        delivered.headers["dlq_source_topic"] = "caller-topic"
        delivered.headers["dlq_source_group"] = "caller-group"
        delivered.headers["dlq_delivery_count"] = "99"
        delivered.headers["dlq_failed_at"] = "2026-01-01T00:00:00Z"
        await queue.nack(delivered, requeue=False)
    finally:
        if isinstance(consumer, AsyncGenerator):
            await consumer.aclose()

    dlq_headers = await _read_single_dlq_headers(redis_client, f"{topic}.dlq")
    assert dlq_headers["dlq_source_topic"] == "caller-topic"
    assert dlq_headers["dlq_source_group"] == "caller-group"
    assert dlq_headers["dlq_delivery_count"] == "99"
    assert dlq_headers["dlq_failed_at"] == "2026-01-01T00:00:00Z"


@pytest.mark.asyncio
async def test_poison_max_deliveries_enriches_dlq_headers(
    redis_client: Redis,
) -> None:
    poison_reasons: list[str] = []
    queue = RedisStreamQueue(
        redis_client=redis_client,
        dedup_window=0.0,
        visibility_timeout=0.1,
        max_deliveries=2,
        dlq_suffix=".dlq",
    )
    queue.set_on_poison_routed(poison_reasons.append)
    topic = "poison-topic"
    group = "poison-group"
    msg = Message(
        payload={"poison": True},
        headers={"x-trace": "trace-poison-1"},
        idempotency_key="poison-1",
    )
    await queue.publish(topic, msg)

    consumer = queue.consume(topic, group)
    try:
        d1 = await asyncio.wait_for(anext(consumer), timeout=2.0)
        assert d1.headers["_delivery_count"] == "1"
        # Crash without ack/nack
        await asyncio.sleep(0.15)

        d2 = await asyncio.wait_for(anext(consumer), timeout=2.0)
        assert d2.headers["_delivery_count"] == "2"
        # Crash again without ack/nack
        await asyncio.sleep(0.15)

        # 3rd delivery exceeds max_deliveries=2 and routes to DLQ inside _process_delivery
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(consumer), timeout=0.35)
    finally:
        if isinstance(consumer, AsyncGenerator):
            await consumer.aclose()

    dlq_headers = await _read_single_dlq_headers(redis_client, f"{topic}.dlq")

    assert dlq_headers["dlq_reason"] == "poison_max_deliveries"
    assert dlq_headers["dlq_error_kind"] == "poison"
    assert dlq_headers["dlq_delivery_count"] == "3"
    assert dlq_headers["dlq_source_topic"] == topic
    assert dlq_headers["dlq_source_group"] == group
    assert dlq_headers["dlq_worker_id"] == "redis-queue-poison-guard"
    assert dlq_headers["dlq_failed_at"].endswith("Z")
    datetime.fromisoformat(dlq_headers["dlq_failed_at"])
    assert dlq_headers["x-trace"] == "trace-poison-1"
    assert "_delivery_count" not in dlq_headers
    assert not any(k.startswith("_redis_") for k in dlq_headers)

    pending_info = await redis_client.xpending(topic, group)
    assert pending_info["pending"] == 0
    assert poison_reasons == ["poison_max_deliveries"]
