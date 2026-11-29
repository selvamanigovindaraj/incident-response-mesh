from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from adapters.registry import AdapterRegistry
from config.settings import (
    AppSettings,
    IngestorSettings,
    LocksSettings,
    PostgresSettings,
    QueueSettings,
)
from domain import Severity
from events import TOPIC_ALERTS_V1, AlertReceived, unwrap
from prometheus_client import CollectorRegistry
from redis.asyncio import Redis

from ingestor.app import create_app

FIXTURES_DIR = (
    Path(__file__).resolve().parents[2]
    / "scenario-runner"
    / "tests"
    / "fixtures"
    / "alerts"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
TEST_TOKEN = "redis-integration-token-456"


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client: Redis = Redis.from_url(REDIS_URL)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest_asyncio.fixture
async def live_ingestor(
    monkeypatch: pytest.MonkeyPatch,
    redis_client: Redis,
) -> AsyncIterator[tuple[httpx.AsyncClient, AdapterRegistry, Redis]]:
    monkeypatch.setenv("INGESTOR_WEBHOOK_TOKEN", TEST_TOKEN)
    settings = AppSettings(
        service_name="ingestor",
        queue=QueueSettings(
            backend="redis",
            redis_url=REDIS_URL,
            dedup_window_seconds=300.0,
        ),
        locks=LocksSettings(backend="redis", redis_url=REDIS_URL),
        postgres=PostgresSettings(dsn=None),
        ingestor=IngestorSettings.model_validate(
            {"webhook_token": "INGESTOR_WEBHOOK_TOKEN"}
        ),
    )
    adapter_registry = AdapterRegistry(settings)
    app = create_app(
        settings,
        registry=adapter_registry,
        metrics_registry=CollectorRegistry(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            yield client, adapter_registry, redis_client


@pytest.mark.asyncio
async def test_all_03_fixtures_publish_alert_received_on_real_redis(
    live_ingestor: tuple[httpx.AsyncClient, AdapterRegistry, Redis],
) -> None:
    client, adapter_registry, redis_client = live_ingestor
    fixture_files = sorted(FIXTURES_DIR.glob("*.json"))
    assert len(fixture_files) >= 1

    # Readiness check against live Redis
    ready = await client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready"}

    expected_firing = 0
    for fixture_path in fixture_files:
        raw_text = fixture_path.read_text(encoding="utf-8")
        raw_payload = json.loads(raw_text)
        firing_in_file = sum(
            1 for a in raw_payload["alerts"] if a.get("status") == "firing"
        )
        expected_firing += firing_in_file

        resp = await client.post(
            "/webhook/alertmanager",
            content=raw_text,
            headers={
                "Authorization": f"Bearer {TEST_TOKEN}",
                "Content-Type": "application/json",
            },
        )
        assert resp.status_code == 200
        assert resp.json()["accepted"] == firing_in_file

    # 1. Inspect raw Redis stream entries directly
    entries = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert entries is not None
    assert len(entries) == expected_firing
    for _stream_id, raw_fields in entries:
        assert raw_fields is not None
        decoded_fields = {
            (k.decode() if isinstance(k, bytes) else k): (
                v.decode() if isinstance(v, bytes) else v
            )
            for k, v in raw_fields.items()
        }
        payload_dict = json.loads(decoded_fields["payload"])
        assert payload_dict["event_type"] == "AlertReceived"
        assert decoded_fields["idempotency_key"].startswith(payload_dict["fingerprint"])

    # 2. Consume through RedisStreamQueue and unwrap via libs/events
    queue = adapter_registry.get_queue()
    consumed: list[AlertReceived] = []

    async def _drain() -> None:
        async for msg in queue.consume(TOPIC_ALERTS_V1, group="test-ingestor-e2e"):
            event = unwrap(msg)
            assert isinstance(event, AlertReceived)
            consumed.append(event)
            await queue.ack(msg)
            if len(consumed) >= expected_firing:
                break

    await asyncio.wait_for(_drain(), timeout=5.0)
    assert len(consumed) == expected_firing

    by_alertname = {ev.alertname: ev for ev in consumed}
    assert by_alertname["KubeDeploymentReplicasMismatch"].service == "frontend-proxy"
    assert by_alertname["KubeDeploymentReplicasMismatch"].severity == Severity.SEV3
    assert by_alertname["KubePodCrashLooping"].service == "fraud-detection"
    assert by_alertname["KubePodCrashLooping"].severity == Severity.SEV1


@pytest.mark.asyncio
async def test_duplicate_webhook_delivery_publishes_once_on_real_redis(
    live_ingestor: tuple[httpx.AsyncClient, AdapterRegistry, Redis],
) -> None:
    client, _adapter_registry, redis_client = live_ingestor
    fixture_path = FIXTURES_DIR / "KubeDeploymentReplicasMismatch.json"
    raw_text = fixture_path.read_text(encoding="utf-8")
    headers = {
        "Authorization": f"Bearer {TEST_TOKEN}",
        "Content-Type": "application/json",
    }

    # First delivery
    resp1 = await client.post(
        "/webhook/alertmanager", content=raw_text, headers=headers
    )
    assert resp1.status_code == 200
    assert resp1.json()["accepted"] == 2

    # Identical second delivery
    resp2 = await client.post(
        "/webhook/alertmanager", content=raw_text, headers=headers
    )
    assert resp2.status_code == 200

    # Delivery with different groupKey but identical alert fingerprint + startsAt
    modified = json.loads(raw_text)
    modified["groupKey"] = '{}:{namespace="victim",retry="2"}'
    resp3 = await client.post("/webhook/alertmanager", json=modified, headers=headers)
    assert resp3.status_code == 200

    entries = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert entries is not None
    assert len(entries) == 2

    # Same alert with a new startsAt IS a new firing instance and publishes 1 more event
    new_instance = json.loads(raw_text)
    new_instance["alerts"] = [new_instance["alerts"][0]]
    new_instance["alerts"][0]["startsAt"] = "2026-09-02T05:00:00.000Z"
    resp4 = await client.post(
        "/webhook/alertmanager", json=new_instance, headers=headers
    )
    assert resp4.status_code == 200

    entries_after = await redis_client.xrange(TOPIC_ALERTS_V1, min="-", max="+")
    assert entries_after is not None
    assert len(entries_after) == 3
