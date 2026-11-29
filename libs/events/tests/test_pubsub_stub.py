from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from domain.incident import IncidentState, Severity
from ports.interfaces import Queue
from ports_testing.fakes import InMemoryQueue

from events import (
    TOPIC_ACTIONS_V1,
    TOPIC_ALERTS_V1,
    TOPIC_INCIDENTS_V1,
    ActionRequested,
    ActionResult,
    AlertReceived,
    ApprovalDecided,
    ApprovalRequested,
    EvidenceAttached,
    IncidentCreated,
    IncidentTransitioned,
    MeshEvent,
    format_utc_timestamp,
    topic_for_event,
    unwrap,
    wrap,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _ReceivedEnvelope:
    event: MeshEvent
    headers: dict[str, str]
    trace_context: dict[str, str]
    idempotency_key: str
    schema_version: str


class _StubPublisher:
    def __init__(self, queue: Queue) -> None:
        self._queue = queue

    async def publish_event(
        self,
        event: MeshEvent,
        *,
        trace_context: dict[str, str],
        idempotency_key: str | None = None,
    ) -> str:
        topic = topic_for_event(event)
        msg = wrap(
            event,
            trace_context=trace_context,
            idempotency_key=idempotency_key,
        )
        await self._queue.publish(topic, msg)
        return topic


class _StubConsumer:
    def __init__(self, queue: Queue, group: str) -> None:
        self._queue = queue
        self._group = group

    async def read_batch(self, topic: str, count: int) -> list[_ReceivedEnvelope]:
        received: list[_ReceivedEnvelope] = []
        stream = self._queue.consume(topic, self._group)
        try:
            for _ in range(count):
                msg = await anext(stream)
                event = unwrap(msg)
                await self._queue.ack(msg)
                received.append(
                    _ReceivedEnvelope(
                        event=event,
                        headers=dict(msg.headers),
                        trace_context=dict(msg.trace_context),
                        idempotency_key=msg.idempotency_key,
                        schema_version=msg.schema_version,
                    )
                )
        finally:
            if isinstance(stream, AsyncGenerator):
                await stream.aclose()
        return received


@pytest.mark.asyncio
async def test_stub_publisher_consumer_full_eight_event_lineage() -> None:
    queue = InMemoryQueue()
    assert isinstance(queue, Queue)
    publisher = _StubPublisher(queue)
    consumer = _StubConsumer(queue, group="mesh-test-group")
    trace = {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}

    chain: list[MeshEvent] = [
        AlertReceived(
            event_id="evt-1",
            incident_id="inc-42",
            causation_id="webhook-alert-99",
            produced_by="alert-ingestor",
            occurred_at=T0,
            alertname="HighErrorRate",
            namespace="victim",
            service="checkout",
            fingerprint="c" * 64,
            severity=Severity.SEV1,
            fired_at=T0,
            labels={"env": "prod"},
        ),
        IncidentCreated(
            event_id="evt-2",
            incident_id="inc-42",
            causation_id="evt-1",
            produced_by="incident-coordinator",
            occurred_at=T0 + timedelta(seconds=1),
            fingerprint="c" * 64,
            severity=Severity.SEV1,
            initial_state=IncidentState.DETECTED,
            source_alert_count=1,
        ),
        IncidentTransitioned(
            event_id="evt-3",
            incident_id="inc-42",
            causation_id="evt-2",
            produced_by="triage-agent",
            occurred_at=T0 + timedelta(seconds=2),
            from_state=IncidentState.DETECTED,
            to_state=IncidentState.TRIAGING,
            actor="triage-agent",
            lease_fence=1,
        ),
        EvidenceAttached(
            event_id="evt-4",
            incident_id="inc-42",
            causation_id="evt-3",
            produced_by="triage-agent",
            occurred_at=T0 + timedelta(seconds=3),
            ref_id="ev-42",
            kind="metrics",
            uri="blob://ev-42",
            summary="error rate 18%",
            collected_at=T0 + timedelta(seconds=3),
        ),
        ApprovalRequested(
            event_id="evt-5",
            incident_id="inc-42",
            causation_id="evt-4",
            produced_by="remediation-planner",
            occurred_at=T0 + timedelta(seconds=4),
            approval_id="apr-42",
            plan_id="plan-42",
            summary="Rollback checkout",
            actions=("kubectl rollout undo deploy/checkout -n victim",),
            requested_by="remediation-planner",
        ),
        ApprovalDecided(
            event_id="evt-6",
            incident_id="inc-42",
            causation_id="evt-5",
            produced_by="hitl-gateway",
            occurred_at=T0 + timedelta(seconds=5),
            approval_id="apr-42",
            plan_id="plan-42",
            approved=True,
            decided_by="oncall-alice",
            reason="Approved",
        ),
        ActionRequested(
            event_id="evt-7",
            incident_id="inc-42",
            causation_id="evt-6",
            produced_by="remediation-executor",
            occurred_at=T0 + timedelta(seconds=6),
            action_id="act-42",
            plan_id="plan-42",
            action="kubectl rollout undo deploy/checkout -n victim",
            target_namespace="victim",
            target_service="checkout",
            lease_fence=2,
        ),
        ActionResult(
            event_id="evt-8",
            incident_id="inc-42",
            causation_id="evt-7",
            produced_by="remediation-executor",
            occurred_at=T0 + timedelta(seconds=7),
            action_id="act-42",
            plan_id="plan-42",
            succeeded=True,
            summary="Rollback finished",
            output_ref="blob://act-42-log",
        ),
    ]

    published_topics = [
        await publisher.publish_event(event, trace_context=trace) for event in chain
    ]
    assert published_topics == [
        TOPIC_ALERTS_V1,
        TOPIC_INCIDENTS_V1,
        TOPIC_INCIDENTS_V1,
        TOPIC_INCIDENTS_V1,
        TOPIC_INCIDENTS_V1,
        TOPIC_INCIDENTS_V1,
        TOPIC_ACTIONS_V1,
        TOPIC_ACTIONS_V1,
    ]

    alerts = await consumer.read_batch(TOPIC_ALERTS_V1, 1)
    incidents = await consumer.read_batch(TOPIC_INCIDENTS_V1, 5)
    actions = await consumer.read_batch(TOPIC_ACTIONS_V1, 2)

    all_received = sorted(
        alerts + incidents + actions,
        key=lambda item: item.event.occurred_at,
    )
    assert [item.event for item in all_received] == chain

    # Verify trace_context, idempotency_key, routing headers, and unbroken lineage
    previous_id = "webhook-alert-99"
    for item in all_received:
        event = item.event
        assert item.trace_context == trace
        assert item.idempotency_key == event.event_id
        assert item.schema_version == event.schema_version == "1.0"
        assert event.incident_id == "inc-42"
        assert event.causation_id == previous_id
        assert item.headers["incident_id"] == "inc-42"
        assert item.headers["causation_id"] == previous_id
        assert item.headers["event_type"] == event.event_type
        assert item.headers["produced_by"] == event.produced_by
        assert item.headers["occurred_at"] == format_utc_timestamp(event.occurred_at)
        previous_id = event.event_id


@pytest.mark.asyncio
async def test_stub_publisher_idempotency_dedup_and_ack_prevents_redelivery() -> None:
    queue = InMemoryQueue(visibility_timeout=0.05, max_retries=1)
    publisher = _StubPublisher(queue)
    consumer = _StubConsumer(queue, group="dedup-ack-group")
    trace = {"traceparent": "00-11111111111111111111111111111111-2222222222222222-01"}

    alert = AlertReceived(
        event_id="evt-dup-1",
        incident_id="inc-99",
        causation_id="webhook-alert-1",
        produced_by="alert-ingestor",
        occurred_at=T0,
        alertname="HighLatency",
        namespace="victim",
        service="cart",
        fingerprint="d" * 64,
        severity=Severity.SEV2,
        fired_at=T0,
    )

    # Publishing the same event twice reuses event_id as idempotency_key and deduplicates
    topic_first = await publisher.publish_event(alert, trace_context=trace)
    topic_second = await publisher.publish_event(alert, trace_context=trace)
    assert topic_first == TOPIC_ALERTS_V1
    assert topic_second == TOPIC_ALERTS_V1

    received = await consumer.read_batch(TOPIC_ALERTS_V1, 1)
    assert len(received) == 1
    assert received[0].event == alert
    assert received[0].idempotency_key == "evt-dup-1"
    assert received[0].trace_context == trace

    # Wait past visibility_timeout: ack() must prevent redelivery and DLQ routing,
    # and deduplication must prevent a second copy from waiting on the topic.
    await asyncio.sleep(0.08)
    assert not queue.dlq[TOPIC_ALERTS_V1]

    stream = queue.consume(TOPIC_ALERTS_V1, "dedup-ack-group")
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(stream), timeout=0.05)
    finally:
        if isinstance(stream, AsyncGenerator):
            await stream.aclose()
