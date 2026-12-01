from __future__ import annotations

import getpass
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

from worker.dedup import dedup_key

if TYPE_CHECKING:
    from ports.interfaces import Queue
    from redis.asyncio import Redis

DEFAULT_TOPIC = "mesh.alerts.v1"
DEFAULT_GROUP = "mesh-workers"
DEFAULT_DLQ_SUFFIX = ".dlq"

DLQ_HEADER_PREFIX = "dlq_"
RETRY_HEADER_PREFIX = "x-retry-"
REPLAY_HEADER_PREFIXES = ("x-replay-", "x-replayed-")
_INTERNAL_HEADER_KEYS = frozenset(
    {"_delivery_count", "_receipt_handle", "_group", "_topic"}
)


def dlq_stream_name(topic: str, dlq_suffix: str = DEFAULT_DLQ_SUFFIX) -> str:
    """Return the dead-letter stream name for a topic."""
    return f"{topic}{dlq_suffix}"


def _default_operator() -> str:
    try:
        user = getpass.getuser()
        return user if user else "operator"
    except Exception:  # noqa: BLE001
        return "operator"


def _decode_str(raw: bytes | str) -> str:
    return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)


def _safe_json_dict(
    raw: str | None, *, fallback_key: str | None = None
) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return dict(parsed)
        return {fallback_key: parsed} if fallback_key else {}
    except (TypeError, json.JSONDecodeError):
        return {fallback_key: raw} if fallback_key else {}


class DLQEntry(BaseModel):
    """Structured representation of a single dead-letter stream entry."""

    model_config = ConfigDict(frozen=True)

    dlq_id: str
    topic: str
    dlq_stream: str
    idempotency_key: str
    schema_version: str = "1.0"
    payload: dict[str, Any] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    trace_context: dict[str, Any] = Field(default_factory=dict)

    @property
    def event_type(self) -> str:
        return str(self.payload.get("event_type", "unknown"))

    @property
    def reason(self) -> str:
        return self.headers.get("dlq_reason", "unknown")

    @property
    def error_kind(self) -> str:
        return self.headers.get("dlq_error_kind", "unknown")

    @property
    def error_type(self) -> str:
        return self.headers.get("dlq_error_type", "")

    @property
    def error_message(self) -> str:
        return self.headers.get("dlq_error_message", "")

    @property
    def node_name(self) -> str:
        return self.headers.get("dlq_node_name", "")

    @property
    def worker_id(self) -> str:
        return self.headers.get("dlq_worker_id", "")

    @property
    def delivery_count(self) -> str:
        return self.headers.get("dlq_delivery_count", "")

    @property
    def failed_at(self) -> str:
        return self.headers.get("dlq_failed_at", "")

    @property
    def replay_count(self) -> int:
        raw = self.headers.get("x-replay-count", "0")
        try:
            return int(raw)
        except ValueError:
            return 0

    @property
    def replay_lineage(self) -> str:
        return self.headers.get("x-replay-lineage", "")


class ReplayResult(BaseModel):
    """Result metadata returned after replaying a DLQ entry."""

    model_config = ConfigDict(frozen=True)

    dlq_id: str
    new_stream_id: str
    source_topic: str
    group: str
    idempotency_key: str
    deleted_from_dlq: bool
    replay_headers: dict[str, str]


@runtime_checkable
class DLQDepthProvider(Protocol):
    """Minimal DLQ read interface required by WorkerService for depth metrics."""

    async def depth(self, topic: str) -> int: ...


class InMemoryDLQStore:
    """In-memory DLQ depth provider for unit tests and memory queue mode."""

    def __init__(self, queue: Queue | None = None) -> None:
        self._queue = queue

    async def depth(self, topic: str) -> int:
        get_dlq = getattr(self._queue, "get_dlq", None)
        if callable(get_dlq):
            entries = get_dlq(topic)
            if isinstance(entries, list):
                return len(entries)
        return 0


class DLQStore:
    """Redis Streams dead-letter queue inspector and operator replay store."""

    def __init__(
        self,
        redis_client: Redis,
        *,
        dlq_suffix: str = DEFAULT_DLQ_SUFFIX,
        maxlen: int = 100000,
    ) -> None:
        self._redis = redis_client
        self._dlq_suffix = dlq_suffix
        self._maxlen = maxlen

    def _decode_entry(
        self,
        topic: str,
        dlq_stream: str,
        raw_id: bytes | str,
        raw_fields: dict[Any, Any],
    ) -> DLQEntry:
        entry_id = _decode_str(raw_id)
        decoded: dict[str, str] = {
            _decode_str(k): _decode_str(v) for k, v in raw_fields.items()
        }
        payload = _safe_json_dict(decoded.get("payload"), fallback_key="raw")
        raw_headers = _safe_json_dict(decoded.get("headers"))
        headers = {str(k): str(v) for k, v in raw_headers.items()}
        trace_context = _safe_json_dict(decoded.get("trace_context"))
        return DLQEntry(
            dlq_id=entry_id,
            topic=headers.get("dlq_source_topic") or topic,
            dlq_stream=dlq_stream,
            idempotency_key=decoded.get("idempotency_key", ""),
            schema_version=decoded.get("schema_version", "1.0"),
            payload=payload,
            headers=headers,
            trace_context=trace_context,
        )

    async def depth(self, topic: str) -> int:
        stream = dlq_stream_name(topic, self._dlq_suffix)
        return int(await self._redis.xlen(stream))

    async def list_entries(
        self,
        topic: str = DEFAULT_TOPIC,
        *,
        limit: int = 50,
    ) -> list[DLQEntry]:
        stream = dlq_stream_name(topic, self._dlq_suffix)
        rows = await self._redis.xrange(stream, min="-", max="+", count=limit)
        if not rows:
            return []
        entries: list[DLQEntry] = []
        for raw_id, raw_fields in rows:
            if raw_id is None or raw_fields is None:
                continue
            entries.append(self._decode_entry(topic, stream, raw_id, raw_fields))
        return entries

    async def inspect_entry(
        self,
        topic: str,
        dlq_id: str,
    ) -> DLQEntry | None:
        stream = dlq_stream_name(topic, self._dlq_suffix)
        rows = await self._redis.xrange(stream, min=dlq_id, max=dlq_id, count=1)
        if not rows:
            return None
        raw_id, raw_fields = rows[0]
        if raw_id is None or raw_fields is None:
            return None
        return self._decode_entry(topic, stream, raw_id, raw_fields)

    async def replay_entry(
        self,
        topic: str,
        dlq_id: str,
        *,
        group: str = DEFAULT_GROUP,
        keep: bool = False,
        replayed_by: str | None = None,
    ) -> ReplayResult:
        stream = dlq_stream_name(topic, self._dlq_suffix)
        entry = await self.inspect_entry(topic, dlq_id)
        if entry is None:
            raise KeyError(f"DLQ entry '{dlq_id}' not found in '{stream}'")

        source_topic = entry.headers.get("dlq_source_topic") or topic
        cleaned_headers: dict[str, str] = {
            k: v
            for k, v in entry.headers.items()
            if not k.startswith(DLQ_HEADER_PREFIX)
            and not k.startswith(RETRY_HEADER_PREFIX)
            and not k.startswith("_redis_")
            and k not in _INTERNAL_HEADER_KEYS
        }

        next_count = entry.replay_count + 1
        prev_lineage = entry.replay_lineage.strip()
        lineage = f"{prev_lineage},{dlq_id}" if prev_lineage else dlq_id
        operator = (
            replayed_by.strip()
            if replayed_by and replayed_by.strip()
            else _default_operator()
        )
        replayed_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")

        provenance: dict[str, str] = {
            "x-replay-of-dlq-id": dlq_id,
            "x-replayed-at": replayed_at,
            "x-replayed-by": operator,
            "x-replay-count": str(next_count),
            "x-replay-lineage": lineage,
        }
        cleaned_headers.update(provenance)

        # Clear stale producer dedup and consumer dedup ledger keys before XADD
        keys_to_clear: set[str] = set()
        if entry.idempotency_key:
            keys_to_clear.add(f"dedup:{source_topic}:{entry.idempotency_key}")
            keys_to_clear.add(dedup_key(group, entry.idempotency_key))
            source_group = entry.headers.get("dlq_source_group")
            if source_group:
                keys_to_clear.add(dedup_key(source_group, entry.idempotency_key))
        if keys_to_clear:
            await self._redis.delete(*sorted(keys_to_clear))

        fields = {
            "payload": json.dumps(entry.payload),
            "headers": json.dumps(cleaned_headers),
            "trace_context": json.dumps(entry.trace_context),
            "idempotency_key": entry.idempotency_key,
            "schema_version": entry.schema_version,
        }
        raw_new_id = await self._redis.xadd(
            source_topic,
            fields,  # type: ignore[arg-type]
            maxlen=self._maxlen,
            approximate=True,
        )
        new_stream_id = _decode_str(raw_new_id)

        deleted = False
        if not keep:
            deleted = bool(await self._redis.xdel(stream, dlq_id))

        return ReplayResult(
            dlq_id=dlq_id,
            new_stream_id=new_stream_id,
            source_topic=source_topic,
            group=group,
            idempotency_key=entry.idempotency_key,
            deleted_from_dlq=deleted,
            replay_headers=provenance,
        )
