from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis

from worker.dlq import (
    DEFAULT_DLQ_SUFFIX,
    DEFAULT_GROUP,
    DEFAULT_TOPIC,
    DLQEntry,
    DLQStore,
    ReplayResult,
)
from worker.heartbeat import HeartbeatRecord, RedisHeartbeatStore

DEFAULT_REDIS_URL = "redis://localhost:6379/0"


def resolve_redis_url(explicit: str | None = None) -> str:
    """Resolve Redis URL from CLI flag, QUEUE__REDIS_URL, REDIS_URL, or localhost default."""
    if explicit:
        return explicit
    return (
        os.environ.get("QUEUE__REDIS_URL")
        or os.environ.get("REDIS_URL")
        or DEFAULT_REDIS_URL
    )


def resolve_dlq_suffix(explicit: str | None = None) -> str:
    """Resolve DLQ stream suffix from explicit arg, WORKER__DLQ_SUFFIX, or default."""
    if explicit:
        return explicit
    return os.environ.get("WORKER__DLQ_SUFFIX") or DEFAULT_DLQ_SUFFIX


def _age_seconds(record: HeartbeatRecord, now: datetime) -> float:
    last_seen = record.last_seen
    if last_seen.tzinfo is None:
        last_seen = last_seen.replace(tzinfo=UTC)
    return max(0.0, (now - last_seen.astimezone(UTC)).total_seconds())


def format_workers_table(
    records: Sequence[HeartbeatRecord],
    *,
    now: datetime | None = None,
) -> str:
    """Render live worker heartbeats as a human-readable aligned table."""
    if not records:
        return "No active workers found."

    ref_now = now if now is not None else datetime.now(UTC)
    headers = ("WORKER_ID", "TOPIC", "GROUP", "ACTIVE", "CAP", "LAST_SEEN", "AGE_S")
    rows: list[tuple[str, ...]] = []
    for rec in records:
        last_seen_utc = (
            rec.last_seen.astimezone(UTC)
            if rec.last_seen.tzinfo is not None
            else rec.last_seen.replace(tzinfo=UTC)
        )
        age = _age_seconds(rec, ref_now)
        rows.append(
            (
                rec.worker_id,
                rec.topic,
                rec.group,
                str(rec.active_runs),
                str(rec.max_concurrency),
                last_seen_utc.isoformat().replace("+00:00", "Z"),
                f"{age:.1f}",
            )
        )

    widths = [
        max(len(headers[i]), *(len(row[i]) for row in rows))
        for i in range(len(headers))
    ]
    lines = ["  ".join(headers[i].ljust(widths[i]) for i in range(len(headers)))]
    for row in rows:
        lines.append("  ".join(row[i].ljust(widths[i]) for i in range(len(headers))))
    return "\n".join(lines)


def format_workers_json(
    records: Sequence[HeartbeatRecord],
    *,
    now: datetime | None = None,
) -> str:
    """Render live worker heartbeats as a JSON array."""
    ref_now = now if now is not None else datetime.now(UTC)
    payload: list[dict[str, Any]] = []
    for rec in records:
        item = rec.model_dump(mode="json")
        item["age_s"] = round(_age_seconds(rec, ref_now), 2)
        payload.append(item)
    return json.dumps(payload, indent=2)


def format_dlq_table(entries: Sequence[DLQEntry]) -> str:
    """Render DLQ entries as a human-readable aligned table."""
    if not entries:
        return "No DLQ entries found."

    headers = (
        "DLQ_ID",
        "EVENT_TYPE",
        "IDEMPOTENCY_KEY",
        "REASON",
        "ERROR_KIND",
        "DELIVERIES",
        "REPLAYS",
        "FAILED_AT",
    )
    rows: list[tuple[str, ...]] = []
    for entry in entries:
        rows.append(
            (
                entry.dlq_id,
                entry.event_type,
                entry.idempotency_key,
                entry.reason,
                entry.error_kind,
                entry.delivery_count or "-",
                str(entry.replay_count),
                entry.failed_at or "-",
            )
        )

    widths = [
        max(len(headers[i]), *(len(row[i]) for row in rows))
        for i in range(len(headers))
    ]
    lines = ["  ".join(headers[i].ljust(widths[i]) for i in range(len(headers)))]
    for row in rows:
        lines.append("  ".join(row[i].ljust(widths[i]) for i in range(len(headers))))
    return "\n".join(lines)


def format_dlq_json(entries: Sequence[DLQEntry]) -> str:
    """Render DLQ entries as a JSON array."""
    payload = [entry.model_dump(mode="json") for entry in entries]
    return json.dumps(payload, indent=2)


def format_dlq_entry(entry: DLQEntry) -> str:
    """Render a single DLQ entry as structured JSON for operator inspection."""
    return json.dumps(entry.model_dump(mode="json"), indent=2)


def format_replay_result(result: ReplayResult, *, as_json: bool = False) -> str:
    """Render a DLQ replay result as JSON or a concise operator summary."""
    if as_json:
        return json.dumps(result.model_dump(mode="json"), indent=2)
    replay_count = result.replay_headers.get("x-replay-count", "1")
    replayed_by = result.replay_headers.get("x-replayed-by", "operator")
    action = "removed from DLQ" if result.deleted_from_dlq else "kept in DLQ"
    return (
        f"Replayed {result.dlq_id} -> {result.new_stream_id} "
        f"on {result.source_topic} (group={result.group}, "
        f"replay_count={replay_count}, by={replayed_by}, {action})"
    )


async def list_workers_from_redis(redis_url: str) -> list[HeartbeatRecord]:
    """Query active worker heartbeat records from Redis."""
    client = Redis.from_url(redis_url)
    try:
        store = RedisHeartbeatStore(client)
        return await store.list_workers()
    finally:
        await client.aclose()


async def list_dlq_from_redis(
    redis_url: str,
    *,
    topic: str = DEFAULT_TOPIC,
    limit: int = 50,
    dlq_suffix: str | None = None,
) -> list[DLQEntry]:
    """List DLQ entries from Redis for the given source topic."""
    client = Redis.from_url(redis_url)
    try:
        store = DLQStore(client, dlq_suffix=resolve_dlq_suffix(dlq_suffix))
        return await store.list_entries(topic, limit=limit)
    finally:
        await client.aclose()


async def inspect_dlq_from_redis(
    redis_url: str,
    *,
    topic: str = DEFAULT_TOPIC,
    dlq_id: str,
    dlq_suffix: str | None = None,
) -> DLQEntry | None:
    """Inspect a single DLQ entry by stream ID from Redis."""
    client = Redis.from_url(redis_url)
    try:
        store = DLQStore(client, dlq_suffix=resolve_dlq_suffix(dlq_suffix))
        return await store.inspect_entry(topic, dlq_id)
    finally:
        await client.aclose()


async def replay_dlq_from_redis(
    redis_url: str,
    *,
    topic: str = DEFAULT_TOPIC,
    dlq_id: str,
    group: str = DEFAULT_GROUP,
    keep: bool = False,
    replayed_by: str | None = None,
    dlq_suffix: str | None = None,
) -> ReplayResult:
    """Replay a DLQ entry back onto its source stream in Redis."""
    client = Redis.from_url(redis_url)
    try:
        store = DLQStore(client, dlq_suffix=resolve_dlq_suffix(dlq_suffix))
        return await store.replay_entry(
            topic,
            dlq_id,
            group=group,
            keep=keep,
            replayed_by=replayed_by,
        )
    finally:
        await client.aclose()


def build_parser() -> argparse.ArgumentParser:
    default_topic = os.environ.get("WORKER__TOPIC", DEFAULT_TOPIC)
    default_group = os.environ.get("WORKER__CONSUMER_GROUP", DEFAULT_GROUP)

    parser = argparse.ArgumentParser(
        prog="mesh",
        description="Incident Response Mesh operator CLI",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # mesh workers ...
    workers_parser = subparsers.add_parser(
        "workers", help="Inspect and manage mesh worker replicas"
    )
    workers_sub = workers_parser.add_subparsers(dest="workers_command", required=True)

    workers_ls = workers_sub.add_parser("ls", help="List live worker heartbeats")
    workers_ls.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (defaults to QUEUE__REDIS_URL / REDIS_URL / localhost)",
    )
    workers_ls.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON array instead of a table",
    )

    # mesh dlq ...
    dlq_parser = subparsers.add_parser(
        "dlq", help="Inspect and replay dead-letter queue entries"
    )
    dlq_sub = dlq_parser.add_subparsers(dest="dlq_command", required=True)

    dlq_ls = dlq_sub.add_parser("ls", help="List entries in the dead-letter stream")
    dlq_ls.add_argument(
        "--topic",
        default=default_topic,
        help=f"Source stream topic (default: {default_topic})",
    )
    dlq_ls.add_argument(
        "--limit",
        type=int,
        default=50,
        help="Maximum number of entries to list (default: 50)",
    )
    dlq_ls.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (defaults to QUEUE__REDIS_URL / REDIS_URL / localhost)",
    )
    dlq_ls.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON array instead of a table",
    )

    dlq_inspect = dlq_sub.add_parser(
        "inspect", help="Inspect a specific DLQ entry by stream ID"
    )
    dlq_inspect.add_argument("dlq_id", help="Redis stream ID of the DLQ entry")
    dlq_inspect.add_argument(
        "--topic",
        default=default_topic,
        help=f"Source stream topic (default: {default_topic})",
    )
    dlq_inspect.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (defaults to QUEUE__REDIS_URL / REDIS_URL / localhost)",
    )

    dlq_replay = dlq_sub.add_parser(
        "replay", help="Replay a DLQ entry back onto its source stream"
    )
    dlq_replay.add_argument("dlq_id", help="Redis stream ID of the DLQ entry")
    dlq_replay.add_argument(
        "--topic",
        default=default_topic,
        help=f"Source stream topic (default: {default_topic})",
    )
    dlq_replay.add_argument(
        "--group",
        default=default_group,
        help=f"Consumer group whose dedup key will be cleared (default: {default_group})",
    )
    dlq_replay.add_argument(
        "--keep",
        action="store_true",
        help="Keep the original entry in the DLQ stream instead of deleting it",
    )
    dlq_replay.add_argument(
        "--replayed-by",
        default=None,
        help="Operator identifier recorded in x-replayed-by header",
    )
    dlq_replay.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (defaults to QUEUE__REDIS_URL / REDIS_URL / localhost)",
    )
    dlq_replay.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output replay result as JSON",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "workers" and args.workers_command == "ls":
        redis_url = resolve_redis_url(args.redis_url)
        try:
            records = asyncio.run(list_workers_from_redis(redis_url))
        except Exception as exc:  # noqa: BLE001
            print(f"Error querying Redis at {redis_url}: {exc}", file=sys.stderr)
            return 1

        if args.as_json:
            print(format_workers_json(records))
        else:
            print(format_workers_table(records))
        return 0

    if args.command == "dlq":
        redis_url = resolve_redis_url(args.redis_url)
        if args.dlq_command == "ls":
            try:
                entries = asyncio.run(
                    list_dlq_from_redis(redis_url, topic=args.topic, limit=args.limit)
                )
            except Exception as exc:  # noqa: BLE001
                print(f"Error querying DLQ at {redis_url}: {exc}", file=sys.stderr)
                return 1
            if args.as_json:
                print(format_dlq_json(entries))
            else:
                print(format_dlq_table(entries))
            return 0

        if args.dlq_command == "inspect":
            try:
                entry = asyncio.run(
                    inspect_dlq_from_redis(
                        redis_url, topic=args.topic, dlq_id=args.dlq_id
                    )
                )
            except Exception as exc:  # noqa: BLE001
                print(f"Error inspecting DLQ at {redis_url}: {exc}", file=sys.stderr)
                return 1
            if entry is None:
                print(
                    f"DLQ entry '{args.dlq_id}' not found on topic '{args.topic}'.",
                    file=sys.stderr,
                )
                return 1
            print(format_dlq_entry(entry))
            return 0

        if args.dlq_command == "replay":
            try:
                result = asyncio.run(
                    replay_dlq_from_redis(
                        redis_url,
                        topic=args.topic,
                        dlq_id=args.dlq_id,
                        group=args.group,
                        keep=args.keep,
                        replayed_by=args.replayed_by,
                    )
                )
            except KeyError as exc:
                print(str(exc), file=sys.stderr)
                return 1
            except Exception as exc:  # noqa: BLE001
                print(
                    f"Error replaying DLQ entry at {redis_url}: {exc}", file=sys.stderr
                )
                return 1
            print(format_replay_result(result, as_json=args.as_json))
            return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
