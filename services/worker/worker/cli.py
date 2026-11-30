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


async def list_workers_from_redis(redis_url: str) -> list[HeartbeatRecord]:
    """Query active worker heartbeat records from Redis."""
    client = Redis.from_url(redis_url)
    try:
        store = RedisHeartbeatStore(client)
        return await store.list_workers()
    finally:
        await client.aclose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mesh",
        description="Incident Response Mesh operator CLI",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    workers_parser = subparsers.add_parser(
        "workers", help="Inspect and manage mesh worker replicas"
    )
    workers_sub = workers_parser.add_subparsers(dest="workers_command", required=True)

    ls_parser = workers_sub.add_parser("ls", help="List live worker heartbeats")
    ls_parser.add_argument(
        "--redis-url",
        default=None,
        help="Redis URL (defaults to QUEUE__REDIS_URL / REDIS_URL / localhost)",
    )
    ls_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON array instead of a table",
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

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
