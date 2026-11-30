"""Runnable demo of libs/runtime against Alembic-migrated PostgreSQL.

Prerequisites:
    make deps-up && make db-migrate
"""

from __future__ import annotations

import asyncio
import uuid

from config.settings import AppSettings, PostgresSettings, RuntimeSettings

from runtime import GraphRegistry, GraphRunner


async def main() -> None:
    settings = AppSettings(
        service_name="runtime-demo",
        postgres=PostgresSettings(dsn="POSTGRES_DSN"),  # type: ignore[arg-type]
        runtime=RuntimeSettings(
            graphs={
                "toy": "runtime.examples.toy_graph:build_toy_graph",
                "toy_approval": "runtime.examples.toy_graph:build_toy_approval_graph",
            }
        ),
    )
    registry = GraphRegistry.from_settings(settings)
    incident_id = f"demo-{uuid.uuid4().hex[:8]}"

    runner = await GraphRunner.from_settings(settings, registry)
    async with runner:
        print(f"=== 1. Running 3-node toy graph for incident {incident_id} ===")
        result = await runner.run(
            incident_id,
            "toy",
            {"incident_summary": "frontend-proxy crashlooping in victim"},
        )
        print(result.model_dump_json(indent=2))

        print(
            f"\n=== 2. Running approval graph (interrupt + resume) for {incident_id} ==="
        )
        paused = await runner.run(
            incident_id,
            "toy_approval",
            {"target": "victim/frontend-proxy"},
        )
        print("Paused:", paused.status, paused.interrupts)

        resumed = await runner.resume(
            incident_id,
            "toy_approval",
            resume_value={"approved": True, "by": "sre-oncall"},
        )
        print("Resumed:", resumed.status, resumed.final_state)


if __name__ == "__main__":
    asyncio.run(main())
