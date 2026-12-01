from __future__ import annotations

import asyncio
import logging
import os
import signal

from config.settings import load_settings

from worker.service import WorkerService


async def run_worker() -> None:
    """Load settings, register OS signal handlers, and run WorkerService until exit."""
    settings = load_settings("worker")
    service = WorkerService(settings)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, service.request_shutdown)
        except NotImplementedError:  # pragma: no cover - non-POSIX fallback
            signal.signal(sig, lambda *_args: service.request_shutdown())

    await service.run_forever()


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
