from __future__ import annotations

import logging
import os

import uvicorn

from ingestor.app import create_app


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    host = os.environ.get("INGESTOR_LISTEN_HOST", "0.0.0.0")
    port = int(os.environ.get("INGESTOR_LISTEN_PORT", "8080"))
    uvicorn.run(create_app(), host=host, port=port)


if __name__ == "__main__":
    main()
