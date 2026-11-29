FROM python:3.12-slim

RUN apt-get update \
    && apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY config/env ./config/env
COPY libs ./libs
COPY services/ingestor ./services/ingestor

RUN pip install --no-cache-dir uv \
    && uv sync --frozen --no-dev --package ingestor \
    && chown -R 10001:10001 /app

USER 10001:10001
EXPOSE 8080

ENTRYPOINT ["/app/.venv/bin/python", "-m", "ingestor.main"]
