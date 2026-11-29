from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path
from typing import TYPE_CHECKING

from alembic import command
from alembic.config import Config
from config.settings import AppSettings, load_settings

if TYPE_CHECKING:
    from ports.interfaces import SecretStore

_PACKAGE_ROOT = Path(__file__).resolve().parent.parent
_ALEMBIC_INI = _PACKAGE_ROOT / "alembic.ini"
_MIGRATIONS_DIR = _PACKAGE_ROOT / "migrations"


class _EnvSecretStore:
    """Minimal SecretStore backed by os.environ (avoids depending on libs/adapters)."""

    async def get(self, key: str) -> str:
        try:
            return os.environ[key]
        except KeyError as exc:
            raise KeyError(f"Secret '{key}' not found in environment") from exc


def normalize_sqlalchemy_url(dsn: str) -> str:
    """Ensure libpq PostgreSQL URLs use the psycopg v3 SQLAlchemy dialect."""
    if dsn.startswith("postgresql+psycopg://"):
        return dsn
    if dsn.startswith("postgresql://"):
        return "postgresql+psycopg://" + dsn.removeprefix("postgresql://")
    if dsn.startswith("postgres://"):
        return "postgresql+psycopg://" + dsn.removeprefix("postgres://")
    return dsn


def resolve_sqlalchemy_url(
    settings: AppSettings | None = None,
    store: SecretStore | None = None,
) -> str:
    """Resolve AppSettings.postgres.dsn via SecretStore and normalize for SQLAlchemy."""
    resolved_settings = settings or load_settings("db-migrate")
    if resolved_settings.postgres.dsn is None:
        raise RuntimeError(
            "postgres.dsn is not configured; set POSTGRES__DSN to a secret key name"
        )
    secret_store: SecretStore = store or _EnvSecretStore()
    raw_dsn = asyncio.run(resolved_settings.postgres.dsn.resolve(secret_store))
    return normalize_sqlalchemy_url(raw_dsn)


def get_alembic_config(sqlalchemy_url: str | None = None) -> Config:
    """Build an Alembic Config anchored to libs/db regardless of current working dir."""
    cfg = Config(str(_ALEMBIC_INI))
    cfg.set_main_option("script_location", str(_MIGRATIONS_DIR))
    url = (
        normalize_sqlalchemy_url(sqlalchemy_url)
        if sqlalchemy_url is not None
        else resolve_sqlalchemy_url()
    )
    cfg.set_main_option("sqlalchemy.url", url)
    return cfg


def upgrade_head(dsn: str | None = None) -> None:
    """Apply all pending Alembic migrations up to head."""
    cfg = get_alembic_config(sqlalchemy_url=dsn)
    command.upgrade(cfg, "head")


def downgrade_base(dsn: str | None = None) -> None:
    """Revert all Alembic migrations back to base."""
    cfg = get_alembic_config(sqlalchemy_url=dsn)
    command.downgrade(cfg, "base")


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for running Alembic operations via libs/config."""
    parser = argparse.ArgumentParser(description="IRM database migration runner")
    parser.add_argument(
        "action",
        nargs="?",
        default="upgrade",
        choices=("upgrade", "downgrade", "current", "heads"),
        help="Migration command to execute (default: upgrade)",
    )
    args = parser.parse_args(argv)

    cfg = get_alembic_config()
    if args.action == "upgrade":
        command.upgrade(cfg, "head")
    elif args.action == "downgrade":
        command.downgrade(cfg, "base")
    elif args.action == "current":
        command.current(cfg)
    elif args.action == "heads":
        command.heads(cfg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
