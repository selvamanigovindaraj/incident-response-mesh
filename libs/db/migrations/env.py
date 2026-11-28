from __future__ import annotations

from alembic import context
from sqlalchemy import engine_from_config, pool

from db.migrate import resolve_sqlalchemy_url

config = context.config

if not config.get_main_option("sqlalchemy.url"):
    config.set_main_option("sqlalchemy.url", resolve_sqlalchemy_url())


def run_migrations_online() -> None:
    """Run migrations in 'online' mode using an engine built from config."""
    section = config.get_section(config.config_ini_section, {})
    connectable = engine_from_config(
        section,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=None)
        with context.begin_transaction():
            context.run_migrations()


run_migrations_online()
