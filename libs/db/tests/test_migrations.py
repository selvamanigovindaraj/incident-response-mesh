from __future__ import annotations

import os

import psycopg
import pytest
from alembic.script import ScriptDirectory
from config.settings import AppSettings

from db.migrate import (
    downgrade_base,
    get_alembic_config,
    main,
    normalize_sqlalchemy_url,
    resolve_sqlalchemy_url,
    upgrade_head,
)

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


class _FakeSecretStore:
    def __init__(self, values: dict[str, str]) -> None:
        self._values = values

    async def get(self, key: str) -> str:
        return self._values[key]


def test_normalize_sqlalchemy_url_rewrites_libpq_schemes() -> None:
    assert (
        normalize_sqlalchemy_url("postgresql://u:p@localhost:5432/db")
        == "postgresql+psycopg://u:p@localhost:5432/db"
    )
    assert (
        normalize_sqlalchemy_url("postgres://u:p@localhost:5432/db")
        == "postgresql+psycopg://u:p@localhost:5432/db"
    )
    assert (
        normalize_sqlalchemy_url("postgresql+psycopg://u:p@localhost:5432/db")
        == "postgresql+psycopg://u:p@localhost:5432/db"
    )


def test_resolve_sqlalchemy_url_uses_secret_store() -> None:
    settings = AppSettings(
        service_name="db-test",
        postgres={"dsn": "TEST_DB_DSN"},
    )
    store = _FakeSecretStore({"TEST_DB_DSN": "postgresql://u:p@host:5432/db"})
    assert (
        resolve_sqlalchemy_url(settings=settings, store=store)
        == "postgresql+psycopg://u:p@host:5432/db"
    )


def test_resolve_sqlalchemy_url_raises_when_dsn_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.delenv("POSTGRES__DSN", raising=False)
    settings = AppSettings(service_name="db-test")
    with pytest.raises(RuntimeError, match="postgres.dsn"):
        resolve_sqlalchemy_url(settings=settings)


def test_resolve_sqlalchemy_url_reads_env_by_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("POSTGRES__DSN", "MY_CUSTOM_DSN")
    monkeypatch.setenv("MY_CUSTOM_DSN", "postgresql://u:p@localhost:5432/irm_db")
    assert resolve_sqlalchemy_url() == "postgresql+psycopg://u:p@localhost:5432/irm_db"


def test_alembic_has_single_head() -> None:
    cfg = get_alembic_config(normalize_sqlalchemy_url(POSTGRES_DSN))
    script = ScriptDirectory.from_config(cfg)
    heads = script.get_heads()
    assert len(heads) == 1
    assert heads[0] == "0002_langgraph_checkpoints"


def test_upgrade_downgrade_upgrade_and_pgvector_query() -> None:
    # Start from a clean migrated state, test full downgrade, then re-upgrade
    upgrade_head(POSTGRES_DSN)
    downgrade_base(POSTGRES_DSN)

    with psycopg.connect(POSTGRES_DSN) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name IN ('audit', 'checkpoint', 'memory');"
        )
        assert cur.fetchall() == []

    upgrade_head(POSTGRES_DSN)

    with psycopg.connect(POSTGRES_DSN) as conn, conn.cursor() as cur:
        # Verify pgvector extension is installed and functional
        cur.execute("SELECT extname FROM pg_extension WHERE extname = 'vector';")
        assert cur.fetchone() == ("vector",)

        cur.execute("SELECT '[1,2,3]'::vector <-> '[4,5,6]'::vector;")
        dist_row = cur.fetchone()
        assert dist_row is not None
        assert float(dist_row[0]) > 5.0

        # Verify all three schemas exist
        cur.execute(
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name IN ('audit', 'checkpoint', 'memory') "
            "ORDER BY schema_name;"
        )
        assert [row[0] for row in cur.fetchall()] == ["audit", "checkpoint", "memory"]

        # Verify all 4 LangGraph checkpoint tables exist in schema checkpoint and not in public
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'checkpoint' ORDER BY table_name;"
        )
        assert [row[0] for row in cur.fetchall()] == [
            "checkpoint_blobs",
            "checkpoint_migrations",
            "checkpoint_writes",
            "checkpoints",
        ]
        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_name LIKE 'checkpoint%';"
        )
        assert cur.fetchall() == []

        # Verify audit.audit_events table exists and accepts inserts
        cur.execute(
            "INSERT INTO audit.audit_events (payload) VALUES (%s) RETURNING seq;",
            ('{"event": "migration_smoke"}',),
        )
        seq_row = cur.fetchone()
        assert seq_row is not None
        assert int(seq_row[0]) >= 1
        cur.execute("TRUNCATE TABLE audit.audit_events RESTART IDENTITY;")
        conn.commit()


def test_cli_upgrade_and_current(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES__DSN", "CLI_TEST_DSN")
    monkeypatch.setenv("CLI_TEST_DSN", POSTGRES_DSN)
    assert main(["upgrade"]) == 0
    assert main(["current"]) == 0
    assert main(["heads"]) == 0
