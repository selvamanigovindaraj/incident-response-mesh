from __future__ import annotations

import os

import psycopg
from db.migrate import upgrade_head
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


def test_alembic_checkpoint_schema_matches_langgraph_migrations() -> None:
    upgrade_head(POSTGRES_DSN)

    expected_max_version = len(AsyncPostgresSaver.MIGRATIONS) - 1
    with psycopg.connect(POSTGRES_DSN) as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(v), COUNT(*) FROM checkpoint.checkpoint_migrations;")
        row = cur.fetchone()
        assert row is not None
        assert row[0] == expected_max_version
        assert row[1] == len(AsyncPostgresSaver.MIGRATIONS)

        cur.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'checkpoint' ORDER BY table_name;"
        )
        assert [r[0] for r in cur.fetchall()] == [
            "checkpoint_blobs",
            "checkpoint_migrations",
            "checkpoint_writes",
            "checkpoints",
        ]

        cur.execute(
            "SELECT data_type, is_nullable, column_default "
            "FROM information_schema.columns "
            "WHERE table_schema = 'checkpoint' "
            "  AND table_name = 'checkpoint_writes' "
            "  AND column_name = 'task_path';"
        )
        task_path_col = cur.fetchone()
        assert task_path_col is not None
        assert task_path_col[0] == "text"
        assert task_path_col[1] == "NO"

        cur.execute(
            "SELECT is_nullable FROM information_schema.columns "
            "WHERE table_schema = 'checkpoint' "
            "  AND table_name = 'checkpoint_blobs' "
            "  AND column_name = 'blob';"
        )
        blob_col = cur.fetchone()
        assert blob_col == ("YES",)

        cur.execute(
            "SELECT indexname FROM pg_indexes "
            "WHERE schemaname = 'checkpoint' "
            "  AND indexname IN ("
            "      'checkpoints_thread_id_idx',"
            "      'checkpoint_blobs_thread_id_idx',"
            "      'checkpoint_writes_thread_id_idx'"
            "  ) "
            "ORDER BY indexname;"
        )
        assert [r[0] for r in cur.fetchall()] == [
            "checkpoint_blobs_thread_id_idx",
            "checkpoint_writes_thread_id_idx",
            "checkpoints_thread_id_idx",
        ]
