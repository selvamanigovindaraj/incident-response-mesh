"""LangGraph PostgreSQL checkpointer tables in the checkpoint schema.

Revision ID: 0002_langgraph_checkpoints
Revises: 0001_initial_backbone
Create Date: 2026-11-29 00:00:00+00:00

Mirrors langgraph-checkpoint-postgres==3.2.1 AsyncPostgresSaver.MIGRATIONS (0..9)
with explicit ``checkpoint.`` schema qualification and transactional index creation.
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0002_langgraph_checkpoints"
down_revision: str | Sequence[str] | None = "0001_initial_backbone"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS checkpoint.checkpoint_migrations (
            v INTEGER PRIMARY KEY
        );
        """
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS checkpoint.checkpoints (
            thread_id TEXT NOT NULL,
            checkpoint_ns TEXT NOT NULL DEFAULT '',
            checkpoint_id TEXT NOT NULL,
            parent_checkpoint_id TEXT,
            type TEXT,
            checkpoint JSONB NOT NULL,
            metadata JSONB NOT NULL DEFAULT '{}',
            PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
        );
        """
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS checkpoint.checkpoint_blobs (
            thread_id TEXT NOT NULL,
            checkpoint_ns TEXT NOT NULL DEFAULT '',
            channel TEXT NOT NULL,
            version TEXT NOT NULL,
            type TEXT NOT NULL,
            blob BYTEA,
            PRIMARY KEY (thread_id, checkpoint_ns, channel, version)
        );
        """
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS checkpoint.checkpoint_writes (
            thread_id TEXT NOT NULL,
            checkpoint_ns TEXT NOT NULL DEFAULT '',
            checkpoint_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            idx INTEGER NOT NULL,
            channel TEXT NOT NULL,
            type TEXT,
            blob BYTEA NOT NULL,
            task_path TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
        );
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS checkpoints_thread_id_idx
            ON checkpoint.checkpoints (thread_id);
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS checkpoint_blobs_thread_id_idx
            ON checkpoint.checkpoint_blobs (thread_id);
        """
    )
    op.execute(
        """
        CREATE INDEX IF NOT EXISTS checkpoint_writes_thread_id_idx
            ON checkpoint.checkpoint_writes (thread_id);
        """
    )
    op.execute(
        """
        INSERT INTO checkpoint.checkpoint_migrations (v)
        VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)
        ON CONFLICT DO NOTHING;
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_writes;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_blobs;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoints;")
    op.execute("DROP TABLE IF EXISTS checkpoint.checkpoint_migrations;")
