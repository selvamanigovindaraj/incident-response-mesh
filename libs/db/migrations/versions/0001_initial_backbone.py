"""Initial stateful backbone: pgvector extension, schemas, and audit.audit_events.

Revision ID: 0001_initial_backbone
Revises:
Create Date: 2026-11-28 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0001_initial_backbone"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector;")
    op.execute("CREATE SCHEMA IF NOT EXISTS audit;")
    op.execute("CREATE SCHEMA IF NOT EXISTS checkpoint;")
    op.execute("CREATE SCHEMA IF NOT EXISTS memory;")
    op.execute(
        """
        CREATE TABLE audit.audit_events (
            seq BIGSERIAL PRIMARY KEY,
            payload JSONB NOT NULL
        );
        """
    )
    op.execute("REVOKE UPDATE, DELETE ON TABLE audit.audit_events FROM public;")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS audit.audit_events;")
    op.execute("DROP SCHEMA IF EXISTS memory;")
    op.execute("DROP SCHEMA IF EXISTS checkpoint;")
    op.execute("DROP SCHEMA IF EXISTS audit;")
    op.execute("DROP EXTENSION IF EXISTS vector;")
