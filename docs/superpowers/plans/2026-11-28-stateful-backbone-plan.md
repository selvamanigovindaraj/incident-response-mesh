# Stateful Backbone Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Provision the stateful backbone (Postgres 16 with `pgvector`, Redis 7 with AOF) across local/CI (`docker-compose.yml`) and in-cluster (`infra/backbone/` Helm chart in namespace `mesh-system`), backed by a new `libs/db` Alembic migration library wired through `libs/config`.

**Architecture:** One Postgres 16 (`pgvector/pgvector:pg16`) database (`irm_db`) is logically partitioned into `audit`, `checkpoint`, and `memory` schemas by a single Alembic timeline in `libs/db`, while Redis 7 runs with `--appendonly yes --appendfsync everysec` per ADR 0003. `libs/db` resolves connection settings exclusively through `libs/config` (`AppSettings.postgres.dsn` + `SecretStore`) without depending on `libs/adapters`, keeping the workspace dependency DAG strictly acyclic (`ports -> config -> db` and `ports -> config -> adapters`, with `adapters` dev-depending on `db`).

**Tech Stack:** Docker Compose v2, `pgvector/pgvector:pg16`, `redis:7-alpine`, Python 3.12+, `uv`, Alembic, SQLAlchemy 2, `psycopg[binary]` v3, Helm v3, k3d/kubectl, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-28-stateful-backbone-design.md`

## Global Constraints

- Workspace dependency DAG MUST remain acyclic: `libs/db` depends on `config` and `ports` only (never `adapters`); `libs/adapters` dev-depends on `db` for test fixtures.
- `config/env/local.env` MUST remain memory-only (`QUEUE__BACKEND=memory`, `LOCKS__BACKEND=memory`, no `POSTGRES__DSN`) so `libs/config` default-None tests stay unchanged.
- `config/env/cluster.env` Redis URLs MUST point to `redis.mesh-system.svc.cluster.local:6379/0`; in-cluster Postgres DNS is `postgres.mesh-system.svc.cluster.local:5432` in namespace `mesh-system`.
- Redis MUST run with `--appendonly yes --appendfsync everysec` in both Compose and Helm.
- All Python files in `libs/db` and `libs/adapters` MUST pass `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy . --strict`, and `APP_ENV=ci uv run pytest --cov=. --cov-fail-under=80`.
- All YAML manifests under `infra/` MUST pass `helm lint` and produce zero unsuppressed findings under `trivy fs infra/` and `gitleaks`.
- Branch: `feature/stateful-backbone` (already checked out off `origin/main`). Never stage untracked `patch.py` or `patch_dockerfile.py`.

---

## File Map

| Path | Action | Responsibility |
| :--- | :--- | :--- |
| `docker-compose.yml` | Modify | Postgres 16 (`pgvector/pgvector:pg16`) + Redis 7 AOF with healthchecks and named volumes |
| `Makefile` | Modify | Add `deps-up`, `deps-down`, `deps-clean`, `db-migrate`, `backbone-up`, `backbone-down` |
| `libs/db/pyproject.toml` | Create | Workspace package `db` with Alembic, SQLAlchemy 2, `psycopg[binary]`, `config`, `ports` |
| `libs/db/README.md` | Create | Package readme referenced by `pyproject.toml` |
| `libs/db/alembic.ini` | Create | Alembic config pointing at `migrations/` |
| `libs/db/db/__init__.py` | Create | Public exports for `libs/db` |
| `libs/db/db/py.typed` | Create | PEP 561 typed package marker |
| `libs/db/db/migrate.py` | Create | `normalize_sqlalchemy_url`, `resolve_sqlalchemy_url`, `get_alembic_config`, `upgrade_head`, `downgrade_base`, CLI |
| `libs/db/migrations/env.py` | Create | Alembic runtime wiring through `db.migrate.resolve_sqlalchemy_url` |
| `libs/db/migrations/script.py.mako` | Create | Alembic revision template |
| `libs/db/migrations/versions/0001_initial_backbone.py` | Create | `CREATE EXTENSION vector`, schemas `audit`/`checkpoint`/`memory`, `audit.audit_events` + `REVOKE` |
| `libs/db/tests/test_migrations.py` | Create | Unit + integration tests for URL wiring, round-trip migrations, single head, pgvector query |
| `libs/adapters/pyproject.toml` | Modify | Add `db` workspace dev-dependency |
| `libs/adapters/src/adapters/postgres.py` | Modify | Query `audit.audit_events` explicitly |
| `libs/adapters/tests/conftest.py` | Modify | Session-scoped `upgrade_head(POSTGRES_DSN)` fixture + `TRUNCATE TABLE audit.audit_events RESTART IDENTITY` |
| `libs/adapters/tests/test_redis_aof.py` | Create | Assert `CONFIG GET appendonly == {"appendonly": "yes"}` |
| `infra/backbone/Chart.yaml` | Create | Helm chart metadata |
| `infra/backbone/values.yaml` | Create | Base defaults matching Compose (images, AOF, 1Gi PVCs, security contexts) |
| `infra/backbone/values-local.yaml` | Create | Lean k3d resource limits |
| `infra/backbone/templates/_helpers.tpl` | Create | Shared labels and secret name helper |
| `infra/backbone/templates/postgres-secret.yaml` | Create | Credentials Secret (skippable via `existingSecret`) |
| `infra/backbone/templates/postgres-statefulset.yaml` | Create | Postgres 16 pgvector StatefulSet + PVC + probes |
| `infra/backbone/templates/postgres-service.yaml` | Create | ClusterIP Service `postgres:5432` |
| `infra/backbone/templates/redis-statefulset.yaml` | Create | Redis 7 AOF StatefulSet + PVC + probes |
| `infra/backbone/templates/redis-service.yaml` | Create | ClusterIP Service `redis:6379` |
| `config/env/cluster.env` | Modify | Point Redis URLs at `redis.mesh-system.svc.cluster.local:6379/0` |
| `.github/workflows/ci.yml` | Modify | Add `libs_db` filter; replace GHA `services:` with `docker compose up -d --wait` / `down -v` for `libs_adapters` and `libs_db` |
| `docs/adr/0004-single-postgres-multi-schema.md` | Create | ADR documenting single Postgres multi-schema trade-offs vs separate instances |
| `docs/setup.md` | Modify | Document local (`make deps-up db-migrate`) and in-cluster (`make backbone-up`, DNS, PVCs) flows |
| `uv.lock` | Modify | Updated workspace lockfile including `db` and `alembic`/`sqlalchemy` |

---

### Task 1: Compose Stateful Backbone & Makefile Targets

**Files:**
- Modify: `docker-compose.yml:1-27`
- Modify: `Makefile:1-108`

**Interfaces:**
- Consumes: Docker Compose v2 CLI (`docker compose`).
- Produces: Compose services `postgres` (`localhost:5432`, `pgvector/pgvector:pg16`, named volume `postgres_data`) and `redis` (`localhost:6379`, `redis:7-alpine` with AOF, named volume `redis_data`); Makefile targets `deps-up`, `deps-down`, `deps-clean`, `db-migrate`, `backbone-up`, `backbone-down`.

- [ ] **Step 1: Update `docker-compose.yml` with `pgvector/pgvector:pg16`, Redis AOF flags, healthchecks, and named volumes**

Replace the contents of `docker-compose.yml` with:

```yaml
services:
  postgres:
    image: pgvector/pgvector:pg16
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-irm_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-irm_password}
      POSTGRES_DB: ${POSTGRES_DB:-irm_db}
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER:-irm_user} -d ${POSTGRES_DB:-irm_db}"]
      interval: 5s
      timeout: 5s
      retries: 10

  redis:
    image: redis:7-alpine
    command: ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"]
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 5s
      retries: 10

volumes:
  postgres_data:
  redis_data:
```

- [ ] **Step 2: Add stateful backbone targets to `Makefile`**

Add these targets to `Makefile` immediately after `config-docs` (lines 1-4):

```makefile
.PHONY: deps-up
deps-up:
	docker compose up -d --wait

.PHONY: deps-down
deps-down:
	docker compose down

.PHONY: deps-clean
deps-clean:
	docker compose down -v

.PHONY: db-migrate
db-migrate:
	cd libs/db && POSTGRES__DSN=$${POSTGRES__DSN:-POSTGRES_DSN} POSTGRES_DSN=$${POSTGRES_DSN:-postgresql://irm_user:irm_password@localhost:5432/irm_db} uv run python -m db.migrate

.PHONY: backbone-up
backbone-up: check-prereqs
	helm upgrade --install mesh-backbone infra/backbone \
		--namespace mesh-system --create-namespace \
		-f infra/backbone/values-local.yaml
	@echo "Waiting for backbone pods in mesh-system to be Ready..."
	kubectl wait --for=condition=ready pod --all -n mesh-system --timeout=3m

.PHONY: backbone-down
backbone-down: check-prereqs
	helm uninstall mesh-backbone -n mesh-system || true
	kubectl delete namespace mesh-system --ignore-not-found
```

- [ ] **Step 3: Verify Compose config, clean boot, healthchecks, pgvector availability, and Redis AOF**

Run:
```bash
docker compose config --quiet && \
make deps-clean && make deps-up && \
docker compose exec -T postgres psql -U irm_user -d irm_db -c "SELECT default_version FROM pg_available_extensions WHERE name = 'vector';" && \
docker compose exec -T redis redis-cli CONFIG GET appendonly && \
docker compose exec -T redis redis-cli CONFIG GET appendfsync
```
Expected:
- `docker compose config --quiet` exits `0` with no warnings.
- Both containers report `healthy`.
- `pg_available_extensions` shows a non-empty `default_version` for `vector`.
- `CONFIG GET appendonly` returns `appendonly` / `yes`; `CONFIG GET appendfsync` returns `appendfsync` / `everysec`.

- [ ] **Step 4: Commit**

```bash
git add docker-compose.yml Makefile
git commit -m "feat(infra): upgrade docker-compose to pgvector + redis AOF with Makefile targets"
```

---

### Task 2: `libs/db` Package, Config Wiring & Initial Alembic Migration

**Files:**
- Create: `libs/db/pyproject.toml`
- Create: `libs/db/README.md`
- Create: `libs/db/alembic.ini`
- Create: `libs/db/db/__init__.py`
- Create: `libs/db/db/py.typed`
- Create: `libs/db/db/migrate.py`
- Create: `libs/db/migrations/env.py`
- Create: `libs/db/migrations/script.py.mako`
- Create: `libs/db/migrations/versions/0001_initial_backbone.py`
- Create: `libs/db/tests/test_migrations.py`
- Modify: `uv.lock` (regenerated via `uv lock`)

**Interfaces:**
- Consumes: `config.settings.AppSettings`, `config.settings.load_settings`, `ports.interfaces.SecretStore`, Compose Postgres at `localhost:5432`.
- Produces:
  - `db.migrate.normalize_sqlalchemy_url(dsn: str) -> str`
  - `db.migrate.resolve_sqlalchemy_url(settings: AppSettings | None = None, store: SecretStore | None = None) -> str`
  - `db.migrate.get_alembic_config(sqlalchemy_url: str | None = None) -> alembic.config.Config`
  - `db.migrate.upgrade_head(dsn: str | None = None) -> None`
  - `db.migrate.downgrade_base(dsn: str | None = None) -> None`
  - CLI: `uv run python -m db.migrate [upgrade|downgrade|current|heads]`
  - Database schema state after `upgrade_head`: extension `vector`, schemas `audit`, `checkpoint`, `memory`, table `audit.audit_events (seq BIGSERIAL PRIMARY KEY, payload JSONB NOT NULL)`.

- [ ] **Step 1: Scaffold `libs/db` metadata and Alembic config**

Create `libs/db/README.md`:
```markdown
# db

Database migration bootstrap (Alembic) for the Incident Response Mesh stateful backbone.
```

Create `libs/db/pyproject.toml`:
```toml
[project]
name = "db"
version = "0.1.0"
description = "Database migrations and schema bootstrap for Incident Response Mesh"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
    "alembic>=1.13.0",
    "sqlalchemy>=2.0.0",
    "psycopg[binary]>=3.1.0",
    "config",
    "ports",
]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.uv.sources]
config = { workspace = true }
ports = { workspace = true }

[dependency-groups]
dev = [
    "mypy>=2.3.1",
    "pytest>=9.1.1",
    "pytest-cov>=4.1.0",
    "ruff>=0.16.5",
]
```

Create `libs/db/alembic.ini`:
```ini
[alembic]
script_location = %(here)s/migrations
prepend_sys_path = .
path_separator = os

[loggers]
keys = root,sqlalchemy,alembic

[handlers]
keys = console

[formatters]
keys = generic

[logger_root]
level = WARNING
handlers = console
qualname =

[logger_sqlalchemy]
level = WARNING
handlers =
qualname = sqlalchemy.engine

[logger_alembic]
level = INFO
handlers =
qualname = alembic

[handler_console]
class = StreamHandler
args = (sys.stderr,)
level = NOTSET
formatter = generic

[formatter_generic]
format = %(levelname)-5.5s [%(name)s] %(message)s
datefmt = %H:%M:%S
```

Create empty `libs/db/db/__init__.py` and `libs/db/db/py.typed`.

- [ ] **Step 2: Write failing tests in `libs/db/tests/test_migrations.py`**

Create `libs/db/tests/test_migrations.py`:

```python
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
        postgres={"dsn": "TEST_DB_DSN"},  # type: ignore[arg-type]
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
    assert (
        resolve_sqlalchemy_url() == "postgresql+psycopg://u:p@localhost:5432/irm_db"
    )


def test_alembic_has_single_head() -> None:
    cfg = get_alembic_config(normalize_sqlalchemy_url(POSTGRES_DSN))
    script = ScriptDirectory.from_config(cfg)
    heads = script.get_heads()
    assert len(heads) == 1
    assert heads[0] == "0001_initial_backbone"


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
```

- [ ] **Step 3: Sync dependencies and run tests to verify they fail**

Run:
```bash
uv lock && (cd libs/db && uv sync --all-extras && uv run pytest tests/test_migrations.py -v)
```
Expected: FAIL with `ModuleNotFoundError: No module named 'db.migrate'`.

- [ ] **Step 4: Implement `db/migrate.py`, `migrations/env.py`, `migrations/script.py.mako`, and `0001_initial_backbone.py`**

Create `libs/db/db/migrate.py`:
```python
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
```

Update `libs/db/db/__init__.py`:
```python
from db.migrate import (
    downgrade_base,
    get_alembic_config,
    normalize_sqlalchemy_url,
    resolve_sqlalchemy_url,
    upgrade_head,
)

__all__ = [
    "downgrade_base",
    "get_alembic_config",
    "normalize_sqlalchemy_url",
    "resolve_sqlalchemy_url",
    "upgrade_head",
]
```

Create `libs/db/migrations/env.py`:
```python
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
```

Create `libs/db/migrations/script.py.mako`:
```mako
"""${message}

Revision ID: ${up_revision}
Revises: ${down_revision | comma,n}
Create Date: ${create_date}
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = ${repr(up_revision)}
down_revision: str | Sequence[str] | None = ${repr(down_revision)}
branch_labels: str | Sequence[str] | None = ${repr(branch_labels)}
depends_on: str | Sequence[str] | None = ${repr(depends_on)}


def upgrade() -> None:
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    ${downgrades if downgrades else "pass"}
```

Create `libs/db/migrations/versions/0001_initial_backbone.py`:
```python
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
```

- [ ] **Step 5: Run clean-state `make deps-up db-migrate`, lint, typecheck, and pytest with coverage**

Run:
```bash
make deps-clean && make deps-up db-migrate && \
cd libs/db && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected:
- `make deps-up db-migrate` exits `0` cleanly from empty volumes.
- `ruff check`, `ruff format --check`, and `mypy . --strict` pass with 0 issues.
- All 7 tests in `tests/test_migrations.py` pass with coverage >= 80%.

- [ ] **Step 6: Commit**

```bash
git add libs/db uv.lock
git commit -m "feat(db): add libs/db with Alembic migrations, pgvector, and multi-schema bootstrap"
```

---

### Task 3: Align `libs/adapters` (`PgAuditSink`, Session Migration Fixture & Redis AOF Test)

**Files:**
- Modify: `libs/adapters/pyproject.toml:33-39`
- Modify: `libs/adapters/src/adapters/postgres.py:8-69`
- Modify: `libs/adapters/tests/conftest.py:1-52`
- Create: `libs/adapters/tests/test_redis_aof.py`
- Modify: `uv.lock`

**Interfaces:**
- Consumes: `db.migrate.upgrade_head(dsn: str | None = None) -> None` from Task 2; `audit.audit_events` table created by `0001_initial_backbone`; Redis server with AOF enabled from Task 1.
- Produces: `PgAuditSink` reading/writing `audit.audit_events`; automated Redis AOF durability verification in `libs/adapters/tests/test_redis_aof.py`.

- [ ] **Step 1: Add `db` workspace dev-dependency to `libs/adapters/pyproject.toml`**

Update `libs/adapters/pyproject.toml`:
- Under `[tool.uv.sources]`, add:
  ```toml
  db = { workspace = true }
  ```
- Under `[dependency-groups]` `dev`, add `"db"`:
  ```toml
  [dependency-groups]
  dev = [
      "db",
      "mypy>=2.3.1",
      "pytest>=9.1.1",
      "pytest-cov>=4.1.0",
      "ruff>=0.16.5",
  ]
  ```

- [ ] **Step 2: Write `libs/adapters/tests/test_redis_aof.py` and update `libs/adapters/tests/conftest.py`**

Create `libs/adapters/tests/test_redis_aof.py`:
```python
from __future__ import annotations

import os

import pytest
from redis.asyncio import Redis

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@pytest.mark.asyncio
async def test_redis_aof_is_enabled() -> None:
    """Confirm Redis AOF persistence is active (required by ADR 0003 for fencing durability)."""
    client: Redis = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        config = await client.config_get("appendonly")
        assert config.get("appendonly") == "yes"
    finally:
        await client.aclose()
```

Update `libs/adapters/tests/conftest.py`:
```python
import os
from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio
from db.migrate import upgrade_head
from psycopg_pool import AsyncConnectionPool

from adapters.postgres import PgAuditSink

# Use standard postgres env vars if available, else default to docker-compose settings
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


@pytest.fixture(scope="session")
def _apply_db_migrations() -> None:
    upgrade_head(POSTGRES_DSN)


@pytest_asyncio.fixture
async def pg_pool(
    _apply_db_migrations: None,
) -> AsyncGenerator[AsyncConnectionPool, None]:
    async with AsyncConnectionPool(POSTGRES_DSN) as pool:
        yield pool


@pytest_asyncio.fixture
async def audit_sink(
    pg_pool: AsyncConnectionPool,
) -> AsyncGenerator[PgAuditSink, None]:
    # Truncate migrated audit.audit_events table for test isolation (DDL owned by libs/db)
    async with pg_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("TRUNCATE TABLE audit.audit_events RESTART IDENTITY;")
        await conn.commit()

    sink = PgAuditSink(pg_pool)
    yield sink

    async with pg_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("TRUNCATE TABLE audit.audit_events RESTART IDENTITY;")
        await conn.commit()
```

- [ ] **Step 3: Sync `libs/adapters` and run `test_postgres.py` to confirm it fails against the `audit` schema before updating `PgAuditSink`**

Run:
```bash
uv lock && (cd libs/adapters && uv sync --all-extras && APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest tests/test_postgres.py -v)
```
Expected: FAIL with `UndefinedTable: relation "audit_events" does not exist` because `PgAuditSink` still queries `public.audit_events`.

- [ ] **Step 4: Update `PgAuditSink` in `libs/adapters/src/adapters/postgres.py` to target `audit.audit_events`**

Update `libs/adapters/src/adapters/postgres.py`:
- In docstring, reference `audit.audit_events`.
- In `append()`:
  ```python
  await cur.execute(
      "INSERT INTO audit.audit_events (payload) VALUES (%s) RETURNING seq;",
      (json.dumps(event),),
  )
  ```
- In `read_events()`:
  ```python
  await cur.execute("SELECT payload FROM audit.audit_events ORDER BY seq ASC;")
  ```

- [ ] **Step 5: Run full `libs/adapters` lint, format, typecheck, and conformance suite against Compose**

Run:
```bash
cd libs/adapters && \
uv run ruff check . && \
uv run ruff format --check . && \
uv run mypy . --strict && \
APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80 -v
```
Expected:
- `ruff check`, `ruff format --check`, and `mypy . --strict` pass cleanly.
- All adapter conformance tests (Postgres audit, Redis queue, Redis lock, backend switching, registry, simple stores) plus `test_redis_aof_is_enabled` pass with coverage >= 80%.

- [ ] **Step 6: Commit**

```bash
git add libs/adapters uv.lock
git commit -m "feat(adapters): point PgAuditSink to audit.audit_events and verify Redis AOF"
```

---

### Task 4: In-Cluster Helm Chart (`infra/backbone/`) & `config/env/cluster.env`

**Files:**
- Create: `infra/backbone/Chart.yaml`
- Create: `infra/backbone/values.yaml`
- Create: `infra/backbone/values-local.yaml`
- Create: `infra/backbone/templates/_helpers.tpl`
- Create: `infra/backbone/templates/postgres-secret.yaml`
- Create: `infra/backbone/templates/postgres-statefulset.yaml`
- Create: `infra/backbone/templates/postgres-service.yaml`
- Create: `infra/backbone/templates/redis-statefulset.yaml`
- Create: `infra/backbone/templates/redis-service.yaml`
- Modify: `config/env/cluster.env:1-5`

**Interfaces:**
- Consumes: `Makefile` targets `backbone-up` / `backbone-down` from Task 1; `k3d` cluster (`make cluster-up`).
- Produces: In-cluster services `postgres.mesh-system.svc.cluster.local:5432` and `redis.mesh-system.svc.cluster.local:6379` backed by bound PVCs, matching `config/env/cluster.env`.

- [ ] **Step 1: Create `infra/backbone/Chart.yaml`, `values.yaml`, and `values-local.yaml`**

Create `infra/backbone/Chart.yaml`:
```yaml
apiVersion: v2
name: mesh-backbone
description: Stateful backbone (Postgres 16 with pgvector and Redis 7 with AOF) for Incident Response Mesh
type: application
version: 0.1.0
appVersion: "16-7"
```

Create `infra/backbone/values.yaml`:
```yaml
postgres:
  image:
    repository: pgvector/pgvector
    tag: pg16
    pullPolicy: IfNotPresent
  service:
    port: 5432
  existingSecret: ""
  auth:
    username: irm_user
    password: irm_password
    database: irm_db
  storage:
    size: 1Gi
    storageClassName: ""
  resources:
    requests:
      cpu: 100m
      memory: 256Mi
    limits:
      cpu: 500m
      memory: 512Mi

redis:
  image:
    repository: redis
    tag: 7-alpine
    pullPolicy: IfNotPresent
  service:
    port: 6379
  storage:
    size: 1Gi
    storageClassName: ""
  resources:
    requests:
      cpu: 50m
      memory: 128Mi
    limits:
      cpu: 250m
      memory: 256Mi
```

Create `infra/backbone/values-local.yaml`:
```yaml
# Local k3d cluster overrides (uses k3s default local-path provisioner)
postgres:
  storage:
    size: 1Gi
  resources:
    requests:
      cpu: 100m
      memory: 256Mi
    limits:
      cpu: 500m
      memory: 512Mi

redis:
  storage:
    size: 1Gi
  resources:
    requests:
      cpu: 50m
      memory: 128Mi
    limits:
      cpu: 250m
      memory: 256Mi
```

- [ ] **Step 2: Create Helm templates in `infra/backbone/templates/`**

Create `infra/backbone/templates/_helpers.tpl`:
```gotemplate
{{- define "mesh-backbone.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: incident-response-mesh
{{- end -}}

{{- define "mesh-backbone.postgresSecretName" -}}
{{- if .Values.postgres.existingSecret -}}
{{ .Values.postgres.existingSecret }}
{{- else -}}
postgres-credentials
{{- end -}}
{{- end -}}
```

Create `infra/backbone/templates/postgres-secret.yaml`:
```yaml
{{- if not .Values.postgres.existingSecret }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "mesh-backbone.postgresSecretName" . }}
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: postgres
    {{- include "mesh-backbone.labels" . | nindent 4 }}
type: Opaque
stringData:
  POSTGRES_USER: {{ .Values.postgres.auth.username | quote }}
  POSTGRES_PASSWORD: {{ .Values.postgres.auth.password | quote }}
  POSTGRES_DB: {{ .Values.postgres.auth.database | quote }}
  POSTGRES_DSN: {{ printf "postgresql://%s:%s@postgres.%s.svc.cluster.local:%d/%s" .Values.postgres.auth.username .Values.postgres.auth.password .Release.Namespace (int .Values.postgres.service.port) .Values.postgres.auth.database | quote }}
{{- end }}
```

Create `infra/backbone/templates/postgres-service.yaml`:
```yaml
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: postgres
    {{- include "mesh-backbone.labels" . | nindent 4 }}
spec:
  type: ClusterIP
  selector:
    app.kubernetes.io/name: postgres
  ports:
    - name: postgres
      port: {{ .Values.postgres.service.port }}
      targetPort: postgres
      protocol: TCP
```

Create `infra/backbone/templates/postgres-statefulset.yaml`:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: postgres
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: postgres
    {{- include "mesh-backbone.labels" . | nindent 4 }}
spec:
  serviceName: postgres
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: postgres
  template:
    metadata:
      labels:
        app.kubernetes.io/name: postgres
        {{- include "mesh-backbone.labels" . | nindent 8 }}
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 999
        runAsGroup: 999
        fsGroup: 999
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: postgres
          image: "{{ .Values.postgres.image.repository }}:{{ .Values.postgres.image.tag }}"
          imagePullPolicy: {{ .Values.postgres.image.pullPolicy }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
          ports:
            - name: postgres
              containerPort: 5432
              protocol: TCP
          env:
            - name: PGDATA
              value: /var/lib/postgresql/data/pgdata
            - name: POSTGRES_USER
              valueFrom:
                secretKeyRef:
                  name: {{ include "mesh-backbone.postgresSecretName" . }}
                  key: POSTGRES_USER
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "mesh-backbone.postgresSecretName" . }}
                  key: POSTGRES_PASSWORD
            - name: POSTGRES_DB
              valueFrom:
                secretKeyRef:
                  name: {{ include "mesh-backbone.postgresSecretName" . }}
                  key: POSTGRES_DB
          volumeMounts:
            - name: postgres-data
              mountPath: /var/lib/postgresql/data
            - name: postgres-run
              mountPath: /var/run/postgresql
            - name: tmp
              mountPath: /tmp
          readinessProbe:
            exec:
              command:
                - sh
                - -c
                - pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"
            initialDelaySeconds: 5
            periodSeconds: 5
            timeoutSeconds: 3
          livenessProbe:
            exec:
              command:
                - sh
                - -c
                - pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"
            initialDelaySeconds: 15
            periodSeconds: 10
            timeoutSeconds: 3
          resources:
            {{- toYaml .Values.postgres.resources | nindent 12 }}
      volumes:
        - name: postgres-run
          emptyDir: {}
        - name: tmp
          emptyDir: {}
  volumeClaimTemplates:
    - metadata:
        name: postgres-data
      spec:
        accessModes: ["ReadWriteOnce"]
        {{- if .Values.postgres.storage.storageClassName }}
        storageClassName: {{ .Values.postgres.storage.storageClassName | quote }}
        {{- end }}
        resources:
          requests:
            storage: {{ .Values.postgres.storage.size }}
```

Create `infra/backbone/templates/redis-service.yaml`:
```yaml
apiVersion: v1
kind: Service
metadata:
  name: redis
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: redis
    {{- include "mesh-backbone.labels" . | nindent 4 }}
spec:
  type: ClusterIP
  selector:
    app.kubernetes.io/name: redis
  ports:
    - name: redis
      port: {{ .Values.redis.service.port }}
      targetPort: redis
      protocol: TCP
```

Create `infra/backbone/templates/redis-statefulset.yaml`:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: redis
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: redis
    {{- include "mesh-backbone.labels" . | nindent 4 }}
spec:
  serviceName: redis
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: redis
  template:
    metadata:
      labels:
        app.kubernetes.io/name: redis
        {{- include "mesh-backbone.labels" . | nindent 8 }}
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 999
        runAsGroup: 999
        fsGroup: 999
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: redis
          image: "{{ .Values.redis.image.repository }}:{{ .Values.redis.image.tag }}"
          imagePullPolicy: {{ .Values.redis.image.pullPolicy }}
          command:
            - redis-server
            - --appendonly
            - "yes"
            - --appendfsync
            - everysec
            - --dir
            - /data
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
          ports:
            - name: redis
              containerPort: 6379
              protocol: TCP
          volumeMounts:
            - name: redis-data
              mountPath: /data
            - name: tmp
              mountPath: /tmp
          readinessProbe:
            exec:
              command: ["redis-cli", "ping"]
            initialDelaySeconds: 3
            periodSeconds: 5
            timeoutSeconds: 3
          livenessProbe:
            exec:
              command: ["redis-cli", "ping"]
            initialDelaySeconds: 10
            periodSeconds: 10
            timeoutSeconds: 3
          resources:
            {{- toYaml .Values.redis.resources | nindent 12 }}
      volumes:
        - name: tmp
          emptyDir: {}
  volumeClaimTemplates:
    - metadata:
        name: redis-data
      spec:
        accessModes: ["ReadWriteOnce"]
        {{- if .Values.redis.storage.storageClassName }}
        storageClassName: {{ .Values.redis.storage.storageClassName | quote }}
        {{- end }}
        resources:
          requests:
            storage: {{ .Values.redis.storage.size }}
```

- [ ] **Step 3: Update `config/env/cluster.env` to match the `mesh-system` namespace**

Replace `config/env/cluster.env` with:
```dotenv
QUEUE__BACKEND=redis
QUEUE__REDIS_URL=redis://redis.mesh-system.svc.cluster.local:6379/0
LOCKS__BACKEND=redis
LOCKS__REDIS_URL=redis://redis.mesh-system.svc.cluster.local:6379/0
POSTGRES__DSN=POSTGRES_DSN
```

- [ ] **Step 4: Validate Helm chart statically (`helm lint` + `helm template`) and deploy live to k3d**

Run static checks:
```bash
helm lint infra/backbone -f infra/backbone/values-local.yaml && \
helm template mesh-backbone infra/backbone --namespace mesh-system -f infra/backbone/values-local.yaml > /dev/null
```

Deploy to k3d (start k3d with `make cluster-up` first if no cluster is running) and verify pods, PVCs, DNS resolution, pgvector, and Redis AOF:
```bash
make backbone-up && \
kubectl get pods,pvc,svc -n mesh-system && \
kubectl exec -n mesh-system postgres-0 -- psql -U irm_user -d irm_db -c "SELECT default_version FROM pg_available_extensions WHERE name = 'vector';" && \
kubectl exec -n mesh-system redis-0 -- redis-cli CONFIG GET appendonly && \
kubectl run backbone-dns-check -n mesh-system --image=busybox:1.36 --restart=Never --rm -i -- \
  sh -c "nc -zv postgres.mesh-system.svc.cluster.local 5432 && nc -zv redis.mesh-system.svc.cluster.local 6379"
```
Expected:
- `postgres-0` and `redis-0` both `1/1 Running` (`Ready`).
- `postgres-data-postgres-0` and `redis-data-redis-0` PVCs both `Bound`.
- `pg_available_extensions` reports `vector` available.
- `redis-cli CONFIG GET appendonly` returns `appendonly` / `yes`.
- `nc -zv` succeeds to both `postgres.mesh-system.svc.cluster.local:5432` and `redis.mesh-system.svc.cluster.local:6379`.

- [ ] **Step 5: Commit**

```bash
git add infra/backbone config/env/cluster.env
git commit -m "feat(infra): add mesh-backbone Helm chart in mesh-system and align cluster.env DNS"
```

---

### Task 5: CI Workflow Compose Integration (`.github/workflows/ci.yml`)

**Files:**
- Modify: `.github/workflows/ci.yml:19-149`

**Interfaces:**
- Consumes: `docker-compose.yml` from Task 1; `libs/db` package from Task 2; `libs/adapters` package from Task 3.
- Produces: CI pipeline running `docker compose up -d --wait` and `docker compose down -v` for `libs_adapters` and `libs_db`, and triggering `libs_db` + `libs_adapters` on compose/db changes.

- [ ] **Step 1: Update `detect-changes` filters in `.github/workflows/ci.yml`**

In `.github/workflows/ci.yml`:
- Add `libs/db/**` and `docker-compose.yml` to `libs_adapters`:
  ```yaml
            libs_adapters:
              - 'libs/adapters/**'
              - 'libs/config/**'
              - 'libs/db/**'
              - 'docker-compose.yml'
              - 'pyproject.toml'
              - 'uv.lock'
  ```
- Add `libs_db` filter:
  ```yaml
            libs_db:
              - 'libs/db/**'
              - 'libs/config/**'
              - 'docker-compose.yml'
              - 'pyproject.toml'
              - 'uv.lock'
  ```

- [ ] **Step 2: Replace GHA `services:` in the `test` job with conditional `docker compose` lifecycle steps**

In `.github/workflows/ci.yml`:
- Remove the `services:` block (`postgres` and `redis`, lines 87-109) from the `test` job.
- Before the `Test` step, add:
  ```yaml
      - name: Start stateful dependencies (Compose)
        if: matrix.package == 'libs_adapters' || matrix.package == 'libs_db'
        run: docker compose up -d --wait
  ```
- After the `Test` step, add:
  ```yaml
      - name: Teardown stateful dependencies (Compose)
        if: always() && (matrix.package == 'libs_adapters' || matrix.package == 'libs_db')
        run: docker compose down -v
  ```

- [ ] **Step 3: Validate `.github/workflows/ci.yml` syntax and simulate both CI matrix runs locally**

Run:
```bash
uv run python -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml')); print('ci.yml valid YAML')" && \
docker compose down -v && docker compose up -d --wait && \
(cd libs/db && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80) && \
(cd libs/adapters && uv run ruff check . && uv run ruff format --check . && uv run mypy . --strict && APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80) && \
docker compose down -v
```
Expected: YAML parses cleanly, both `libs/db` and `libs/adapters` pass lint, format, mypy, and pytest with >= 80% coverage against the fresh Compose stack, and Compose tears down cleanly.

- [ ] **Step 4: Commit**

```bash
git add .github/workflows/ci.yml
git commit -m "ci: run libs_db and libs_adapters against docker-compose stateful services"
```

---

### Task 6: ADR 0004, Setup Documentation & End-to-End Acceptance Verification

**Files:**
- Create: `docs/adr/0004-single-postgres-multi-schema.md`
- Modify: `docs/setup.md:1-19`

**Interfaces:**
- Consumes: Finalized `Makefile` targets, `libs/db` schemas, and `infra/backbone` DNS names from Tasks 1-5.
- Produces: ADR 0004 and updated setup documentation covering both local and in-cluster stateful backbone workflows.

- [ ] **Step 1: Write `docs/adr/0004-single-postgres-multi-schema.md`**

Create `docs/adr/0004-single-postgres-multi-schema.md`:
```markdown
# 4. Single Postgres Instance with Multi-Schema Logical Isolation

Date: 2026-11-28

## Status

Accepted

## Context

The Incident Response Mesh requires PostgreSQL for three distinct stateful concerns:

1. **`audit`:** Append-only, tamper-evident audit log (`PgAuditSink`, table `audit.audit_events`).
2. **`checkpoint`:** Durable LangGraph workflow checkpoints for agent execution state.
3. **`memory`:** Vector-indexed incident history via `pgvector` (deferred to 7.2).

We must choose between provisioning a separate PostgreSQL instance per concern versus operating a single PostgreSQL 16 (`pgvector`) instance with separate logical schemas (`audit`, `checkpoint`, `memory`).

## Decision

We will run **one PostgreSQL 16 (`pgvector`) instance** (`irm_db`) partitioned into three schemas — `audit`, `checkpoint`, and `memory` — managed by a single Alembic migration timeline in `libs/db`.

To preserve clear boundaries within the shared instance:

1. **Explicit Schema Qualification:** Adapters and queries reference schema-qualified tables (e.g., `audit.audit_events`) rather than relying on `public`.
2. **Table-Level Immutability:** `audit.audit_events` revokes `UPDATE` and `DELETE` privileges (`REVOKE UPDATE, DELETE ON TABLE audit.audit_events FROM public`), allowing future per-subsystem DB roles to enforce append-only access independently of application code.
3. **Config-Driven Split Path:** All services resolve DB credentials through `libs/config` (`AppSettings.postgres.dsn`). Splitting any subsystem onto its own Postgres instance later requires only adding a dedicated `SecretRef` field in `libs/config` — zero port protocol or adapter interface changes.

## Consequences

- **Positive:** Minimal memory/CPU footprint for local Docker Compose, CI, and 3-node local `k3d` clusters.
- **Positive:** Single backup/restore target, single `pgvector` extension install, and one Alembic migration command (`make db-migrate`).
- **Negative (Isolation Trade-off):** Shared CPU, memory, IOPS, and connection pool — a heavy `pgvector` similarity query in `memory` or a write burst in `checkpoint` can contend with `audit` inserts.
- **Negative (Blast Radius):** Single failure domain and shared superuser boundary; schema-level isolation is weaker than separate instances/clusters until dedicated per-schema DB roles or separate instances are introduced for production scale.
```

- [ ] **Step 2: Update `docs/setup.md` with local and in-cluster stateful backbone instructions**

Append the following section to `docs/setup.md`:
```markdown

## Stateful Backbone (Local Dev & CI)

Local development and CI share the same `docker-compose.yml` stack:
- **PostgreSQL 16 (`pgvector/pgvector:pg16`)** on `localhost:5432` (named volume `postgres_data`, schemas `audit`, `checkpoint`, `memory`).
- **Redis 7 (`redis:7-alpine`)** on `localhost:6379` with AOF persistence (`--appendonly yes --appendfsync everysec`, named volume `redis_data`).

Commands:
- `make deps-up`: Start Postgres and Redis and wait until healthchecks pass.
- `make db-migrate`: Run `libs/db` Alembic migrations (`upgrade head`) via `libs/config` (defaults to local `irm_user`/`irm_password`/`irm_db` if `POSTGRES_DSN` is unset).
- `make deps-down`: Stop containers while preserving named volumes.
- `make deps-clean`: Stop containers and remove named volumes for a clean-state reset.

## Stateful Backbone (In-Cluster / `mesh-system`)

The local Helm chart in `infra/backbone/` deploys the same Postgres 16 (`pgvector`) and Redis 7 (AOF) workloads into namespace `mesh-system` with `1Gi` PVCs:

- `make backbone-up`: Install/upgrade the `mesh-backbone` Helm release into `mesh-system` and wait for pods to be `Ready`.
- `make backbone-down`: Uninstall `mesh-backbone` and delete the `mesh-system` namespace.

Documented in-cluster DNS names:
- **Postgres:** `postgres.mesh-system.svc.cluster.local:5432` (credentials in Secret `postgres-credentials`, key `POSTGRES_DSN`)
- **Redis:** `redis.mesh-system.svc.cluster.local:6379` (referenced by `config/env/cluster.env`)

Quick verification:
```bash
kubectl get pods,pvc,svc -n mesh-system
kubectl exec -n mesh-system redis-0 -- redis-cli CONFIG GET appendonly
```
```

- [ ] **Step 3: Run final end-to-end verification across all acceptance criteria & security audit**

Run:
```bash
make deps-clean && make deps-up db-migrate && \
(cd libs/db && POSTGRES__DSN=POSTGRES_DSN POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run python -m db.migrate heads && POSTGRES__DSN=POSTGRES_DSN POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run python -m db.migrate current) && \
(cd libs/db && APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80) && \
(cd libs/adapters && APP_ENV=ci POSTGRES_DSN=postgresql://irm_user:irm_password@localhost:5432/irm_db uv run pytest --cov=. --cov-fail-under=80) && \
(cd libs/config && APP_ENV=ci uv run pytest --cov=. --cov-fail-under=80) && \
uv run scripts/security-audit.py && \
make deps-down
```
Expected: Every command exits `0`, single head `0001_initial_backbone` matches `current`, all tests pass >= 80% coverage, and `security-audit.py` passes with 0 unsuppressed findings.

- [ ] **Step 4: Commit**

```bash
git add docs/adr/0004-single-postgres-multi-schema.md docs/setup.md
git commit -m "docs: add ADR 0004 multi-schema Postgres note and stateful backbone setup guide"
```
