# Stateful Backbone Design (Postgres + pgvector, Redis AOF, `libs/db` Alembic, Helm)

**Date:** 2026-11-28
**Branch:** `feature/stateful-backbone`
**Status:** Draft for Review

## Overview

Provisions the stateful backbone required by the Incident Response Mesh across both local/CI (`docker-compose.yml`) and in-cluster (`infra/backbone/` Helm chart in namespace `mesh-system`) environments:

1. **PostgreSQL 16 with `pgvector`** — single Postgres database (`irm_db`) logically partitioned into three schemas (`audit`, `checkpoint`, `memory`), managed by a new Alembic workspace package (`libs/db`).
2. **Redis 7 with Append-Only File (AOF) persistence** — configured with `--appendonly yes --appendfsync everysec` to uphold the fencing-token durability guarantees established in ADR 0003.
3. **Unified config and CI wiring** — database connections resolve through `libs/config` (`AppSettings.postgres.dsn` + `SecretStore`), `PgAuditSink` targets `audit.audit_events`, and CI runs the exact same `docker-compose.yml` services for stateful package tests.

### Out of Scope

- Vector collections, embedding tables, and indexes inside the `memory` schema (deferred to 7.2).
- LangGraph checkpointer tables inside the `checkpoint` schema (schema placeholder only).
- High availability, streaming replication, or Sentinel/Cluster topologies.

---

## Architecture

### Single Source of Truth Across Environments

| Concern | Local Dev & CI (`docker-compose.yml`) | In-Cluster (`infra/backbone/`, ns `mesh-system`) |
| :--- | :--- | :--- |
| Postgres image | `pgvector/pgvector:pg16` | `pgvector/pgvector:pg16` |
| Postgres storage | Named volume `postgres_data` (`/var/lib/postgresql/data`) | `StatefulSet` `volumeClaimTemplate` (`1Gi`) |
| Postgres endpoint | `localhost:5432` | `postgres.mesh-system.svc.cluster.local:5432` |
| Redis image & flags | `redis:7-alpine` (`--appendonly yes --appendfsync everysec`) | `redis:7-alpine` (`--appendonly yes --appendfsync everysec`) |
| Redis storage | Named volume `redis_data` (`/data`) | `StatefulSet` `volumeClaimTemplate` (`1Gi`) |
| Redis endpoint | `localhost:6379` | `redis.mesh-system.svc.cluster.local:6379` |
| Schema migrations | `make db-migrate` (`libs/db` Alembic) | `libs/db` Alembic against cluster Postgres DSN |

### Package Dependency Direction

The workspace dependency graph stays strictly acyclic:

```text
ports ──► config ──► db
                 └──► adapters  (dev-depends on `db` for test migration fixture)
```

`libs/db` does **not** depend on `libs/adapters`. It resolves `SecretRef` via `ports.interfaces.SecretStore`, using a minimal built-in environment-variable `SecretStore` by default when no store is passed.

---

## Component Design

### 1. Local & CI Compose Stack (`docker-compose.yml`)

Replaces the legacy `postgres:16-alpine` service and adds named volumes (dropping the deprecated top-level `version` key):

- **`postgres`:**
  - Image: `pgvector/pgvector:pg16`
  - Environment defaults (overridable via host env): `POSTGRES_USER=${POSTGRES_USER:-irm_user}`, `POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-irm_password}`, `POSTGRES_DB=${POSTGRES_DB:-irm_db}`
  - Port: `5432:5432`
  - Volume: `postgres_data:/var/lib/postgresql/data`
  - Healthcheck: `pg_isready -U ${POSTGRES_USER:-irm_user} -d ${POSTGRES_DB:-irm_db}` (`interval: 5s`, `timeout: 5s`, `retries: 10`)
- **`redis`:**
  - Image: `redis:7-alpine`
  - Command: `["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"]`
  - Port: `6379:6379`
  - Volume: `redis_data:/data`
  - Healthcheck: `redis-cli ping` (`interval: 5s`, `timeout: 5s`, `retries: 10`)
- **Top-level `volumes`:** `postgres_data` and `redis_data`.

### 2. Migration Package (`libs/db`)

Auto-discovered by the root `pyproject.toml` workspace glob (`libs/*`).

#### Layout

```text
libs/db/
  pyproject.toml
  alembic.ini
  db/
    __init__.py
    py.typed
    migrate.py
  migrations/
    env.py
    script.py.mako
    versions/
      0001_initial_backbone.py
  tests/
    test_migrations.py
```

#### Dependencies (`libs/db/pyproject.toml`)

- Runtime: `alembic>=1.13`, `sqlalchemy>=2.0`, `psycopg[binary]>=3.1`, `config`, `ports` (`[tool.uv.sources]` pointing `config` and `ports` to `workspace = true`).
- Dev: `pytest`, `pytest-cov`, `ruff`, `mypy`.

#### Config Wiring & Programmatic API (`db/migrate.py`)

- `normalize_sqlalchemy_url(dsn: str) -> str`:
  - Rewrites `postgresql://` and `postgres://` prefixes to `postgresql+psycopg://` so SQLAlchemy 2 uses the installed `psycopg` v3 driver; leaves `postgresql+psycopg://` unchanged.
- `resolve_sqlalchemy_url(settings: AppSettings | None = None, store: SecretStore | None = None) -> str`:
  - Calls `load_settings("db-migrate")` when `settings` is `None`.
  - Raises a clear `RuntimeError` if `settings.postgres.dsn is None`.
  - Resolves `settings.postgres.dsn` via `store` (defaulting to a minimal `_EnvSecretStore` implementing `ports.interfaces.SecretStore`) and returns `normalize_sqlalchemy_url(raw_dsn)`.
- `get_alembic_config(sqlalchemy_url: str | None = None) -> Config`:
  - Loads `libs/db/alembic.ini` relative to the package path and resolves `script_location` absolutely (`libs/db/migrations`), so Alembic works regardless of the caller's working directory.
  - Sets `sqlalchemy.url` from `sqlalchemy_url` (or `resolve_sqlalchemy_url()` when omitted).
- `upgrade_head(dsn: str | None = None) -> None` and `downgrade_base(dsn: str | None = None) -> None`:
  - Invokes `alembic.command.upgrade(cfg, "head")` / `downgrade(cfg, "base")`.
- CLI entrypoint (`python -m db.migrate [upgrade|downgrade|current|heads]`):
  - Defaults to `upgrade` (`head`) so `make db-migrate` runs cleanly without extra flags.
- `migrations/env.py`:
  - When `sqlalchemy.url` is already set on the Alembic `Config` (e.g., via `upgrade_head(dsn)`), uses it; otherwise calls `resolve_sqlalchemy_url()` so bare `alembic upgrade head` in `libs/db/` also wires through `libs/config`.

#### Initial Migration (`0001_initial_backbone.py`)

- **`upgrade()`:**
  1. `CREATE EXTENSION IF NOT EXISTS vector;`
  2. `CREATE SCHEMA IF NOT EXISTS audit;`
  3. `CREATE SCHEMA IF NOT EXISTS checkpoint;`
  4. `CREATE SCHEMA IF NOT EXISTS memory;`
  5. Create `audit.audit_events` matching 1.5's `PgAuditSink` contract:
     ```sql
     CREATE TABLE audit.audit_events (
         seq BIGSERIAL PRIMARY KEY,
         payload JSONB NOT NULL
     );
     REVOKE UPDATE, DELETE ON TABLE audit.audit_events FROM public;
     ```
- **`downgrade()`:**
  1. `DROP TABLE IF EXISTS audit.audit_events;`
  2. `DROP SCHEMA IF EXISTS memory;`
  3. `DROP SCHEMA IF EXISTS checkpoint;`
  4. `DROP SCHEMA IF EXISTS audit;`
  5. `DROP EXTENSION IF EXISTS vector;`

`alembic_version` remains in the default (`public`) schema as the single migration timeline for the monorepo database.

### 3. `libs/adapters` Alignment

- **`PgAuditSink` (`libs/adapters/src/adapters/postgres.py`):**
  - Update `append()` to `INSERT INTO audit.audit_events (payload) VALUES (%s) RETURNING seq;`.
  - Update `read_events()` to `SELECT payload FROM audit.audit_events ORDER BY seq ASC;`.
  - Update class docstring to document `audit.audit_events`.
- **Adapter test fixtures (`libs/adapters/tests/conftest.py`):**
  - Add `db` to `libs/adapters/pyproject.toml` `[dependency-groups].dev` (`db = { workspace = true }`).
  - Add a session-scoped fixture `_apply_db_migrations` depended on by `pg_pool` that calls `db.migrate.upgrade_head(POSTGRES_DSN)` once per test session (so non-Postgres tests do not require Postgres).
  - Replace inline `DROP TABLE` / `CREATE TABLE` / `REVOKE` DDL in `audit_sink` with `TRUNCATE TABLE audit.audit_events RESTART IDENTITY;`, ensuring tests validate the real Alembic-migrated schema.
- **Redis AOF verification test (`libs/adapters/tests/test_redis_aof.py`):**
  - Connects to the configured Redis instance and asserts `await client.config_get("appendonly") == {"appendonly": "yes"}`, enforcing ADR 0003's durability precondition in both local and CI runs.

### 4. In-Cluster Helm Chart (`infra/backbone/`)

Self-contained local Helm chart deploying into namespace `mesh-system`:

```text
infra/backbone/
  Chart.yaml
  values.yaml
  values-local.yaml
  templates/
    _helpers.tpl
    postgres-secret.yaml
    postgres-statefulset.yaml
    postgres-service.yaml
    redis-statefulset.yaml
    redis-service.yaml
```

- **Postgres (`postgres-statefulset.yaml`, `postgres-service.yaml`, `postgres-secret.yaml`):**
  - `StatefulSet` named `postgres`, `replicas: 1`, `serviceName: postgres`, image `pgvector/pgvector:pg16`.
  - `volumeClaimTemplates`: `postgres-data` (`1Gi`, `ReadWriteOnce`, optional `storageClassName`), mounted at `/var/lib/postgresql/data` with `PGDATA=/var/lib/postgresql/data/pgdata` (avoids Kubernetes `lost+found` directory error on empty PVCs).
  - Secret: supports `postgres.existingSecret` override; otherwise creates `postgres-credentials` with `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, and `POSTGRES_DSN` (local dev defaults matching `docker-compose.yml`).
  - Readiness & liveness probes: `pg_isready -U $(POSTGRES_USER) -d $(POSTGRES_DB)`.
  - Service: `ClusterIP` named `postgres` on port `5432` → DNS **`postgres.mesh-system.svc.cluster.local`**.
- **Redis (`redis-statefulset.yaml`, `redis-service.yaml`):**
  - `StatefulSet` named `redis`, `replicas: 1`, `serviceName: redis`, image `redis:7-alpine`.
  - Command: `["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"]`.
  - `volumeClaimTemplates`: `redis-data` (`1Gi`, `ReadWriteOnce`, optional `storageClassName`), mounted at `/data`.
  - Readiness & liveness probes: `redis-cli ping`.
  - Service: `ClusterIP` named `redis` on port `6379` → DNS **`redis.mesh-system.svc.cluster.local`**.
- **Hardening & Security Scanner Compliance (`trivy fs infra/` & `gitleaks`):**
  - `automountServiceAccountToken: false` on both pod specs.
  - Explicit CPU/memory `requests` and `limits` (lean defaults in `values-local.yaml` suitable for 3-node k3d).
  - Non-privileged container `securityContext` (`allowPrivilegeEscalation: false`, `capabilities: { drop: ["ALL"] }`, non-root UID `999` with `fsGroup: 999` for Postgres and Redis so volumes are writable without root).
  - No production secrets in chart files; all manifests validated against `helm lint`, `helm template`, and CI's `trivy fs infra/` scan.

### 5. Config & Makefile Updates

- **`config/env/cluster.env`:**
  - Update `QUEUE__REDIS_URL` and `LOCKS__REDIS_URL` from `redis://redis.irm.svc.cluster.local:6379/0` to `redis://redis.mesh-system.svc.cluster.local:6379/0`.
  - Retain `POSTGRES__DSN=POSTGRES_DSN` (resolved at runtime from the pod's `POSTGRES_DSN` env var backed by the `postgres-credentials` Secret, pointing at `postgres.mesh-system.svc.cluster.local:5432`).
- **`config/env/local.env`:**
  - Unchanged (remains memory-only so services and `libs/config` unit tests work without Postgres).
- **`Makefile`:**
  - `deps-up`: `docker compose up -d --wait`
  - `deps-down`: `docker compose down`
  - `deps-clean`: `docker compose down -v`
  - `db-migrate`: runs `cd libs/db && POSTGRES__DSN=$${POSTGRES__DSN:-POSTGRES_DSN} POSTGRES_DSN=$${POSTGRES_DSN:-postgresql://irm_user:irm_password@localhost:5432/irm_db} uv run python -m db.migrate`
  - `backbone-up`: `helm upgrade --install mesh-backbone infra/backbone --namespace mesh-system --create-namespace -f infra/backbone/values-local.yaml` + `kubectl wait --for=condition=ready pod --all -n mesh-system --timeout=3m`
  - `backbone-down`: `helm uninstall mesh-backbone -n mesh-system || true` + `kubectl delete namespace mesh-system --ignore-not-found`

### 6. CI Workflow Updates (`.github/workflows/ci.yml`)

- **`detect-changes`:**
  - Add `libs_db` filter: `libs/db/**`, `libs/config/**`, `docker-compose.yml`, `pyproject.toml`, `uv.lock`.
  - Add `libs/db/**` and `docker-compose.yml` to `libs_adapters` filter so schema/compose changes always trigger the adapter conformance suite.
- **`test` job:**
  - Remove the GHA `services:` block (`postgres` and `redis`).
  - Before `Test` step, when `matrix.package == 'libs_adapters' || matrix.package == 'libs_db'`:
    - Run `docker compose up -d --wait`.
  - After `Test` step (`if: always() && (matrix.package == 'libs_adapters' || matrix.package == 'libs_db')`):
    - Run `docker compose down -v`.
  - Keep `APP_ENV: ci` and `POSTGRES_DSN: postgresql://irm_user:irm_password@localhost:5432/irm_db` on the `Test` step.

### 7. Documentation & ADR

- **`docs/adr/0004-single-postgres-multi-schema.md`:**
  - Records the decision to run one Postgres 16 (`pgvector`) instance with logical schemas (`audit`, `checkpoint`, `memory`) rather than separate Postgres instances per subsystem.
  - Covers trade-offs: shared CPU/IOPS/connection pool and single failure domain vs. low operational footprint in local dev/k3d, unified migrations, and simple local bootstrap.
  - Documents the isolation mitigations (schema qualification, table-level `REVOKE UPDATE, DELETE` on `audit.audit_events`, future per-schema roles) and the low-friction evolution path to separate instances (adding optional per-subsystem DSN fields in `libs/config` without changing adapter protocols).
- **`docs/setup.md`:**
  - Adds "Stateful Backbone (Local & In-Cluster)" section covering `make deps-up`, `make db-migrate`, `make deps-down`, `make deps-clean`, `make backbone-up`, `make backbone-down`, documented in-cluster DNS names (`postgres.mesh-system.svc.cluster.local:5432`, `redis.mesh-system.svc.cluster.local:6379`), and verifying PVCs/AOF.

---

## Testing & Acceptance Criteria Mapping

| Acceptance Criterion | Verification Method |
| :--- | :--- |
| `make deps-up db-migrate` from clean state succeeds; alembic history clean | Run `make deps-clean && make deps-up db-migrate` and verify `alembic heads` (single head `0001_initial_backbone`) and `alembic current` == head; automated in `libs/db/tests/test_migrations.py` (`upgrade → downgrade → upgrade`). |
| pgvector extension available (`CREATE EXTENSION` in migration, verified by test query) | `libs/db/tests/test_migrations.py` queries `pg_extension` for `vector` and executes `SELECT '[1,2,3]'::vector <-> '[4,5,6]'::vector`. |
| CI uses the same compose services — conformance suite (1.4/1.5) runs against them | `.github/workflows/ci.yml` runs `docker compose up -d --wait` for `libs_adapters` and `libs_db`; all 1.4/1.5 adapter tests pass in CI against compose services. |
| In-cluster deploy: pods healthy, PVCs bound, services resolvable at documented DNS names | `helm lint infra/backbone`, `make backbone-up` on k3d, verify `kubectl get pods,pvc,svc -n mesh-system`, DNS/TCP connectivity to `postgres.mesh-system.svc.cluster.local:5432` and `redis.mesh-system.svc.cluster.local:6379`. |
| Redis AOF confirmed on | Automated test in `libs/adapters` asserting `CONFIG GET appendonly == yes` (runs locally and in CI), plus live check via `kubectl exec -n mesh-system redis-0 -- redis-cli CONFIG GET appendonly`. |
