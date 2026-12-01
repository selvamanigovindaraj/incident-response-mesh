# Consumption Path Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Harden `services/worker` with a consumer-side Redis dedup ledger (enforcing $T_{\text{ledger}} > W_{\max}$), 3-tier error retry policy with atomic Redis ZSET exponential backoff, crash-safe poison detection (`os._exit()`), `mesh dlq ls / inspect / replay <id>` tooling with replay provenance, Prometheus metrics, and the `Operating the DLQ` runbook.

**Architecture:** Modular worker policy layer (`dedup.py`, `retry.py`, `dlq.py`) inside `services/worker`, backed by minimal backwards-compatible enrichments in `libs/runtime` (`ErrorKind.UNKNOWN`), `libs/config` (retry/dedup/DLQ settings + TTL-vs-redelivery-window invariant), and `libs/adapters` (`_delivery_count` + structured `dlq_*` headers in `RedisStreamQueue`), leaving `libs/ports` and `libs/events` untouched.

**Tech Stack:** Python 3.12, `redis.asyncio` (Redis Streams + ZSET + atomic Lua script), `pydantic` v2, `prometheus-client`, `pytest` + `pytest-asyncio`, Docker Compose Redis + Postgres, Helm, Trivy.

**Spec:** [docs/superpowers/specs/2026-12-01-consumption-hardening-design.md](../../specs/2026-12-01-consumption-hardening-design.md)

## Global Constraints

- Python `>=3.12`; `ruff check .`, `ruff format --check .`, `mypy . --strict`, and `pytest --cov=. --cov-fail-under=80` must pass on `libs/config`, `libs/runtime`, `libs/adapters`, and `services/worker`.
- Do **not** modify `libs/ports` or `libs/events`.
- Never stage or delete pre-existing untracked files (`.agents/`, `AGENTS.md`, `patch.py`, `patch_dockerfile.py`, `pr-11-scalable-worker-learning-lab.md`, `skills-lock.json`).

---

### Task 1: Shared Library Seams (`libs/runtime`, `libs/config`, `libs/adapters`)

**Files:**
- Modify: `libs/runtime/runtime/models.py`, `libs/runtime/runtime/errors.py`, `libs/runtime/tests/test_models_and_registry.py`
- Modify: `libs/config/config/settings.py`, `libs/config/tests/test_settings.py`, `docs/config.md`
- Modify: `libs/adapters/src/adapters/redis_queue.py`, `libs/adapters/tests/test_redis_queue.py`

**Interfaces:**
- Produces:
  - `runtime.models.ErrorKind.UNKNOWN = "unknown"`
  - `runtime.errors.classify_error(exc) -> ErrorKind` (`TERMINAL` for explicit terminal types, `RETRYABLE` for transient types, `UNKNOWN` for all other exceptions)
  - `config.settings.WorkerSettings`: `retry_max_attempts: int = 3`, `unknown_max_retries: int = 1`, `retry_base_delay_seconds: float = 2.0`, `retry_poll_interval_seconds: float = 0.2`, `dedup_ledger_ttl_seconds: float | None = None`, `dlq_suffix: str = ".dlq"`, `compute_max_redelivery_window_seconds(queue: QueueSettings) -> float`, `effective_dedup_ledger_ttl_seconds(queue: QueueSettings) -> float`
  - `AppSettings` validator rejecting explicit `worker.dedup_ledger_ttl_seconds <= max_redelivery_window`
  - `adapters.redis_queue.RedisStreamQueue`: exposes `_delivery_count` on yielded `msg.headers`, strips `_redis_*` & `_delivery_count` (preserving `dlq_*` & `x-*`) on serialize, enriches poison `_route_to_dlq` with `dlq_reason="poison_max_deliveries"`, `dlq_error_kind="poison"`, `dlq_delivery_count`, `dlq_source_topic`, `dlq_source_group`, `dlq_failed_at`.

- [ ] **Step 1:** Update `libs/runtime` (`ErrorKind.UNKNOWN` + explicit `_TERMINAL_EXCEPTIONS` tuple in `errors.py`) and update `test_models_and_registry.py` asserting `ValueError`/`TerminalRuntimeError`/`GraphRecursionError` → `TERMINAL`, `RetryableRuntimeError`/`TimeoutError`/`OperationalError` → `RETRYABLE`, bare `RuntimeError` → `UNKNOWN`.
- [ ] **Step 2:** Update `libs/config` (`WorkerSettings` fields + `compute_max_redelivery_window_seconds` + `effective_dedup_ledger_ttl_seconds` + `AppSettings` cross-field validator), regenerate `docs/config.md` via `make config-docs`, add boundary unit tests (`T_ledger == W_max` fails, `T_ledger > W_max` passes, `None` defaults to `2 * W_max`).
- [ ] **Step 3:** Update `libs/adapters/src/adapters/redis_queue.py`:
  - In `_serialize_message`: exclude keys starting with `_redis_` or equal to `_delivery_count`, preserving all `dlq_*` and `x-*` headers.
  - In `_process_delivery`: set `msg.headers["_delivery_count"] = str(count)`; when `count > self._max_deliveries`, decode/enrich `headers` with `dlq_reason="poison_max_deliveries"`, `dlq_error_kind="poison"`, `dlq_delivery_count=str(count)`, `dlq_source_topic=topic`, `dlq_source_group=group`, `dlq_failed_at=datetime.now(UTC).isoformat().replace("+00:00", "Z")` before calling `_route_to_dlq`.
  - Add tests in `libs/adapters/tests/test_redis_queue.py` verifying `_delivery_count`, `dlq_*` preservation on `nack(requeue=False)`, and `poison_max_deliveries` metadata on exceeded deliveries.
- [ ] **Step 4:** Verify `ruff`, `mypy --strict`, `pytest --cov=. --cov-fail-under=80` across `libs/runtime`, `libs/config`, `libs/adapters` and commit.

---

### Task 2: Worker Policy Modules (`dedup.py`, `retry.py`, `dlq.py`, `metrics.py`, `router.py`, `service.py`, `cli.py`) & Unit Tests

**Files:**
- Create: `services/worker/worker/dedup.py`
- Create: `services/worker/worker/retry.py`
- Create: `services/worker/worker/dlq.py`
- Modify: `services/worker/worker/metrics.py`
- Modify: `services/worker/worker/router.py`
- Modify: `services/worker/worker/service.py`
- Modify: `services/worker/worker/cli.py`
- Modify: `services/worker/worker/__init__.py`
- Modify: `services/worker/tests/test_worker_unit.py`

**Interfaces:**
- `worker.dedup`: `DedupLedger` protocol (`is_processed`, `mark_processed`, `delete`), `RedisDedupLedger` (`mesh:workers:dedup:{group}:{idempotency_key}` via `SET ... PX`), `InMemoryDedupLedger`.
- `worker.retry`: `RetryScheduler` protocol (`schedule`, `promote_due`, `depth`), `compute_backoff_seconds(base_delay: float, attempt: int) -> float`, `RedisRetryScheduler` (ZSET `retry:{topic}:{group}` + atomic Lua `ZRANGEBYSCORE`/`ZREM`/`XADD` promoter), `InMemoryRetryScheduler`.
- `worker.dlq`: `DLQEntry` model, `DLQStore` (`list_entries`, `inspect_entry`, `replay_entry`, `depth`), provenance headers (`x-replay-of-dlq-id`, `x-replayed-at`, `x-replayed-by`, `x-replay-count`, `x-replay-lineage`).
- `worker.cli`: `mesh dlq ls [--topic] [--limit] [--redis-url] [--json]`, `mesh dlq inspect <id> [--topic] [--redis-url]`, `mesh dlq replay <id> [--topic] [--group] [--keep] [--replayed-by] [--redis-url] [--json]`.
- `worker.metrics`: adds `dedup_hits_total`, `retries_total{tier}`, `dlq_routed_total{reason}`, `dlq_depth`, `retry_queue_depth`.

- [ ] **Step 1:** Implement `dedup.py`, `retry.py`, `dlq.py`.
- [ ] **Step 2:** Update `metrics.py` (new counters/gauges), `router.py` (pass `replay_provenance` extracted from `x-replay-*` headers into `input_state`), `service.py` (consumer dedup check before run, `mark_processed` before `ack`, 3-tier retry/DLQ routing with `dlq_*` headers, background `_retry_promoter_loop`, periodic `dlq_depth` & `retry_queue_depth` refresh), and `cli.py` (`mesh dlq ls/inspect/replay`).
- [ ] **Step 3:** Expand `services/worker/tests/test_worker_unit.py` covering dedup hits, retry tiers (`RETRYABLE` backoff, `UNKNOWN` 1-retry then DLQ, `TERMINAL` immediate DLQ), DLQ CLI formatting/replay provenance chaining, and verify `ruff`, `mypy --strict`, `pytest tests/test_worker_unit.py`.

---

### Task 3: Real Redis + Real Postgres Hardening Integration Tests (`test_hardening_integration.py`)

**Files:**
- Create: `services/worker/tests/test_hardening_integration.py`

- [ ] **Step 1:** Implement integration tests against real Compose Redis + Alembic-migrated Postgres:
  1. `test_duplicate_delivery_3x_executes_once_with_2_dedup_hits` (AC #1)
  2. `test_retryable_error_backoff_succeeds_on_attempt_2_no_dlq` (AC #2)
  3. `test_unknown_error_retries_once_then_routes_to_dlq` (3-tier policy)
  4. `test_terminal_error_routes_to_dlq_immediately_with_error_context` (AC #3)
  5. `test_poison_os_exit_routes_to_dlq_and_surviving_worker_stays_healthy` (AC #4 — real subprocesses calling `os._exit(42)`)
  6. `test_dlq_cli_ls_inspect_and_replay_with_provenance_lineage` (AC #5 — `mesh dlq ls`, `inspect`, `replay` on fixed handler)
  7. `test_dedup_ledger_ttl_boundary_skip_before_and_reexecute_after_expiry` (Technical Notes boundary proof)
- [ ] **Step 2:** Run full `services/worker` suite (`ruff`, `mypy --strict`, `pytest --cov=. --cov-fail-under=80 -v`) against real Compose Redis + Postgres and commit Tasks 2 & 3.

---

### Task 4: Operator Runbook (`docs/runbooks/operating-the-dlq.md`), Helm Env & Makefile Convenience

**Files:**
- Create: `docs/runbooks/operating-the-dlq.md`
- Modify: `infra/worker/values.yaml`, `infra/worker/templates/deployment.yaml`
- Modify: `Makefile`

- [ ] **Step 1:** Write `docs/runbooks/operating-the-dlq.md` ("Operating the DLQ") covering retry tiers, poison crash threshold, the exact $T_{\text{ledger}} > W_{\max}$ inequality with worked defaults, Prometheus metrics, and `mesh dlq` / `kubectl exec` triage & replay workflows.
- [ ] **Step 2:** Wire optional retry/DLQ env vars (`WORKER__RETRY_MAX_ATTEMPTS`, `WORKER__UNKNOWN_MAX_RETRIES`, `WORKER__RETRY_BASE_DELAY_SECONDS`) in `infra/worker/values.yaml` & `templates/deployment.yaml`, add `dlq-ls` target to `Makefile`, and validate `helm lint infra/worker -f infra/worker/values-local.yaml` + `trivy fs infra/worker/`.
- [ ] **Step 3:** Commit Task 4.

---

### Task 5: Whole-Branch Verification & PR Creation

- [ ] Run `ruff check`, `ruff format --check`, `mypy --strict`, and `pytest --cov=. --cov-fail-under=80` across `libs/config`, `libs/runtime`, `libs/adapters`, and `services/worker` against real Compose Redis + Postgres.
- [ ] Verify `helm lint infra/worker`, `docker build -t worker:test -f services/worker/Dockerfile .`, Trivy image scan (`0` HIGH/CRITICAL), `uv run scripts/security-audit.py` (`0` pip-audit CVEs), and `trivy fs infra/worker/` (`0` misconfigs/secrets).
- [ ] Verify `git diff --stat origin/main` has `0` edits to `libs/ports` or `libs/events`, tear down Compose, push `feature/consumption-hardening`, and open PR against `main`.
