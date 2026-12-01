# Consumption Path Hardening (Dedup, Retry Tiers, Poison Detection & DLQ) — Design Spec

**Date:** 2026-12-01  
**Branch:** `feature/consumption-hardening`  
**Status:** Approved for implementation

## 1. Purpose & Scope

Harden `services/worker` against the real-world failure modes of at-least-once delivery: duplicate deliveries, transient vs. permanent vs. unknown failures, worker-crashing poison messages (`os._exit()` / OOMKill), and operator DLQ inspection & replay.

### In Scope
- **3-tier error taxonomy (`libs/runtime`):** Add `ErrorKind.UNKNOWN` alongside `RETRYABLE` and `TERMINAL`.
- **Consumer-side dedup ledger (`services/worker/worker/dedup.py`):** Redis `SET ... PX` on `mesh:workers:dedup:{group}:{idempotency_key}` with TTL $\ge 2 \times W_{\max}$; skip-and-ack on duplicate, recording `worker_dedup_hits_total`.
- **Retry tiers & atomic Redis ZSET exponential backoff (`services/worker/worker/retry.py`):**
  - `RETRYABLE`: delayed redelivery via Redis ZSET `retry:{topic}:{group}` with backoff `base * 2^attempt` up to `retry_max_attempts` (default 3), then DLQ.
  - `UNKNOWN`: retry once (`unknown_max_retries = 1`, delay `base`), then DLQ.
  - `TERMINAL` / poison envelope: straight to DLQ immediately with full error context headers.
- **Poison crash detection (`libs/adapters/src/adapters/redis_queue.py`):** Pre-delivery `delivery_counts` counter routes worker-crashing messages directly to `{topic}.dlq` with `dlq_reason="poison_max_deliveries"` once `count > max_deliveries` so surviving workers never crash-loop on poison messages.
- **DLQ tooling (`services/worker/worker/dlq.py`, `worker/cli.py`):** `mesh dlq ls`, `mesh dlq inspect <id>`, and `mesh dlq replay <id> [--keep]` re-publishing with fresh delivery count, cleared dedup keys, and `x-replay-*` provenance headers (`XDEL` on replay by default).
- **Prometheus metrics (`worker/metrics.py`):** `worker_dedup_hits_total`, `worker_retries_total{tier}`, `worker_dlq_routed_total{reason}`, `worker_dlq_depth`, `worker_retry_queue_depth`.
- **Typed config & correctness inequality enforcement (`libs/config`):** `dedup_ledger_ttl_seconds > max_redelivery_window_seconds` validated in `AppSettings`.
- **Operator runbook (`docs/runbooks/operating-the-dlq.md`):** "Operating the DLQ".

### Out of Scope
- Producer-side idempotency (done in 2.3 / PR #9).
- Alert-storm rate limiting (6.4).
- Changes to `libs/ports` or `libs/events`.

---

## 2. Dedup Ledger TTL vs. Redelivery Window Correctness Invariant

Let:
$$W_{\max} = (\text{max\_deliveries} \times \text{visibility\_timeout\_seconds}) + \sum_{k=0}^{\text{retry\_max\_attempts}-1} \text{retry\_base\_delay\_seconds} \cdot 2^k$$

To prevent late redeliveries from slipping past an expired processed-message ledger entry and double-executing an already-completed graph:
$$T_{\text{ledger}} > W_{\max}$$

- **Default:** `dedup_ledger_ttl_seconds = None` resolves automatically to $T_{\text{ledger}} = 2 \times W_{\max}$.
- **Validation:** Explicit `dedup_ledger_ttl_seconds <= W_max` raises a Pydantic `ValidationError` at startup.
- **Write ordering:** `mark_processed()` executes **before** `queue.ack(msg)` on `COMPLETED`/`INTERRUPTED` so even a crash between ledger write and Redis `XACK` skips cleanly on redelivery.

---

## 3. Data Flow & Retry / DLQ Contracts

```mermaid
flowchart LR
    IN["Redis Stream\nmesh.alerts.v1"] -->|"count > max_deliveries?\n(os._exit poison)"| DLQ["{topic}.dlq\n(dlq_* headers)"]
    IN -->|"yield msg"| DEDUP{"Dedup Ledger\nmesh:workers:dedup:*"}
    DEDUP -->|"Hit"| SKIP["worker_dedup_hits_total++\nack(msg)"]
    DEDUP -->|"Miss"| RUN["GraphRunner"]
    RUN -->|"COMPLETED / INTERRUPTED"| MARK["mark_processed(PX=T_ledger)\nthen ack(msg)"]
    RUN -->|"RETRYABLE (<3) or UNKNOWN (<1)"| ZSET["Redis ZSET\nretry:{topic}:{group}\n(score = now + base*2^n)\nack original PEL"]
    ZSET -->|"Atomic Lua promoter\nZREM + XADD"| IN
    RUN -->|"TERMINAL or retries exhausted"| DLQ
    CLI["mesh dlq replay <id>"] -->|"Strip dlq_*/x-retry-*\nAdd x-replay-* provenance\nClear dedup keys + XADD + XDEL"| IN
```

### Error Context & Provenance Headers
- **DLQ error context:** `dlq_reason`, `dlq_error_kind`, `dlq_error_type`, `dlq_error_message`, `dlq_node_name`, `dlq_worker_id`, `dlq_delivery_count`, `dlq_failed_at`, `dlq_source_topic`, `dlq_source_group`.
- **Replay provenance:** `x-replay-of-dlq-id`, `x-replayed-at`, `x-replayed-by`, `x-replay-count`, `x-replay-lineage` (forwarded into graph `input_state["replay_provenance"]` by `EventRouter`).

---

## 4. Verification Matrix

| AC / Requirement | Verification |
| :--- | :--- |
| Same event delivered 3× → executes once, 2 dedup hits | Real Redis integration test pushing same `idempotency_key` 3× → `exec_count == 1`, `worker_dedup_hits_total == 2.0`, `XPENDING == 0`. |
| `RetryableRuntimeError` succeeds on attempt 2 → no DLQ | Real Redis ZSET backoff test → succeeds on attempt 2 after backoff delay, `worker_retries_total{tier="retryable"} == 1.0`, `{topic}.dlq` empty (`worker_dlq_depth == 0.0`). |
| Unknown exception retries once then DLQ | Real Redis test raising bare `RuntimeError` → 2 executions (`worker_retries_total{tier="unknown"} == 1.0`), lands in DLQ with `dlq_reason="unknown_retry_exhausted"`. |
| `TerminalRuntimeError` → DLQ immediately with context | Real Redis test → 1 execution (0 retries), DLQ entry preserves `dlq_reason="terminal_error"`, `dlq_error_kind`, `dlq_error_type`, `dlq_error_message`, `dlq_node_name`. |
| Poison calling `os._exit()` → DLQ after threshold, workers stay healthy | Real subprocess workers where poison event triggers `os._exit(42)` → routed to `{topic}.dlq` (`dlq_reason="poison_max_deliveries"`), surviving worker `/healthz == 200` and processes subsequent healthy message. |
| `mesh dlq replay <id>` → succeeds with provenance lineage | CLI `ls`/`inspect`/`replay` against real Redis → DLQ depth `1 -> 0`, worker processes replayed event with `x-replay-of-dlq-id`, `x-replay-count="1"`, `x-replay-lineage`. |
| Dedup TTL vs. redelivery window boundary | Config rejects `T_ledger <= W_max`; runtime test verifies redelivery before TTL skips via ledger while redelivery after TTL expiry re-executes. |
| Runbook page | `docs/runbooks/operating-the-dlq.md` committed with inequality math, metrics, and `mesh dlq` / `kubectl exec` playbooks. |
