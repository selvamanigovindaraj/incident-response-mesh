# Operating the DLQ

Operational runbook for inspecting, triaging, and safely replaying dead-lettered messages in `services/worker`.

---

## 1. Architecture Overview

`services/worker` processes events from Redis Streams (`mesh.alerts.v1` by default, consumer group `mesh-workers`) under **at-least-once** delivery. Three layered mechanisms protect the consumption path from duplicate execution, transient faults, and worker-crashing poison messages:

```mermaid
flowchart LR
    IN["Redis Stream\nmesh.alerts.v1"] -->|"delivery_count > max_deliveries\n(crash / poison guard)"| DLQ["Dead-Letter Stream\nmesh.alerts.v1.dlq"]
    IN -->|"yield message"| DEDUP{"Dedup Ledger\nmesh:workers:dedup:{group}:{key}"}
    DEDUP -->|"Hit"| SKIP["worker_dedup_hits_total++\nXACK"]
    DEDUP -->|"Miss"| RUN["GraphRunner"]
    RUN -->|"COMPLETED / INTERRUPTED"| MARK["mark_processed(PX=T_ledger)\nthen XACK"]
    RUN -->|"RETRYABLE (< 3) or UNKNOWN (< 1)"| ZSET["Redis ZSET\nretry:{topic}:{group}\n(score = now + base * 2^n)\nXACK original PEL"]
    ZSET -->|"Atomic Lua promoter\nZRANGEBYSCORE + ZREM + XADD"| IN
    RUN -->|"TERMINAL, invalid, or retries exhausted"| DLQ
    CLI["mesh dlq replay <id>"] -->|"Strip dlq_*/x-retry-*\nAdd x-replay-* provenance\nClear dedup keys + XADD (+ XDEL)"| IN
```

### 1.1 Three-Tier Error Retry Policy

Every exception raised during graph execution is classified by `runtime.errors.classify_error(exc)` into one of three tiers:

| Tier (`ErrorKind`) | Typical Exceptions | Retry Behavior | Backoff Schedule (defaults) | DLQ Reason on Exhaustion |
| :--- | :--- | :--- | :--- | :--- |
| **`RETRYABLE`** | `RetryableRuntimeError`, `TimeoutError`, `OperationalError`, transient network/DB errors | Scheduled in Redis ZSET `retry:{topic}:{group}` up to `WORKER__RETRY_MAX_ATTEMPTS` (default **`3`**) | Exponential: `retry_base_delay_seconds * 2^k` → **2s, 4s, 8s** | `retry_exhausted` |
| **`UNKNOWN`** | Unclassified exceptions (e.g., bare `RuntimeError`) | Single retry via the same Redis ZSET (`WORKER__UNKNOWN_MAX_RETRIES`, default **`1`**) | `retry_base_delay_seconds` → **2s** | `unknown_retry_exhausted` |
| **`TERMINAL`** | `TerminalRuntimeError`, `ValueError`, `GraphRecursionError`, permanent validation/domain failures | **0 retries** — routed immediately to `{topic}.dlq` with full error context headers | None | `terminal_error` |

Messages that fail envelope deserialization or routing validation before execution are also routed immediately to `{topic}.dlq` with `dlq_reason="invalid_message"`.

When a retry is scheduled, the worker writes the serialized envelope to the sorted set `retry:{topic}:{group}` with score `now + delay_seconds` and `XACK`s the original PEL entry so the worker slot is freed immediately. A background promoter loop (`retry_poll_interval_seconds`, default `0.2s`) executes an atomic Lua script (`ZRANGEBYSCORE` → `ZREM` → `XADD`) to move due retries back onto `{topic}`.

### 1.2 Pre-Delivery Crash-Poison Guard (`poison_max_deliveries`)

If a message triggers a hard crash (`os._exit()`, OOMKill, segfault) before the worker can catch an exception or `XACK`, Redis keeps the message in the consumer group's Pending Entries List (PEL). After `QUEUE__VISIBILITY_TIMEOUT_SECONDS` (default `30s`), another worker reclaims it via `XAUTOCLAIM`.

To prevent a single poison payload from crash-looping the entire worker fleet:
- `RedisStreamQueue` increments a pre-delivery counter at `delivery_counts:{topic}:{group}:{msg_id}` **before** yielding the message to the worker.
- Once `delivery_count > QUEUE__MAX_DELIVERIES` (default **`3`**), the queue bypasses execution entirely and routes the raw entry directly to `{topic}.dlq` with:
  - `dlq_reason = "poison_max_deliveries"`
  - `dlq_error_kind = "poison"`
  - `dlq_delivery_count = "<count>"`
  - `dlq_source_topic`, `dlq_source_group`, `dlq_failed_at`
- Surviving workers remain healthy (`/healthz == 200`) and continue draining subsequent messages.

### 1.3 Consumer-Side Processed-Message Dedup Ledger

To protect against duplicate deliveries (network retries, redelivery after worker crash between graph completion and `XACK`, or duplicate upstream publishes), `services/worker` maintains a Redis dedup ledger:

- **Key:** `mesh:workers:dedup:{group}:{idempotency_key}`
- **Write primitive:** `SET <key> 1 PX <T_ledger_ms>`
- **Check-before-run:** Before invoking `GraphRunner`, the worker checks the ledger. On a hit, it increments `worker_dedup_hits_total` and immediately `XACK`s the message without re-executing the graph.
- **Crash-safe write ordering:** On `COMPLETED` or `INTERRUPTED`, `mark_processed()` executes **before** `queue.ack(msg)`. Even if the worker crashes in the window between the ledger write and Redis `XACK`, the redelivered message hits the ledger and skips cleanly.

---

## 2. Correctness Inequality: Dedup Ledger TTL vs. Max Redelivery Window

### 2.1 Formula

Let $W_{\max}$ be the worst-case time span over which a single message can still be reclaimed or retried by the consumption pipeline:

```text
W_max = (max_deliveries * visibility_timeout_seconds)
        + sum(retry_base_delay_seconds * 2^k for k in 0..retry_max_attempts-1)
```

To guarantee that no late redelivery can slip past an expired dedup entry, the dedup ledger TTL $T_{\text{ledger}}$ **must strictly exceed** $W_{\max}$:

```text
T_ledger > W_max
```

When `WORKER__DEDUP_LEDGER_TTL_SECONDS` is omitted (`None`), `AppSettings` automatically computes a safe 2× margin:

```text
T_ledger = 2 * W_max
```

### 2.2 Worked Default Calculation

Using the default settings from `libs/config` (`QueueSettings` + `WorkerSettings`):

| Setting | Environment Variable | Default |
| :--- | :--- | :--- |
| `queue.max_deliveries` | `QUEUE__MAX_DELIVERIES` | `3` |
| `queue.visibility_timeout_seconds` | `QUEUE__VISIBILITY_TIMEOUT_SECONDS` | `30.0` s |
| `worker.retry_max_attempts` | `WORKER__RETRY_MAX_ATTEMPTS` | `3` |
| `worker.retry_base_delay_seconds` | `WORKER__RETRY_BASE_DELAY_SECONDS` | `2.0` s |
| `worker.dedup_ledger_ttl_seconds` | `WORKER__DEDUP_LEDGER_TTL_SECONDS` | `None` (`2 * W_max`) |

Substituting the defaults:

```text
W_max    = (3 * 30) + (2 * 2^0 + 2 * 2^1 + 2 * 2^2)
         = 90 + (2 + 4 + 8)
         = 104 s

T_ledger = 2 * 104 s
         = 208 s
```

### 2.3 Startup Enforcement & Why Violating It Causes Silent Double-Execution

`AppSettings` validates `T_ledger > W_max` at startup and refuses to boot (raising a Pydantic `ValidationError`) if an operator explicitly configures `WORKER__DEDUP_LEDGER_TTL_SECONDS <= W_max`.

**Why this matters:** Suppose a worker finishes executing a graph and records `mesh:workers:dedup:{group}:{idempotency_key}` at $t = 0$, but crashes or suffers a network partition before Redis receives `XACK` (or a previously scheduled retry / pending reclaim is still outstanding). That message can legitimately be redelivered up to $W_{\max}$ seconds later. If $T_{\text{ledger}} \le W_{\max}$, Redis evicts the dedup key **before** the redelivery window closes. When the late redelivery arrives, the dedup check misses and the worker **silently executes the already-completed graph a second time** — duplicating incident state mutations, external notifications, or remediation actions with no error logged.

> **Rule of thumb:** Whenever you increase `QUEUE__VISIBILITY_TIMEOUT_SECONDS`, `QUEUE__MAX_DELIVERIES`, `WORKER__RETRY_MAX_ATTEMPTS`, or `WORKER__RETRY_BASE_DELAY_SECONDS`, either leave `WORKER__DEDUP_LEDGER_TTL_SECONDS` unset (so it tracks `2 * W_max` automatically) or recompute and raise `WORKER__DEDUP_LEDGER_TTL_SECONDS` strictly above the new `W_max`.

---

## 3. Prometheus Metrics & Alert Signals (Milestone 8.2)

Each worker exposes `/metrics` on port `8081` (scraped via pod annotations `prometheus.io/scrape: "true"`).

| Metric | Type | Labels | Meaning | Suggested Alert Signal (Milestone 8.2) |
| :--- | :--- | :--- | :--- | :--- |
| `worker_dlq_depth` | Gauge | — | Current entry count (`XLEN`) in `{topic}.dlq` | **Warning:** `worker_dlq_depth > 0` for `5m`<br>**Critical:** `worker_dlq_depth > 10` or monotonic growth over `15m` |
| `worker_dlq_routed_total` | Counter | `reason` (`terminal_error`, `poison_max_deliveries`, `retry_exhausted`, `unknown_retry_exhausted`, `invalid_message`) | Cumulative messages routed to DLQ by failure reason | **Warning:** `increase(worker_dlq_routed_total[5m]) > 0`<br>**Critical (page):** `increase(worker_dlq_routed_total{reason="poison_max_deliveries"}[5m]) > 0` |
| `worker_retries_total` | Counter | `tier` (`retryable`, `unknown`) | Cumulative messages scheduled for delayed retry | **Warning:** `rate(worker_retries_total[5m]) > 0.5` sustained `10m` (signals downstream degradation or unclassified exceptions) |
| `worker_dedup_hits_total` | Counter | — | Cumulative duplicate deliveries skipped via consumer dedup ledger | **Warning:** sudden spike in `rate(worker_dedup_hits_total[5m])` (indicates worker crash/restart churn, upstream redelivery storm, or `visibility_timeout_seconds` shorter than p99 graph latency) |
| `worker_retry_queue_depth` | Gauge | — | Current entry count (`ZCARD`) waiting in `retry:{topic}:{group}` | **Warning:** `worker_retry_queue_depth > 20` for `5m` (transient outage backing up or retry promoter stalled) |

Useful quick PromQL checks:

```promql
# DLQ routing rate broken down by failure reason
sum by (reason) (increase(worker_dlq_routed_total[15m]))

# Ratio of dedup skips to processed messages
sum(rate(worker_dedup_hits_total[5m])) / clamp_min(sum(rate(worker_messages_total[5m])), 1e-6)

# Retry backlog and DLQ depth side by side
max(worker_retry_queue_depth)
max(worker_dlq_depth)
```

---

## 4. Operator Triage & Replay Playbook

All `mesh dlq` commands resolve Redis from `--redis-url`, `QUEUE__REDIS_URL`, `REDIS_URL`, or `redis://localhost:6379/0` (in that order). Local convenience target: `make dlq-ls`.

### Step 1 — List DLQ Entries

```bash
# Default topic (mesh.alerts.v1 -> mesh.alerts.v1.dlq), up to 50 entries
mesh dlq ls --topic mesh.alerts.v1 --limit 50

# Machine-readable JSON output for scripting / jq filtering
mesh dlq ls --topic mesh.alerts.v1 --limit 50 --json
```

Key columns in the table: `DLQ_ID`, `EVENT_TYPE`, `IDEMPOTENCY_KEY`, `REASON`, `ERROR_KIND`, `DELIVERIES`, `REPLAYS`, `FAILED_AT`.

### Step 2 — Inspect a Specific DLQ Entry

```bash
mesh dlq inspect <dlq_id> --topic mesh.alerts.v1
```

Review the structured output carefully:
- **Envelope:** `idempotency_key`, `schema_version`, `payload`, `trace_context`
- **DLQ error context headers:** `dlq_reason`, `dlq_error_kind`, `dlq_error_type`, `dlq_error_message`, `dlq_node_name`, `dlq_worker_id`, `dlq_delivery_count`, `dlq_failed_at`, `dlq_source_topic`, `dlq_source_group`
- **Replay provenance (if previously replayed):** `x-replay-of-dlq-id`, `x-replayed-at`, `x-replayed-by`, `x-replay-count`, `x-replay-lineage`

### Step 3 — Decision Tree by `dlq_reason`

Never replay blindly. Use `dlq_reason` from Step 2 to choose the right remediation before touching the queue:

| `dlq_reason` | What Happened | Action Before Replay | Safe to Replay? |
| :--- | :--- | :--- | :--- |
| **`terminal_error`** | Deterministic permanent failure (`TerminalRuntimeError`, `ValueError`, `GraphRecursionError`, missing route/graph). Executed once, 0 retries. | Inspect `dlq_error_type`, `dlq_error_message`, and `dlq_node_name`. Fix the code/configuration/routing bug and roll out the fixed worker image. If the event itself is permanently invalid, archive/discard instead of replaying. | **Only after deploying fix** |
| **`poison_max_deliveries`** | Worker process hard-crashed (`os._exit()`, OOMKill, segfault) on this message more than `max_deliveries` times. Routed pre-delivery by `RedisStreamQueue`. | **STOP — do NOT replay yet.** Inspect worker pod exit codes/OOM events (`kubectl describe pod -n mesh-system -l app.kubernetes.io/name=worker`) and message payload size/shape. Patch the crash bug or adjust memory limits and roll out first; otherwise replay will crash workers again. | **Only after crash fix is live** |
| **`retry_exhausted`** | `RETRYABLE` transient error failed across all `retry_max_attempts` (default 3 retries / 14s total backoff). | Verify the downstream dependency (Postgres, Redis, LLM provider, external API) has recovered and worker `/readyz` is healthy. | **Yes, once dependency is healthy** |
| **`unknown_retry_exhausted`** | Unclassified exception (e.g., bare `RuntimeError`) failed on initial attempt and 1 retry. | Inspect `dlq_error_type`, `dlq_error_message`, and `dlq_node_name`. Determine whether the failure was transient or a bug; classify explicitly in `libs/runtime` if recurring. Deploy fix if code-related. | **After confirming cause / fix** |
| **`invalid_message`** | Malformed JSON/envelope or failed wire-schema validation before graph execution. | Do **not** replay as-is — it will fail validation again. Fix the producer/ingestor contract, emit a corrected event upstream if needed, and delete/archive the malformed DLQ entry. | **No (fix upstream)** |

### Step 4 — Safe Replay

Once root cause is resolved, replay the entry back onto the source stream:

```bash
mesh dlq replay <dlq_id> \
  --topic mesh.alerts.v1 \
  --group mesh-workers \
  --replayed-by "oncall-alice"
```

Pass `--keep` if you need to retain the original DLQ record for audit inspection (note: keeping it leaves `worker_dlq_depth >= 1` until deleted):

```bash
mesh dlq replay <dlq_id> \
  --topic mesh.alerts.v1 \
  --group mesh-workers \
  --keep \
  --replayed-by "oncall-alice"
```

**What `mesh dlq replay` guarantees:**
1. **Strips stale failure metadata:** Removes prior `dlq_*` and `x-retry-*` headers so the worker treats the replay cleanly.
2. **Stamps replay provenance headers:**
   - `x-replay-of-dlq-id`: the DLQ Redis stream entry ID being replayed
   - `x-replayed-at`: UTC ISO-8601 timestamp
   - `x-replayed-by`: operator identity (`--replayed-by`, defaulting to current OS user)
   - `x-replay-count`: incremented string counter (`"1"`, `"2"`, …)
   - `x-replay-lineage`: comma-separated chain of DLQ IDs across repeated replays (forwarded into graph `input_state["replay_provenance"]` by `EventRouter`)
3. **Clears dedup keys:** Deletes both the consumer dedup key (`mesh:workers:dedup:{group}:{idempotency_key}`) and producer dedup key (`dedup:{topic}:{idempotency_key}`) so the replayed event is not skipped as a duplicate.
4. **Fresh delivery count:** Publishes via `XADD` to `{topic}`, assigning a brand-new Redis Stream ID and therefore a fresh `delivery_counts:{topic}:{group}:{new_msg_id}` counter starting at `1`.
5. **DLQ cleanup:** Removes `<dlq_id>` from `{topic}.dlq` via `XDEL` by default (skipped when `--keep` is set).

### Step 5 — Post-Replay Verification

Verify the replayed message was consumed cleanly and did not bounce back into retries or the DLQ:

1. **DLQ depth is zero (`worker_dlq_depth == 0`):**
   - `mesh dlq ls --topic mesh.alerts.v1` reports no remaining entries (or check `XLEN mesh.alerts.v1.dlq == 0` and `/metrics` `worker_dlq_depth 0.0`).
2. **Pending Entries List is drained (`XPENDING == 0`):**
   - `redis-cli XPENDING mesh.alerts.v1 mesh-workers` returns `0` pending messages.
3. **Retry queue is drained (`worker_retry_queue_depth == 0`):**
   - `redis-cli ZCARD retry:mesh.alerts.v1:mesh-workers` returns `0`.
4. **Workers are healthy and heartbeating:**
   - `mesh workers ls` shows all expected replicas with recent `AGE_S` and `ACTIVE == 0` once idle.
   - Check Postgres `audit` / `checkpoint` tables for the replayed run's completion record and `replay_provenance`.

---

## 5. In-Cluster Kubernetes One-Liners

Run `mesh dlq` directly inside a running worker pod in namespace `mesh-system` (the container already has `QUEUE__REDIS_URL` configured and `/app/.venv/bin/mesh` installed):

```bash
# List DLQ entries (human-readable table)
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh dlq ls --topic mesh.alerts.v1 --limit 50

# List DLQ entries as JSON
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh dlq ls --topic mesh.alerts.v1 --limit 50 --json

# Inspect a specific DLQ entry
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh dlq inspect <dlq_id> --topic mesh.alerts.v1

# Replay a DLQ entry with operator attribution
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh dlq replay <dlq_id> \
  --topic mesh.alerts.v1 \
  --group mesh-workers \
  --replayed-by "$USER"

# Replay while retaining the DLQ record for audit
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh dlq replay <dlq_id> \
  --topic mesh.alerts.v1 \
  --group mesh-workers \
  --keep \
  --replayed-by "$USER"
```

### Post-Replay Cluster Verification One-Liners

```bash
# Check live worker fleet heartbeats
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/mesh workers ls

# Confirm DLQ length, PEL pending count, and retry ZSET depth directly in Redis
kubectl exec -n mesh-system redis-0 -- redis-cli XLEN mesh.alerts.v1.dlq
kubectl exec -n mesh-system redis-0 -- redis-cli XPENDING mesh.alerts.v1 mesh-workers
kubectl exec -n mesh-system redis-0 -- redis-cli ZCARD retry:mesh.alerts.v1:mesh-workers

# Scrape DLQ/retry/dedup metrics from a worker pod
kubectl exec -n mesh-system deploy/worker -- /app/.venv/bin/python -c \
  "import urllib.request; print('\n'.join(l for l in urllib.request.urlopen('http://127.0.0.1:8081/metrics').read().decode().splitlines() if l.startswith('worker_')))"
```
