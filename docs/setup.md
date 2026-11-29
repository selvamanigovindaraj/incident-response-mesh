# Local Setup Guide

This project relies on a local Kubernetes cluster using `k3d`.

## Prerequisites

1. **Docker**: Ensure the Docker daemon is running.
2. **Version Manager**: We use `.tool-versions` (compatible with `asdf` or `mise`) to pin dependencies. Install these pinned versions:
   - `k3d`
   - `kubectl`
   - `helm`

## Available Commands

- `make check-prereqs`: Validates all required CLIs are available.
- `make cluster-up`: Provisions a 3-node k3d cluster with a local registry (`irm-registry`) mapped to localhost:5001. Port bindings include 8080, 8443, 3000, 9090, 9093.
- `make cluster-status`: Prints the status of the k3d cluster and kubernetes nodes.
- `make cluster-down`: Destroys the cluster and local registry.
- `make test-registry`: End-to-end smoke test validating the local registry works internally and externally.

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
