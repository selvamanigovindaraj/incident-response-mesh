.PHONY: config-docs
config-docs:
	cd libs/config && uv run python -m config.docs > ../../docs/config.md

.PHONY: incident-diagram
incident-diagram:
	cd libs/domain && uv run python -m domain.diagram > ../../docs/incident-lifecycle.md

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
	@echo "Waiting for backbone StatefulSets in mesh-system to be Ready..."
	kubectl rollout status statefulset/postgres -n mesh-system --timeout=3m
	kubectl rollout status statefulset/redis -n mesh-system --timeout=3m

.PHONY: backbone-migrate
backbone-migrate: check-prereqs
	@echo "Running Alembic migrations against in-cluster Postgres..."
	kubectl delete pod mesh-db-migrate -n mesh-system --ignore-not-found
	kubectl run mesh-db-migrate -n mesh-system --rm -i --restart=Never \
		--image=irm-registry:5000/worker:local \
		--overrides='{"apiVersion":"v1","spec":{"automountServiceAccountToken":false,"enableServiceLinks":false,"securityContext":{"runAsNonRoot":true,"runAsUser":10001,"runAsGroup":10001,"fsGroup":10001,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"mesh-db-migrate","image":"irm-registry:5000/worker:local","imagePullPolicy":"Always","command":["/app/.venv/bin/python","-m","db.migrate","upgrade"],"securityContext":{"allowPrivilegeEscalation":false,"readOnlyRootFilesystem":true,"capabilities":{"drop":["ALL"]}},"env":[{"name":"APP_ENV","value":"cluster"},{"name":"POSTGRES__DSN","value":"POSTGRES_DSN"},{"name":"POSTGRES_DSN","valueFrom":{"secretKeyRef":{"name":"postgres-credentials","key":"POSTGRES_DSN"}}}],"volumeMounts":[{"name":"tmp","mountPath":"/tmp"}]}],"volumes":[{"name":"tmp","emptyDir":{}}]}}'

.PHONY: backbone-down
backbone-down: check-prereqs
	helm uninstall mesh-backbone -n mesh-system || true
	kubectl delete namespace mesh-system --ignore-not-found

.PHONY: ingestor-secret
ingestor-secret: check-prereqs
	@TOKEN="$${INGESTOR_WEBHOOK_TOKEN:-$$(openssl rand -hex 24 2>/dev/null || echo irm-local-webhook-bearer)}"; \
	if kubectl get secret ingestor-webhook-token -n mesh-system >/dev/null 2>&1 && [ -z "$${INGESTOR_WEBHOOK_TOKEN:-}" ]; then \
		TOKEN="$$(kubectl get secret ingestor-webhook-token -n mesh-system -o jsonpath='{.data.token}' | base64 -d)"; \
	fi; \
	kubectl create namespace mesh-system --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create secret generic ingestor-webhook-token --from-literal=token="$$TOKEN" -n mesh-system --dry-run=client -o yaml | kubectl apply -f -; \
	kubectl create secret generic ingestor-webhook-token --from-literal=token="$$TOKEN" -n monitoring --dry-run=client -o yaml | kubectl apply -f -

.PHONY: ingestor-build
ingestor-build: check-prereqs
	docker build -t localhost:5001/ingestor:local -f services/ingestor/Dockerfile .
	docker push localhost:5001/ingestor:local

.PHONY: ingestor-up
ingestor-up: ingestor-secret ingestor-build
	helm upgrade --install mesh-ingestor infra/ingestor \
		--namespace mesh-system --create-namespace \
		-f infra/ingestor/values-local.yaml
	@echo "Waiting for ingestor rollout in mesh-system..."
	kubectl rollout status deployment/ingestor -n mesh-system --timeout=3m

.PHONY: ingestor-down
ingestor-down: check-prereqs
	helm uninstall mesh-ingestor -n mesh-system || true

.PHONY: worker-build
worker-build: check-prereqs
	docker build -t localhost:5001/worker:local -f services/worker/Dockerfile .
	docker push localhost:5001/worker:local

.PHONY: worker-up
worker-up: worker-build backbone-migrate
	helm upgrade --install mesh-worker infra/worker \
		--namespace mesh-system --create-namespace \
		-f infra/worker/values-local.yaml
	@echo "Waiting for worker rollout in mesh-system..."
	kubectl rollout status deployment/worker -n mesh-system --timeout=3m

.PHONY: worker-down
worker-down: check-prereqs
	helm uninstall mesh-worker -n mesh-system || true

.PHONY: workers-ls
workers-ls:
	cd services/worker && uv run mesh workers ls

.PHONY: dlq-ls
dlq-ls:
	cd services/worker && uv run mesh dlq ls

.PHONY: bus-tail
bus-tail: check-prereqs
	kubectl exec -n mesh-system redis-0 -- redis-cli XREAD BLOCK 0 STREAMS mesh.alerts.v1 0-0

.PHONY: check-prereqs
check-prereqs:
	@command -v docker >/dev/null 2>&1 || { echo >&2 "docker is required but not installed. Aborting."; exit 1; }
	@command -v k3d >/dev/null 2>&1 || { echo >&2 "k3d is required but not installed. Aborting."; exit 1; }
	@command -v kubectl >/dev/null 2>&1 || { echo >&2 "kubectl is required but not installed. Aborting."; exit 1; }
	@command -v helm >/dev/null 2>&1 || { echo >&2 "helm is required but not installed. Aborting."; exit 1; }
	@command -v jq >/dev/null 2>&1 || { echo >&2 "jq is required but not installed. Aborting."; exit 1; }
	@echo "All prerequisites found."

.PHONY: cluster-up
cluster-up: check-prereqs
	k3d cluster create --config infra/cluster/k3d.yaml

.PHONY: cluster-down
cluster-down: check-prereqs
	k3d cluster delete --config infra/cluster/k3d.yaml

.PHONY: cluster-status
cluster-status: check-prereqs
	k3d cluster list
	kubectl get nodes -o wide

.PHONY: test-registry
test-registry: check-prereqs
	@echo "Testing registry push..."
	docker pull alpine:latest
	docker tag alpine:latest localhost:5001/test-image:latest
	docker push localhost:5001/test-image:latest
	@echo "Testing registry pull from within cluster..."
	kubectl run registry-test --image=irm-registry:5000/test-image:latest --restart=Never --rm -i --tty -- sh -c "command -v sh"

.PHONY: victim-up
victim-up: check-prereqs
	helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts
	helm repo update open-telemetry
	helm upgrade --install opentelemetry-demo open-telemetry/opentelemetry-demo --version 0.41.0 \
		--namespace victim --create-namespace \
		-f infra/victim/values-local.yaml
	@echo "Waiting for all pods in victim namespace to be Ready (this may take up to 10 minutes)..."
	kubectl wait --for=condition=ready pod --all -n victim --timeout=10m

.PHONY: victim-down
victim-down: check-prereqs
	helm uninstall opentelemetry-demo -n victim || true
	kubectl delete namespace victim --ignore-not-found

.PHONY: victim-smoke
victim-smoke: check-prereqs
	./services/scenario-runner/scripts/smoke-test.sh

.PHONY: monitoring-up
monitoring-up: check-prereqs ingestor-secret
	helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
	helm repo update prometheus-community
	helm upgrade --install prometheus prometheus-community/kube-prometheus-stack --version 62.3.1 \
		--namespace monitoring --create-namespace \
		-f infra/monitoring/values-local.yaml
	kubectl apply -f infra/monitoring/alert-echo.yaml
	@echo "Waiting for monitoring pods to be Ready..."
	kubectl wait --for=condition=ready pod -l app.kubernetes.io/instance=prometheus -n monitoring --timeout=5m
	kubectl wait --for=condition=ready pod -l app=alert-echo -n monitoring --timeout=2m

.PHONY: monitoring-down
monitoring-down: check-prereqs
	helm uninstall prometheus -n monitoring || true
	kubectl delete namespace monitoring --ignore-not-found

.PHONY: generate-fixtures
generate-fixtures: check-prereqs
	cd services/scenario-runner && ./scripts/generate-alert-fixtures.sh

.PHONY: chaos-up
chaos-up: check-prereqs
	helm repo add chaos-mesh https://charts.chaos-mesh.org
	helm repo update chaos-mesh
	helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh --version 2.7.0 \
		--namespace chaos --create-namespace \
		-f infra/chaos/values-local.yaml
	@echo "Waiting for Chaos Mesh to be Ready..."
	kubectl wait --for=condition=ready pod -l app.kubernetes.io/instance=chaos-mesh -n chaos --timeout=5m

.PHONY: chaos-down
chaos-down: check-prereqs
	helm uninstall chaos-mesh -n chaos || true
	kubectl delete namespace chaos --ignore-not-found

.PHONY: chaos-dashboard
chaos-dashboard: check-prereqs
	@echo "Access the dashboard at http://localhost:2333"
	kubectl port-forward -n chaos svc/chaos-dashboard 2333:2333

.PHONY: chaos
chaos: check-prereqs
	@if [ -z "$(RUN)" ]; then echo "Error: Must specify experiment (e.g., make chaos RUN=pod-kill)"; exit 1; fi
	./services/scenario-runner/scripts/run-chaos.sh $(RUN)

.PHONY: scenario
scenario:
	@if [ -z "$(RUN)" ]; then echo "Usage: make scenario RUN=<id>"; exit 1; fi
	cd services/scenario-runner && uv run python scripts/run-scenario.py $(RUN)

.PHONY: validate
validate:
	cd services/scenario-runner && uv run python scenarios/validate.py

.PHONY: aws-up
aws-up:
	./services/scenario-runner/scripts/aws-deploy.sh

.PHONY: aws-down
aws-down:
	./services/scenario-runner/scripts/aws-teardown.sh
