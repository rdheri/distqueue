# DistQueue Makefile.
#
# These targets are thin wrappers over the canonical commands documented in
# README.md. They exist so the common workflows are one word, and so the exact
# flags we benchmarked / chaos-tested with are recorded in version control
# rather than living in someone's shell history.

# Detect docker compose v2 ("docker compose") vs the legacy v1 ("docker-compose")
# binary so the same Makefile works on both. chaos_test.sh does the same probe.
COMPOSE := $(shell if docker compose version >/dev/null 2>&1; then echo "docker compose"; else echo "docker-compose"; fi)

# DSN used by the local (non-Docker) run targets and the integration tests.
# Points at the Postgres that `make up` / `docker compose up postgres` exposes
# on the host. Override on the command line if your Postgres lives elsewhere.
LOCAL_DSN ?= postgres://distqueue:distqueue@localhost:5432/distqueue?sslmode=disable

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help.
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Build / format / static checks
# ---------------------------------------------------------------------------

.PHONY: tidy
tidy: ## Resolve module deps and write go.sum (run once after clone; needs network).
	go mod tidy

.PHONY: build
build: ## Compile both binaries into ./bin.
	@mkdir -p bin
	go build -trimpath -o bin/coordinator ./cmd/coordinator
	go build -trimpath -o bin/worker ./cmd/worker
	go build -trimpath -o bin/bench ./cmd/bench

.PHONY: fmt
fmt: ## Format all Go code.
	gofmt -w .

.PHONY: vet
vet: ## Run go vet.
	go vet ./...

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

.PHONY: test
test: ## Run unit tests (no external dependencies).
	go test ./... -count=1

.PHONY: test-integration
test-integration: ## Run DB-backed integration tests (needs `make up-postgres`).
	DISTQUEUE_TEST_DSN="$(LOCAL_DSN)" go test ./internal/store/ -run Integration -v -count=1

# ---------------------------------------------------------------------------
# Local run (single coordinator + single worker, against host Postgres)
# ---------------------------------------------------------------------------

.PHONY: up-postgres
up-postgres: ## Start only Postgres (for local runs / integration tests).
	$(COMPOSE) up -d postgres

.PHONY: run-coordinator
run-coordinator: ## Run a single bootstrapped coordinator locally on :8080.
	NODE_ID=coord1 \
	HTTP_ADDR=:8080 \
	RAFT_ADDR=127.0.0.1:9080 \
	RAFT_DIR=./data/raft1 \
	RAFT_BOOTSTRAP=true \
	RAFT_PEERS="coord1=127.0.0.1:9080" \
	POSTGRES_DSN="$(LOCAL_DSN)" \
	go run ./cmd/coordinator

.PHONY: run-worker
run-worker: ## Run a single worker locally pointed at the local coordinator.
	WORKER_ID=worker-local \
	COORDINATORS="http://localhost:8080" \
	QUEUE=default \
	CONCURRENCY=4 \
	METRICS_ADDR=:9100 \
	POSTGRES_DSN="$(LOCAL_DSN)" \
	go run ./cmd/worker

# ---------------------------------------------------------------------------
# Docker cluster
# ---------------------------------------------------------------------------

.PHONY: up
up: ## Build & start the full cluster (3 coordinators + 4 workers + Postgres + Prometheus + Grafana).
	$(COMPOSE) up --build -d --scale worker=4

.PHONY: down
down: ## Stop the cluster and delete all volumes (Postgres + Raft state).
	$(COMPOSE) down -v

.PHONY: logs
logs: ## Tail logs from the whole cluster.
	$(COMPOSE) logs -f

.PHONY: ps
ps: ## Show cluster container status.
	$(COMPOSE) ps

# ---------------------------------------------------------------------------
# Chaos / benchmark / demo
# ---------------------------------------------------------------------------

.PHONY: chaos
chaos: ## Run the chaos test (kills workers AND the Raft leader, asserts exactly-once).
	./scripts/chaos_test.sh

.PHONY: bench
bench: ## Run the benchmark against a running cluster (override N=.. C=.. ).
	go run ./cmd/bench -coord http://localhost:8080 $(BENCH_FLAGS)

.PHONY: demo
demo: ## Run the scripted demo (record with: asciinema rec -c 'make demo' demo.cast).
	./scripts/demo.sh
