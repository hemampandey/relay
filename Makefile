COMPOSE := docker compose -f deploy/docker-compose.yml
GOLANGCI_VERSION := v2.16.0

.DEFAULT_GOAL := help
.PHONY: help up down clean migrate migrate-down migrate-force logs ps test fmt lint integration loadtest chaos

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-14s %s\n", $$1, $$2}'

up: ## Build and start the whole stack (databases, api, workers, scheduler, mock LLM, Prometheus, Grafana)
	$(COMPOSE) up -d --wait postgres redis
	$(MAKE) migrate
	$(COMPOSE) up -d --build --wait mockllm api worker scheduler prometheus grafana
	@echo "Dashboard + API http://localhost:8080 | Grafana http://localhost:3000 | Prometheus http://localhost:9090"

down: ## Stop the stack (data is kept)
	$(COMPOSE) down

clean: ## Stop the stack AND delete its data volumes
	$(COMPOSE) down -v

migrate: ## Apply all pending migrations
	$(COMPOSE) run --rm migrate up

migrate-down: ## Roll back the most recent migration
	$(COMPOSE) run --rm migrate down 1

migrate-force: ## Clear a "dirty" flag after a failed migration: make migrate-force V=1
	@test -n "$(V)" || { echo "usage: make migrate-force V=<version>"; exit 1; }
	$(COMPOSE) run --rm migrate force $(V)

logs: ## Follow logs of the api, workers and scheduler
	$(COMPOSE) logs -f api worker scheduler

ps: ## Show running containers
	$(COMPOSE) ps

test: ## Unit tests with the race detector
	go test -race -count=1 ./...

fmt: ## Format code
	gofmt -w .

lint: ## Run golangci-lint (local binary if installed, otherwise Docker)
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		docker run --rm -v "$(CURDIR)":/app -w /app golangci/golangci-lint:$(GOLANGCI_VERSION) golangci-lint run; \
	fi

integration: ## Integration tests against real Postgres + Redis containers (needs Docker)
	go test -race -count=1 -tags=integration ./integration/...

loadtest: ## Benchmarks (k6): enqueue rate sweep + worker scaling. Results in loadtest/results/
	./loadtest/run.sh all

chaos: ## Chaos test: 100k jobs, kill a random worker every 10s, then verify nothing was lost
	./chaos/run.sh
