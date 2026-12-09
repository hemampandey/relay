COMPOSE := docker compose -f deploy/docker-compose.yml
GOLANGCI_VERSION := v2.16.0

# Local-only connection settings, matching deploy/docker-compose.yml.
LOCAL_ENV := RELAY_DATABASE_URL=postgres://relay:relay@localhost:5432/relay?sslmode=disable \
             RELAY_REDIS_ADDR=localhost:6379

.DEFAULT_GOAL := help
.PHONY: help up down clean migrate migrate-down migrate-force run-api test fmt lint integration loadtest chaos

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-14s %s\n", $$1, $$2}'

up: ## Start Postgres + Redis and apply migrations
	$(COMPOSE) up -d --wait postgres redis
	$(MAKE) migrate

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

run-api: ## Run the API locally against the Compose databases
	$(LOCAL_ENV) go run ./cmd/api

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

integration: ## Integration tests (Phase 1)
	@echo "integration tests arrive in Phase 1"

loadtest: ## k6 load tests (Phase 6)
	@echo "load tests arrive in Phase 6"

chaos: ## Chaos test (Phase 7)
	@echo "chaos test arrives in Phase 7"
