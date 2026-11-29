# HookFlow developer commands. Requires GNU make (Linux, macOS, WSL, Git Bash).
# Windows PowerShell users: see scripts/*.ps1 and the README.

GO            ?= go
GO_IMAGE      ?= golang:1.26
PKG           := ./...
INTEGRATION   := ./tests/integration/...

.PHONY: help build test test-race test-race-docker test-integration vet fmt fmt-check \
        up down logs migrate-up migrate-down ps clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

build: ## Build all binaries into ./bin
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/ ./cmd/...

test: ## Run unit tests
	$(GO) test $(PKG)

test-race: ## Run unit tests with the race detector (needs cgo)
	CGO_ENABLED=1 $(GO) test -race $(PKG)

test-race-docker: ## Run unit + integration tests with -race inside a Linux container
	./scripts/test-race.sh

test-integration: ## Run integration tests (needs Docker for testcontainers)
	$(GO) test -tags=integration -count=1 -v $(INTEGRATION)

vet: ## Run go vet (including integration-tagged files)
	$(GO) vet $(PKG)
	$(GO) vet -tags=integration $(PKG)

fmt: ## Format code
	gofmt -w cmd internal migrations tests

fmt-check: ## Fail if code is not formatted
	@test -z "$$(gofmt -l cmd internal migrations tests)" || (gofmt -l cmd internal migrations tests; exit 1)

up: ## Start the local stack
	docker compose up --build -d

down: ## Stop the local stack
	docker compose down

logs: ## Follow api and worker logs
	docker compose logs -f api worker

ps: ## Show stack status
	docker compose ps

migrate-up: ## Apply migrations (uses DATABASE_URL)
	$(GO) run ./cmd/migrate up

migrate-down: ## Roll back one migration (uses DATABASE_URL)
	$(GO) run ./cmd/migrate down -steps 1

clean: ## Remove build output
	rm -rf bin
