# foodpanda order saga on Temporal: local demo.
COMPOSE ?= $(shell if docker compose version >/dev/null 2>&1; then echo "docker compose"; else echo docker-compose; fi)
IMAGE   := foodpanda-temporal-demo/app:local

.DEFAULT_GOAL := help
.PHONY: help up down reset image cli test logs ps psql \
        demo-happy demo-decline demo-flaky demo-no-rider demo-crash demo-refund-crash

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

up: image cli ## Build and start the stack, wait until workers are ready
	$(COMPOSE) up -d --no-build
	@./scripts/wait-ready.sh

image: ## Build the service image (all Go binaries)
	docker build -t $(IMAGE) .

cli: ## Build bin/foodctl (skipped when Go is not installed)
	@if command -v go >/dev/null 2>&1; then go build -o bin/foodctl ./cmd/foodctl; \
	else echo "Go not found: scripts will run foodctl in a container"; fi

down: ## Stop the stack (keeps data)
	$(COMPOSE) down

reset: ## Stop the stack and delete all data
	$(COMPOSE) down -v

test: ## Run workflow tests (time skipping, no Docker needed)
	go test -race -count=1 ./...

logs: ## Follow the workers' logs
	$(COMPOSE) logs -f --tail=20 orchestrator order-svc payment-svc delivery-svc billing-svc

ps: ## Show containers
	$(COMPOSE) ps -a

psql: ## Open psql on the foodpanda database
	$(COMPOSE) exec postgres psql -U postgres -d foodpanda

demo-happy: cli ## Scenario: happy path
	@./scripts/demo-happy.sh
demo-decline: cli ## Scenario: payment declined → PAYMENT_FAILED
	@./scripts/demo-payment-decline.sh
demo-flaky: cli ## Scenario: flaky gateway → automatic retries
	@./scripts/demo-flaky.sh
demo-no-rider: cli ## Scenario: no rider in 60s → refund
	@./scripts/demo-no-rider.sh
demo-crash: cli ## Scenario: kill services mid-order → recovery
	@./scripts/demo-crash.sh
demo-refund-crash: cli ## Scenario: crash after the refund commits → no double refund
	@./scripts/demo-refund-crash.sh
