# Payment platform developer tooling.
.PHONY: run test lint format build migrate worker saga outbox load-test clean

run: ## Start the full local stack
	docker compose up --build

test: ## Run the test suite (zero external services required)
	@docker compose -f docker-compose.test.yml up -d || true
	python -m pytest tests/ -v --tb=short
	@docker compose -f docker-compose.test.yml down || true

lint: ## Lint and format-check
	ruff check .
	black --check .

format: ## Auto-format code
	black .
	ruff check . --fix

build: ## Build all four service images
	docker build -f docker/api.Dockerfile -t payment-api .
	docker build -f docker/worker.Dockerfile -t payment-worker .
	docker build -f docker/saga.Dockerfile -t payment-saga .
	docker build -f docker/outbox.Dockerfile -t payment-outbox .

migrate: ## Run database migrations
	python -m alembic -c db/migrations/alembic.ini upgrade head

worker: ## Run the QoS worker
	python -m worker.consumer

saga: ## Run the saga recovery process
	python -m saga.orchestrator

outbox: ## Run the outbox poller
	python -m outbox.poller

load-test: ## Run the k6 load test
	k6 run load-tests/k6_payment_load.js

clean: ## Tear down the local stack
	docker compose down -v --remove-orphans
