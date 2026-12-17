.DEFAULT_GOAL := help
PACKAGES := -p opkit -p order_service -p inventory_service -p payment_service -p shipping_service -p notification_service

help: ## Show this help
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

install: ## Install the Python workspace (uv) and the dashboard (npm)
	uv sync --all-packages
	cd dashboard && npm ci

up: ## Build and start the whole platform with docker compose
	docker compose up -d --build --wait

down: ## Stop everything and delete the data volumes
	docker compose down -v

logs: ## Follow the logs of the five services
	docker compose logs -f order inventory payment shipping notification

lint: ## Ruff lint + format check and strict mypy
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy $(PACKAGES)

test: ## Unit + integration tests (Testcontainers starts Postgres and RabbitMQ)
	uv run pytest --cov --cov-report=term

e2e: ## End-to-end and chaos tests against the running compose stack
	uv run pytest -m e2e tests/e2e -v

load: ## 60 s load test with Locust against the running stack (headless)
	uv run locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8001

replay-dlq: ## Re-drive dead letters: make replay-dlq QUEUE=payment-service
	docker compose exec $(subst -service,,$(QUEUE)) python -m opkit.dlq replay $(QUEUE)

.PHONY: help install up down logs lint test e2e load replay-dlq
