.DEFAULT_GOAL := help
COMPOSE := docker compose
DAG := chicago_taxi_pipeline

.PHONY: help env up down clean ps logs rerun status test lint format dev-install

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

env: ## Create .env from .env.example (if missing)
	@test -f .env || cp .env.example .env

up: env ## Build and start the whole stack (the DAG starts automatically)
	$(COMPOSE) up -d --build
	@echo ""
	@echo "  Airflow   http://localhost:8080  (admin / admin)"
	@echo "  MinIO     http://localhost:9001  (minioadmin / minioadmin123)"
	@echo "  Spark     http://localhost:8081"
	@echo "  Marquez   http://localhost:3001  (lineage)"
	@echo "  Metabase  http://localhost:3000  (admin@example.com / Chicago-Taxi-2023)"

down: ## Stop the stack (keeps data)
	$(COMPOSE) down

clean: ## Stop the stack and delete all data volumes
	$(COMPOSE) down -v --remove-orphans

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Follow scheduler logs (task + Spark driver output)
	$(COMPOSE) logs -f airflow-scheduler

MONTH ?= 2023-01-01
rerun: ## Re-run one month end-to-end (idempotent), e.g. make rerun MONTH=2023-02-01
	$(COMPOSE) exec airflow-scheduler airflow tasks clear $(DAG) -s $(MONTH) -e $(MONTH) --yes

status: ## List DAG runs and their state
	$(COMPOSE) exec airflow-scheduler airflow dags list-runs -d $(DAG)

dev-install: ## Install local dev dependencies (needs Python 3.10 + Java 17)
	pip install -r requirements-dev.txt

test: ## Run unit tests (PySpark local mode)
	pytest

lint: ## Lint + format check
	ruff check . && ruff format --check .

format: ## Auto-format the code
	ruff check --fix . && ruff format .
