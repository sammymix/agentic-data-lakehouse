# ─────────────────────────────────────────────────────────────
# Agentic Data Lakehouse — Makefile
# ─────────────────────────────────────────────────────────────

# Terminal colors
RESET  := \033[0m
GREEN  := \033[0;32m
YELLOW := \033[0;33m
RED    := \033[0;31m
CYAN   := \033[0;36m
BOLD   := \033[1m

# Project config
COMPOSE              := docker compose
COMPOSE_PROJECT_NAME := $(shell basename $(CURDIR) | tr '[:upper:]' '[:lower:]' | tr ' ' '-')
KAFKA_CONTAINER      := kafka
MINIO_CONTAINER      := minio
POSTGRES_CONTAINER   := postgres
DBT_DIR              := src/dbt_project

# Load .env if it exists (for POSTGRES_USER, POSTGRES_DB, etc.)
-include .env
export

# ─── Default ──────────────────────────────────────────────────
.DEFAULT_GOAL := help

.PHONY: help up down restart logs \
        kafka-create-topics minio-setup \
        psql dbt-run dbt-test ge-checkpoint verify clean

help:
	@echo ""
	@echo "$(BOLD)$(CYAN)Agentic Data Lakehouse$(RESET)"
	@echo "$(CYAN)────────────────────────────────────────────$(RESET)"
	@echo "  $(GREEN)make up$(RESET)                  Start all services (detached)"
	@echo "  $(GREEN)make down$(RESET)                Stop all services"
	@echo "  $(GREEN)make restart$(RESET)             Stop then start all services"
	@echo "  $(GREEN)make logs$(RESET)                Tail logs for all services"
	@echo ""
	@echo "  $(GREEN)make kafka-create-topics$(RESET) Create required Kafka topics"
	@echo "  $(GREEN)make minio-setup$(RESET)         Create MinIO buckets"
	@echo "  $(GREEN)make psql$(RESET)                Open psql shell to PostgreSQL"
	@echo ""
	@echo "  $(GREEN)make dbt-run$(RESET)             Run all dbt models"
	@echo "  $(GREEN)make dbt-test$(RESET)            Run all dbt tests"
	@echo "  $(GREEN)make ge-checkpoint$(RESET)       Run Great Expectations checkpoints"
	@echo "  $(GREEN)make verify$(RESET)              Run full environment health check"
	@echo ""
	@echo "  $(RED)make clean$(RESET)               Remove all containers and volumes"
	@echo ""

# ─── Docker Compose ───────────────────────────────────────────

up:
	@echo "$(YELLOW)▶  Starting all services...$(RESET)"
	@$(COMPOSE) up -d
	@echo "$(GREEN)✓  All services started. Use 'make logs' to follow output.$(RESET)"

down:
	@echo "$(YELLOW)▶  Stopping all services...$(RESET)"
	@$(COMPOSE) down
	@echo "$(GREEN)✓  All services stopped.$(RESET)"

restart: down up

logs:
	@echo "$(YELLOW)▶  Tailing logs (last 50 lines per service)...$(RESET)"
	@$(COMPOSE) logs --tail=50 -f

# ─── Kafka ────────────────────────────────────────────────────

kafka-create-topics:
	@echo "$(YELLOW)▶  Creating Kafka topics...$(RESET)"
	@$(COMPOSE) exec $(KAFKA_CONTAINER) kafka-topics \
		--bootstrap-server localhost:9092 \
		--create --if-not-exists \
		--topic raw-events \
		--partitions 3 \
		--replication-factor 1 && \
	echo "$(GREEN)  ✓  raw-events$(RESET)"
	@$(COMPOSE) exec $(KAFKA_CONTAINER) kafka-topics \
		--bootstrap-server localhost:9092 \
		--create --if-not-exists \
		--topic raw-transactions \
		--partitions 3 \
		--replication-factor 1 && \
	echo "$(GREEN)  ✓  raw-transactions$(RESET)"
	@$(COMPOSE) exec $(KAFKA_CONTAINER) kafka-topics \
		--bootstrap-server localhost:9092 \
		--create --if-not-exists \
		--topic raw-signals \
		--partitions 3 \
		--replication-factor 1 && \
	echo "$(GREEN)  ✓  raw-signals$(RESET)"
	@$(COMPOSE) exec $(KAFKA_CONTAINER) kafka-topics \
		--bootstrap-server localhost:9092 \
		--create --if-not-exists \
		--topic dlq-events \
		--partitions 1 \
		--replication-factor 1 && \
	echo "$(GREEN)  ✓  dlq-events$(RESET)"
	@echo "$(GREEN)✓  All Kafka topics created.$(RESET)"
	@echo "$(CYAN)   Check topics at: http://localhost:8080$(RESET)"

kafka-topics:
	@echo "$(YELLOW)▶  Listing Kafka topics...$(RESET)"
	@$(COMPOSE) exec $(KAFKA_CONTAINER) kafka-topics \
		--bootstrap-server localhost:9092 \
		--list

# ─── MinIO ────────────────────────────────────────────────────

minio-setup:
	@echo "$(YELLOW)▶  Creating MinIO buckets...$(RESET)"
	@docker run --rm \
		--network $(COMPOSE_PROJECT_NAME)_lakehouse-net \
		--entrypoint /bin/sh \
		minio/mc -c " \
		mc alias set local http://minio:9000 $${MINIO_ROOT_USER} $${MINIO_ROOT_PASSWORD} --quiet && \
		for bucket in bronze silver gold mlflow-artifacts checkpoints spark-logs data-docs; do \
			mc mb --ignore-existing local/\$$bucket && echo \"  ✓  \$$bucket\" || echo \"  ✗  \$$bucket\"; \
		done"
	@echo "$(GREEN)✓  All MinIO buckets ready.$(RESET)"
	@echo "$(CYAN)   MinIO Console: http://localhost:9001$(RESET)"

# ─── PostgreSQL ───────────────────────────────────────────────

psql:
	@echo "$(YELLOW)▶  Connecting to PostgreSQL...$(RESET)"
	@$(COMPOSE) exec $(POSTGRES_CONTAINER) \
		psql -U $${POSTGRES_USER} -d $${POSTGRES_DB}

# ─── dbt ──────────────────────────────────────────────────────

dbt-run:
	@echo "$(YELLOW)▶  Running dbt models...$(RESET)"
	@cd $(DBT_DIR) && dbt run
	@echo "$(GREEN)✓  dbt run complete.$(RESET)"

dbt-test:
	@echo "$(YELLOW)▶  Running dbt tests...$(RESET)"
	@cd $(DBT_DIR) && dbt test
	@echo "$(GREEN)✓  dbt tests complete.$(RESET)"

dbt-docs:
	@echo "$(YELLOW)▶  Generating and serving dbt docs on :8085...$(RESET)"
	@cd $(DBT_DIR) && dbt docs generate && dbt docs serve --port 8085

# ─── Great Expectations ───────────────────────────────────────

ge-checkpoint:
	@echo "$(YELLOW)▶  Running Great Expectations checkpoints...$(RESET)"
	@python3 scripts/run_quality_checks.py
	@echo "$(GREEN)✓  Quality checks complete.$(RESET)"

# ─── Verification ─────────────────────────────────────────────

verify:
	@echo "$(YELLOW)▶  Running environment verification...$(RESET)"
	@python3 scripts/verify_setup.py

# ─── Cleanup ──────────────────────────────────────────────────

clean:
	@echo "$(RED)▶  Removing all containers, networks, and volumes...$(RESET)"
	@echo "$(RED)   This will delete all local data. Press Ctrl+C within 5s to abort.$(RESET)"
	@sleep 5
	@$(COMPOSE) down -v --remove-orphans
	@echo "$(GREEN)✓  Environment cleaned.$(RESET)"
