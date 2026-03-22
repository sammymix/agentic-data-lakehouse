# Phase 0 — Environment Setup

> **Goal:** Every tool installed, Docker running, and a local multi-service environment verified before writing a single line of application code.
> **Duration:** Week 1 (days 1–2)

---

## ✅ Checklist

- [ ] Docker Desktop (or Docker Engine on Linux) installed and running
- [ ] Python 3.11+ installed via pyenv
- [ ] Claude Code CLI installed and authenticated
- [ ] VS Code installed with extensions: Python, Docker, YAML, dbt Power User
- [ ] Git initialized, remote repo created on GitHub
- [ ] Terraform CLI installed
- [ ] Project folder structure created
- [ ] docker-compose.yml running all core services
- [ ] Makefile with convenience commands
- [ ] verify_setup.py passes all checks

---

## 📖 Read First

- Skim **Fundamentals of Data Engineering** Chapter 1 (the data engineering lifecycle overview)
- Watch: "Data Engineering Zoomcamp Week 1" on YouTube — gives context for why each tool exists

---

## 🗂️ Create Your Project Structure

Run this in your terminal to scaffold the full project:

```bash
mkdir agentic-data-lakehouse && cd agentic-data-lakehouse
git init
mkdir -p src/{ingestion,spark_jobs,dbt_project,expectations,agent,serving,chat_ui,monitoring,infra}
mkdir -p phases
touch README.md docker-compose.yml Makefile .env.example .gitignore
```

Add to `.gitignore`:
```
.env
__pycache__/
*.pyc
.venv/
*.egg-info/
.pytest_cache/
dbt_project/target/
dbt_project/dbt_packages/
```

---

## 🤖 Claude Code Prompts — Phase 0

Open Claude Code inside your `agentic-data-lakehouse/` folder and use these prompts **in order**.

---

### Prompt P0-1 — Docker Compose Environment

```
Create a docker-compose.yml for a data lakehouse project with these services:

1. Kafka broker (confluentinc/cp-kafka:7.5.0) with Zookeeper
2. Redpanda Console (UI for Kafka) on port 8080
3. Apache Spark master and one worker (bitnami/spark:3.5)
4. PostgreSQL 15 with the pgvector extension enabled, on port 5432
5. Redis 7 on port 6379
6. MinIO (S3-compatible local storage) on port 9000 with console on port 9001
7. Grafana on port 3000
8. Prometheus on port 9090

Requirements:
- Named volumes for all stateful services
- Health checks on every service
- A shared network called lakehouse-net
- Environment variables read from a .env file
- Services grouped with comments

Also create an .env.example file with all required variables and their descriptions.
```

---

### Prompt P0-2 — Makefile

```
Create a Makefile for a data engineering project with these targets:

- up: start all docker-compose services in detached mode
- down: stop all services
- restart: down then up
- logs: tail logs for all services (last 50 lines each)
- kafka-topics: list all Kafka topics
- kafka-create-topics: create the required topics: raw-events, raw-transactions, raw-signals, dlq-events
- minio-setup: create S3 buckets in MinIO: bronze, silver, gold, mlflow-artifacts
- psql: open a psql shell to PostgreSQL
- dbt-run: run dbt models
- dbt-test: run dbt tests
- ge-checkpoint: run Great Expectations checkpoint
- verify: run scripts/verify_setup.py
- clean: remove all volumes and containers

Use colors in echo statements (green for success actions, yellow for info).
```

---

### Prompt P0-3 — Setup Verification Script

```
Write a Python script at scripts/verify_setup.py that checks all services in the docker-compose environment are healthy and correctly configured.

Checks to include:
1. Kafka: can connect and list topics; the four required topics exist
2. MinIO: can connect and list buckets; bronze/silver/gold buckets exist
3. PostgreSQL: can connect; pgvector extension is installed (SELECT * FROM pg_extension WHERE extname='vector')
4. Redis: can connect and ping
5. Spark master: HTTP check on port 8080
6. Grafana: HTTP check on port 3000

For each check: print a colored ✓ PASS or ✗ FAIL with the service name.
Print a final summary: X/Y checks passed.
Exit with code 1 if any check fails.

Use only standard library + kafka-python, boto3, psycopg2, redis packages.
```

---

### Prompt P0-4 — Project README

```
Write a README.md for a GitHub project called "Agentic Data Lakehouse". 

Project description: A production-grade data platform where a LangGraph AI agent (powered by Claude) acts as the orchestration brain. It ingests from Kafka/S3/REST APIs into a Delta Lake bronze/silver/gold architecture, runs dbt transformations, validates quality with Great Expectations, serves analytics via Redshift/BigQuery, enables RAG search via pgvector, and answers natural-language questions through a chat UI.

Include:
- A clean architecture diagram using ASCII/Unicode box-drawing characters
- Tech stack table (layer → technologies)
- Prerequisites section (Docker, Python 3.11+, Claude Code)
- Quick start instructions (git clone → make up → make verify → make minio-setup)
- Project structure tree
- Phase-by-phase progress table with checkboxes
- Link sections for documentation and resources

Keep it professional — this is a portfolio project.
```

---

## 🔍 Verification

When Phase 0 is complete you should be able to run:

```bash
make up
# wait ~60 seconds for services to start
make verify
# all 6 checks should pass ✓
make kafka-create-topics
make minio-setup
```

Open these in your browser:
- **Redpanda Console**: http://localhost:8080 — should show 4 topics
- **MinIO Console**: http://localhost:9001 — should show 3 buckets
- **Spark UI**: http://localhost:8081 — should show 1 worker
- **Grafana**: http://localhost:3000 — default login admin/admin

---

## 🐛 Common Issues

| Problem | Fix |
|---------|-----|
| Kafka not starting | Increase Docker memory to 8GB in Docker Desktop settings |
| pgvector extension missing | Run `docker exec -it postgres psql -U postgres -c "CREATE EXTENSION vector;"` |
| MinIO buckets not created | Run `make minio-setup` manually — it uses the mc CLI inside the container |
| Spark worker not connecting | Check `SPARK_MASTER_URL` env var matches the service name in docker-compose |

---

## 📝 Commit Checkpoint

```bash
git add .
git commit -m "phase-0: environment setup complete — all services healthy"
git push origin main
```

---

**Next:** [Phase 1 — Kafka + S3 + REST Ingestion →](./phase-1-ingestion.md)
