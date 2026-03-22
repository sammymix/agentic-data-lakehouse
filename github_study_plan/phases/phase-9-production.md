# Phase 9 — Production Deployment

> **Goal:** Deploy the entire platform to AWS using Terraform IaC, with GitHub Actions CI/CD, environment separation (dev/staging/prod), and production-grade security.
> **Duration:** Weeks 11–12

---

## ✅ Checklist

- [ ] AWS account set up with least-privilege IAM roles
- [ ] Terraform modules for all infrastructure
- [ ] ECS Fargate services for all FastAPI apps
- [ ] MSK (managed Kafka) or Confluent Cloud configured
- [ ] RDS PostgreSQL with pgvector
- [ ] ElastiCache Redis
- [ ] S3 buckets (bronze/silver/gold/mlflow-artifacts)
- [ ] GitHub Actions CI pipeline (test + lint on PR)
- [ ] GitHub Actions CD pipeline (build + deploy on merge to main)
- [ ] Staging environment separate from production
- [ ] Secrets managed in AWS Secrets Manager (no .env files in prod)
- [ ] HTTPS on all public endpoints via ACM + ALB
- [ ] `make deploy-staging` and `make deploy-prod` commands

---

## 📖 Read First

- **Terraform: Up & Running** — Chapters 1–4
- Watch: "TechWorld with Nana — Terraform Tutorial for Beginners"
- AWS docs: ECS Fargate getting started, MSK developer guide

---

## 🤖 Claude Code Prompts — Phase 9

### Prompt P9-1 — Terraform Module Structure

```
Create the Terraform infrastructure in src/infra/terraform/.

File structure:
src/infra/terraform/
  main.tf              ← root module, calls all sub-modules
  variables.tf         ← all input variables with descriptions
  outputs.tf           ← all outputs (endpoints, ARNs)
  terraform.tfvars     ← non-secret values (gitignored for prod values)
  modules/
    networking/        ← VPC, subnets, security groups, NAT gateway
    kafka/             ← MSK cluster or Confluent Cloud provider
    storage/           ← S3 buckets with versioning and encryption
    database/          ← RDS PostgreSQL with pgvector
    cache/             ← ElastiCache Redis
    ecs_service/       ← reusable module for any ECS Fargate service
    monitoring/        ← CloudWatch, SNS alerting
  environments/
    dev/               ← dev.tfvars (small instance sizes)
    staging/           ← staging.tfvars
    prod/              ← prod.tfvars (larger instances, multi-AZ)

Write the networking module first: VPC with 2 public + 2 private subnets across 2 AZs, internet gateway, NAT gateway, security groups for each service tier (ingestion, compute, database, cache).
```

---

### Prompt P9-2 — ECS and Database Terraform

```
Write Terraform for the core compute and data services.

modules/ecs_service/main.tf:
Reusable module that creates an ECS Fargate service.
Inputs: service_name, docker_image, cpu, memory, port, environment_variables, desired_count, min_capacity, max_capacity
Creates: ECS task definition, ECS service, ALB target group + listener rule, Auto Scaling policy (CPU > 70% → scale up), CloudWatch log group, IAM execution role.

modules/database/main.tf:
RDS PostgreSQL 15 instance.
Inputs: instance_class, allocated_storage, multi_az, username
Creates: DB subnet group, parameter group (enable pgvector: shared_preload_libraries='vector'), RDS instance, read replica if multi_az=true, random password stored in Secrets Manager.
Output: connection string stored in Secrets Manager (not as Terraform output).

modules/kafka/main.tf:
MSK cluster with 2 broker nodes (kafka.m5.large in prod, kafka.t3.small in dev).
Creates: MSK cluster, MSK configuration, security group allowing ECS services inbound on port 9092.

Apply order for first deployment:
1. terraform apply -target=module.networking
2. terraform apply -target=module.database
3. terraform apply -target=module.kafka
4. terraform apply
```

---

### Prompt P9-3 — GitHub Actions CI/CD

```
Create .github/workflows/ with two pipelines.

ci.yml (runs on every PR):
Jobs:
1. lint:
   - Python: ruff check src/ tests/
   - Terraform: terraform fmt -check src/infra/terraform/
   - dbt: dbt compile (validate SQL syntax)
   
2. test:
   - Spin up docker-compose with test profile (no Spark — use mocks)
   - Run: pytest tests/ -v --cov=src --cov-report=xml
   - Upload coverage report to Codecov
   
3. security:
   - Run bandit on Python code (security linting)
   - Run tfsec on Terraform code
   
All jobs must pass for PR to be mergeable.

cd.yml (runs on merge to main):
Jobs:
1. build:
   - Build Docker images for: agent API, query API, chat UI, metrics collector
   - Tag with: {git_sha}, {branch}-latest
   - Push to AWS ECR
   
2. deploy-staging:
   - Run: terraform apply -var-file=environments/staging/staging.tfvars -auto-approve
   - Wait for ECS services to stabilize
   - Run smoke tests: curl each /health endpoint
   
3. approve-prod:
   - Manual approval gate (GitHub environment protection rule)
   
4. deploy-prod (after approval):
   - Same as deploy-staging but with prod.tfvars
   - Post deployment summary to Slack

Store all secrets in GitHub Actions secrets: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, ANTHROPIC_API_KEY, SLACK_WEBHOOK_URL.
```

---

### Prompt P9-4 — Dockerfiles and Production Hardening

```
Create production-grade Dockerfiles for each service.

Rules to follow:
- Multi-stage builds (builder stage + slim runtime stage)
- Non-root user in final image
- No secrets in image layers
- Health check instruction in each Dockerfile
- .dockerignore to exclude: .git, __pycache__, .pytest_cache, .env, tests/

src/agent/Dockerfile:
FROM python:3.11-slim as builder
... install deps with pip wheel
FROM python:3.11-slim as runtime
... copy wheels, create non-root user, set PYTHONPATH
HEALTHCHECK CMD curl -f http://localhost:8100/health || exit 1
EXPOSE 8100
CMD ["uvicorn", "src.agent.api:app", "--host", "0.0.0.0", "--port", "8100", "--workers", "2"]

Create the same pattern for src/serving/Dockerfile and src/chat_ui/Dockerfile.

Create docker-compose.prod.yml that uses ECR image URIs instead of local builds, removes volume mounts, and adds restart: always to all services.

Add a production readiness checklist to src/infra/PRODUCTION_CHECKLIST.md:
- [ ] All secrets in Secrets Manager (no .env files)
- [ ] Multi-AZ for RDS and ElastiCache
- [ ] S3 bucket versioning enabled
- [ ] CloudTrail enabled for audit logging
- [ ] VPC Flow Logs enabled
- [ ] Backup retention: RDS 7 days, S3 lifecycle to Glacier after 90 days
- [ ] Rate limiting on all public endpoints
- [ ] HTTPS only (HTTP → HTTPS redirect on ALB)
```

---

## 🔍 Final Verification

```bash
# Deploy to staging
cd src/infra/terraform
terraform init
terraform workspace new staging
terraform apply -var-file=environments/staging/staging.tfvars

# Smoke test staging
STAGING_URL=$(terraform output -raw agent_api_url)
curl "$STAGING_URL/health"
curl -X POST "$STAGING_URL/agent/chat" \
  -H "Content-Type: application/json" \
  -d '{"question": "Is the pipeline healthy?"}'

# Check Grafana on staging
open $(terraform output -raw grafana_url)
```

---

## 📝 Final Commit

```bash
git add src/infra/ .github/
git commit -m "phase-9: production deployment — Terraform IaC, GitHub Actions CI/CD, Docker hardening"
git tag v1.0.0
git push origin main --tags
```

---

## 🏆 You Are Done. Here Is What to Put on Your Resume.

```
Agentic Data Lakehouse | Python, Kafka, Spark, Delta Lake, dbt, 
Great Expectations, LangGraph, FastAPI, pgvector, Grafana, Terraform

• Built a production data platform ingesting 300+ events/sec via Kafka and 
  MinIO/S3 into a Delta Lake bronze/silver/gold architecture with PySpark 
  Structured Streaming

• Engineered dbt transformation layer (staging → intermediate → mart) with 
  automated tests, snapshots, and lineage documentation; integrated Great 
  Expectations for statistical data quality gates with Slack alerting

• Built a LangGraph AI agent (powered by Claude) with 8 custom tools that 
  orchestrates the pipeline, queries data, and answers natural-language 
  questions like "What caused the drop in signups last week?" via a RAG 
  pipeline backed by pgvector

• Deployed to AWS ECS Fargate with Terraform IaC, GitHub Actions CI/CD 
  (lint + test + deploy), Grafana/Prometheus observability, and 
  Alertmanager for automated incident notifications
```

---

**← [Phase 8](./phase-8-monitoring.md)** | **[Back to README →](../README.md)**
