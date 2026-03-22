# 🏗️ Agentic Data Lakehouse — Complete Build Study Plan

> **A production-grade, AI-powered data platform built step-by-step with Claude Code.**
> Follow this repo phase by phase to go from zero to a fully deployed system.

---

## 🎯 What You Will Build

A data lakehouse where a **LangGraph AI agent** acts as the orchestration brain — ingesting data from Kafka, S3, and REST APIs into a Delta Lake bronze/silver/gold architecture, running dbt transformations, validating quality with Great Expectations, serving analytics via Redshift/BigQuery, enabling semantic search via RAG (Pinecone/pgvector), and answering natural-language questions like *"What caused the drop in signups last week?"* through a chat UI.

```
Kafka / REST APIs / S3
        ↓
 LangGraph Agent (Claude)  ←→  Tool-calling loop
        ↓
 Delta Lake  →  dbt  →  Great Expectations
        ↓
 Redshift/BQ  +  RAG Vector Store  +  Grafana
        ↓
 Natural Language Chat UI
```

---

## 📋 Project Phases at a Glance

| Phase | Topic | Duration | Status |
|-------|-------|----------|--------|
| [Phase 0](./phases/phase-0-setup.md) | Environment Setup | Week 1 | ⬜ |
| [Phase 1](./phases/phase-1-ingestion.md) | Kafka + S3 + REST Ingestion | Weeks 1–2 | ⬜ |
| [Phase 2](./phases/phase-2-delta-lake.md) | Delta Lake — Bronze/Silver/Gold | Weeks 2–3 | ⬜ |
| [Phase 3](./phases/phase-3-dbt.md) | dbt Transformations | Weeks 3–4 | ⬜ |
| [Phase 4](./phases/phase-4-data-quality.md) | Great Expectations Data Quality | Week 4 | ⬜ |
| [Phase 5](./phases/phase-5-langgraph-agent.md) | LangGraph Orchestration Agent | Weeks 5–7 | ⬜ |
| [Phase 6](./phases/phase-6-serving.md) | Redshift/BQ + RAG Vector Store | Weeks 7–8 | ⬜ |
| [Phase 7](./phases/phase-7-chat-ui.md) | Natural Language Chat UI | Week 9 | ⬜ |
| [Phase 8](./phases/phase-8-monitoring.md) | Grafana Monitoring Stack | Week 10 | ⬜ |
| [Phase 9](./phases/phase-9-production.md) | Production Deployment (Terraform + CI/CD) | Weeks 11–12 | ⬜ |

> ✅ Mark each phase complete by checking off tasks inside each phase file as you work through them.

---

## 🛠️ Full Tech Stack

| Layer | Technologies |
|-------|-------------|
| **Ingestion** | Apache Kafka, Python producers, S3, REST API connectors |
| **Storage** | Delta Lake (bronze/silver/gold), AWS S3 / GCS |
| **Transform** | dbt Core, Apache Spark, PySpark |
| **Quality** | Great Expectations, dbt tests |
| **Orchestration** | LangGraph, LangChain, Claude API (tool-calling) |
| **Serving** | Amazon Redshift / Google BigQuery, FastAPI |
| **RAG** | Pinecone / pgvector, OpenAI/Claude embeddings |
| **Monitoring** | Grafana, Prometheus, Alertmanager |
| **UI** | Streamlit (chat interface) |
| **Infra** | Docker, Terraform, GitHub Actions CI/CD |

---

## 📚 Learning Resources

See [RESOURCES.md](./RESOURCES.md) for the complete curated list of:
- 📖 Books (with chapters mapped to each phase)
- 🎥 YouTube channels and specific videos
- 💻 GitHub repos to study alongside the build
- 📄 Documentation pages to bookmark

---

## 🚀 How to Use This Repo

### If you are the author (Samuel)
1. Clone this repo locally
2. Open each phase file — it has your step-by-step tasks and **exact Claude Code prompts**
3. Build each component, commit working code, check off tasks
4. Push your actual project code to a separate `src/` folder alongside these docs

### If you are following along
1. Fork this repo
2. Follow the phases in order — each builds on the previous
3. Use the Claude Code prompts provided — they are tuned for this exact project
4. Open issues or discussions if you get stuck

---

## 📁 Recommended Repository Structure

```
agentic-data-lakehouse/
├── README.md                   ← This file
├── RESOURCES.md                ← All learning resources
├── phases/                     ← Step-by-step phase guides
│   ├── phase-0-setup.md
│   ├── phase-1-ingestion.md
│   ├── phase-2-delta-lake.md
│   ├── phase-3-dbt.md
│   ├── phase-4-data-quality.md
│   ├── phase-5-langgraph-agent.md
│   ├── phase-6-serving.md
│   ├── phase-7-chat-ui.md
│   ├── phase-8-monitoring.md
│   └── phase-9-production.md
├── src/                        ← Your actual project code goes here
│   ├── ingestion/
│   ├── spark_jobs/
│   ├── dbt_project/
│   ├── expectations/
│   ├── agent/
│   ├── serving/
│   ├── chat_ui/
│   ├── monitoring/
│   └── infra/
├── docker-compose.yml
└── Makefile
```

---

## ⏱️ Time Estimate

| Commitment | Total Duration |
|-----------|---------------|
| Full-time (40h/week) | 6–7 weeks |
| Part-time (15h/week) | 12–14 weeks |
| Weekend warrior (8h/week) | 5–6 months |

---

*Built by Samuel Jean Lys — M.S. Computer Science, Illinois Institute of Technology*
