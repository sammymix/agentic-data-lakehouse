# 📚 Learning Resources — Agentic Data Lakehouse

> Mapped to each phase so you know **when** to read/watch each resource — not all at once.

---

## 📖 Books

### Before You Start (Phase 0)
| Book | Why |
|------|-----|
| **Designing Data-Intensive Applications** — Martin Kleppmann | The single most important book for this project. Read Chapters 3 (storage), 8 (distributed systems), and 11 (streaming) before writing any code. |
| **Fundamentals of Data Engineering** — Joe Reis & Matt Housley | Perfect overview of the full data engineering lifecycle. Read fully before Phase 1. |

### Phase 1–2 (Ingestion + Storage)
| Book | Why |
|------|-----|
| **Kafka: The Definitive Guide** — Narkhede, Shapira, Palino | Chapters 1–4 cover everything you need for this project's ingestion layer. Free PDF available from Confluent. |
| **Delta Lake: The Definitive Guide** — O'Reilly (early release) | Read chapters on ACID transactions and the medallion architecture before Phase 2. |

### Phase 3–4 (dbt + Quality)
| Book | Why |
|------|-----|
| **Analytics Engineering with dbt** — dbt Labs (free online book) | Read chapters 1–5. Available at docs.getdbt.com/docs/introduction. |
| **Reliable Data Engineering** — various O'Reilly chapters | Focus on the data quality and testing chapters before Phase 4. |

### Phase 5 (LangGraph Agent)
| Book | Why |
|------|-----|
| **LLM Engineer's Handbook** — Paul Iusztin & Maxime Labonne | Best production-focused LLM book. Read chapters on RAG and agents before Phase 5. |
| **Building LLM Applications** — Valentina Alto | Practical guide to tool-calling and agentic patterns. |

### Phase 9 (Production)
| Book | Why |
|------|-----|
| **Terraform: Up & Running** — Yevgeniy Brikman | Chapters 1–4 give you everything needed for this project's infra. |

---

## 🎥 YouTube

### Kafka (Phase 1)
| Channel / Video | What to Watch |
|----------------|---------------|
| **Confluent** | Kafka 101 series — all 10 videos. Best free Kafka education. [youtube.com/@confluent](https://youtube.com/@confluent) |
| **Stephane Maarek** | "Apache Kafka Series" — Beginners course. Watch sections 1–5. |

### Delta Lake + Spark (Phase 2)
| Channel / Video | What to Watch |
|----------------|---------------|
| **Databricks** | "Delta Lake Internals" and "Medallion Architecture" videos. [youtube.com/@Databricks](https://youtube.com/@Databricks) |
| **Data Engineering Zoomcamp** | Free full course. Watch the Spark and data lake modules. [github.com/DataTalksClub/data-engineering-zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) |

### dbt (Phase 3)
| Channel / Video | What to Watch |
|----------------|---------------|
| **dbt Labs** | Official YouTube channel. "What is dbt?" and "dbt Fundamentals" course (free). [youtube.com/@dbtLabs](https://youtube.com/@dbtLabs) |
| **Kahan Data Solutions** | Best practical dbt tutorials on YouTube. |

### LangGraph + Agents (Phase 5)
| Channel / Video | What to Watch |
|----------------|---------------|
| **LangChain** | "LangGraph Crash Course" — official tutorial. [youtube.com/@LangChain](https://youtube.com/@LangChain) |
| **Patrick Loeber** | LangGraph multi-agent tutorial series. Best practical intro. |
| **Sam Witteveen** | Advanced LangGraph patterns — tool-calling and state machines. |

### RAG (Phase 6)
| Channel / Video | What to Watch |
|----------------|---------------|
| **Andrej Karpathy** | "Intro to Large Language Models" — 1-hour overview. Essential context for the RAG layer. |
| **DeepLearningAI** | "Building Systems with the ChatGPT API" (free short course). Covers tool-calling architecture. |

### Terraform + CI/CD (Phase 9)
| Channel / Video | What to Watch |
|----------------|---------------|
| **HashiCorp** | Official Terraform tutorials on YouTube. "Terraform in 100 seconds" + "Build Infrastructure" playlist. |
| **TechWorld with Nana** | "Terraform Tutorial for Beginners" — best 2-hour intro. |

---

## 💻 GitHub Repos to Study

### Core Infrastructure
| Repo | What to Study |
|------|--------------|
| [delta-io/delta](https://github.com/delta-io/delta) | Study `examples/` folder. Focus on Python API and schema enforcement examples. |
| [confluentinc/confluent-kafka-python](https://github.com/confluentinc/confluentinc-kafka-python) | Study `examples/` — producer, consumer, and avro_producer scripts. |
| [apache/spark](https://github.com/apache/spark) | Study `python/pyspark/examples/` — specifically the structured streaming examples. |

### dbt + Data Quality
| Repo | What to Study |
|------|--------------|
| [dbt-labs/jaffle_shop](https://github.com/dbt-labs/jaffle_shop) | The reference dbt project. Study the models/ folder structure — mirrors how to organize your own. |
| [great-expectations/great_expectations](https://github.com/great-expectations/great_expectations) | Study `examples/` and the checkpoint pattern. |

### LangGraph + Agent
| Repo | What to Study |
|------|--------------|
| [langchain-ai/langgraph](https://github.com/langchain-ai/langgraph) | Study `examples/agent_executor` and `examples/multi_agent`. These are your Phase 5 starting templates. |
| [langchain-ai/langchain](https://github.com/langchain-ai/langchain) | Study `cookbook/` — especially the SQL agent and data analysis examples. |

### RAG
| Repo | What to Study |
|------|--------------|
| [pgvector/pgvector](https://github.com/pgvector/pgvector) | Study the Python integration examples and the HNSW index docs. |
| [hwchase17/chat-langchain](https://github.com/hwchase17/chat-langchain) | Reference architecture for a production RAG chat app. |

### Monitoring
| Repo | What to Study |
|------|--------------|
| [grafana/grafana](https://github.com/grafana/grafana) | Study the `docker-compose.yml` in the getting-started docs. |
| [prometheus/prometheus](https://github.com/prometheus/prometheus) | Study the configuration examples and alert rules. |

### Production / Reference Projects
| Repo | What to Study |
|------|--------------|
| [DataTalksClub/data-engineering-zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp) | Full free course. Follow alongside your build for context. |
| [skarlatov/realtime-data-engineering](https://github.com/topics/data-engineering) | Search GitHub for "data-engineering medallion" to find community projects to compare against. |

---

## 📄 Documentation Pages to Bookmark

| Tool | URL | What to Read First |
|------|-----|--------------------|
| Delta Lake | delta.io/docs | "Getting Started" + "Table Protocol" |
| dbt Core | docs.getdbt.com | "Introduction", "Models", "Tests" sections |
| Great Expectations | docs.greatexpectations.io | "Core Concepts" + "Checkpoints" |
| LangGraph | langchain-ai.github.io/langgraph | **Read "Concepts" fully before writing any agent code** |
| LangChain | python.langchain.com | "Tool calling" and "Structured Output" sections |
| Pinecone | docs.pinecone.io | "Indexes", "Upsert", "Query" |
| pgvector | github.com/pgvector/pgvector | README — focus on the Python section |
| Terraform AWS | registry.terraform.io/providers/hashicorp/aws | ECS, RDS, and S3 resource pages |

---

*Keep this file open alongside each phase guide. The resources are ordered to match when you need them.*
