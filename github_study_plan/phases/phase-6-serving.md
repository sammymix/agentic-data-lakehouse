# Phase 6 — Serving Layer + RAG Vector Store

> **Goal:** Expose the gold layer data via a query API, and build a RAG pipeline so the agent can search project documentation and data context semantically.
> **Duration:** Weeks 7–8

---

## ✅ Checklist

- [ ] Data loaded into PostgreSQL from gold Delta tables (daily sync job)
- [ ] pgvector extension enabled and index created
- [ ] Document collection ingested: dbt model descriptions, GX suite descriptions, data dictionary
- [ ] Embedding pipeline (Claude or OpenAI embeddings → pgvector)
- [ ] RAG retriever with hybrid search (semantic + keyword)
- [ ] search_documentation tool wired into the agent
- [ ] FastAPI query endpoint for direct data access
- [ ] Response caching with Redis

---

## 📖 Read First

- pgvector README on GitHub — focus on the Python integration section
- Watch: "RAG from scratch" — LangChain YouTube playlist
- **LLM Engineer's Handbook** — RAG chapter

---

## 🧠 Concepts to Understand Before Coding

**What is RAG?**  
Retrieval-Augmented Generation. Instead of asking the LLM to answer from memory, you first retrieve relevant context from a database, then send that context with the question to the LLM. This lets the LLM answer questions about your specific data without fine-tuning.

**Why pgvector over Pinecone?**  
pgvector stores embeddings inside your existing PostgreSQL database — no extra service to run, pay for, or manage. For a portfolio project with <1M documents, pgvector is faster to set up and good enough. Pinecone makes sense at 10M+ vectors with high QPS requirements.

**Hybrid search:**  
Semantic search (embedding similarity) finds conceptually related content. Keyword search (full-text search) finds exact terms. Combining both gives better results than either alone.

---

## 🤖 Claude Code Prompts — Phase 6

### Prompt P6-1 — Gold-to-PostgreSQL Sync

```
Create src/serving/sync_gold_to_pg.py — a job that syncs gold Delta Lake tables to PostgreSQL.

For each gold table (user_sessions, daily_transactions):
1. Read the Delta table from MinIO using PySpark
2. Get the latest record's timestamp already in PostgreSQL (incremental sync)
3. Write only new/updated rows to PostgreSQL using UPSERT (ON CONFLICT DO UPDATE)
4. Log: table name, rows_synced, sync_duration_seconds

Also create the PostgreSQL schema:
- Table gold_user_sessions (mirrors the gold table, add pg_synced_at TIMESTAMPTZ)
- Table gold_daily_transactions (same)
- Create indexes on: user_id, session_date, merchant_id, transaction_date

This job should be idempotent — safe to run multiple times.
Include a CLI: python -m src.serving.sync_gold_to_pg --tables all --since 2025-01-01
```

---

### Prompt P6-2 — Document Ingestion for RAG

```
Create src/serving/rag_ingestor.py — a pipeline that ingests project documents into pgvector for semantic search.

Step 1: Collect documents from these sources:
- Parse all dbt model SQL files in src/dbt_project/models/ — extract model name, SQL, and description from schema.yml
- Parse all GX expectation suites — extract suite name, table name, and list of expectations
- Read src/agent/prompts.py and chunk the EXAMPLE_QUESTIONS into individual Q&A pairs
- Read a manually created data_dictionary.md (create a sample with 10 table descriptions)

Step 2: For each document chunk:
- Create a Document object with: content (str), source (filename), doc_type (dbt_model/expectation/example_question/dictionary), metadata (dict)
- Split large documents with a RecursiveCharacterTextSplitter (chunk_size=500, overlap=50)

Step 3: Generate embeddings using the Claude API (claude-3 embeddings endpoint) or sentence-transformers as fallback

Step 4: Upsert into pgvector:
- Table: rag_documents (id SERIAL, content TEXT, embedding VECTOR(1536), source TEXT, doc_type TEXT, metadata JSONB, created_at TIMESTAMPTZ)
- Create HNSW index: CREATE INDEX ON rag_documents USING hnsw (embedding vector_cosine_ops)

Step 5: Report: documents_processed, chunks_created, embeddings_generated, upserted_count
```

---

### Prompt P6-3 — RAG Retriever

```
Create src/serving/rag_retriever.py — the search interface for the RAG pipeline.

Class: RAGRetriever
Methods:

semantic_search(query: str, top_k: int = 5, doc_type: str = None) → list[SearchResult]
- Generate embedding for query
- Run pgvector cosine similarity search
- Filter by doc_type if provided
- Return list of SearchResult(content, source, doc_type, score, metadata)

keyword_search(query: str, top_k: int = 5) → list[SearchResult]
- Run PostgreSQL full-text search using tsvector/tsquery on content column
- Return ranked results with ts_rank score

hybrid_search(query: str, top_k: int = 5) → list[SearchResult]
- Run both semantic_search and keyword_search
- Merge results using Reciprocal Rank Fusion (RRF) algorithm
- Deduplicate by content hash
- Return top_k merged results

format_for_agent(results: list[SearchResult]) → str
- Format results as Markdown with source citations
- "**Source: dbt_model/mart_user_cohorts.sql**\n{content}\n\n"

Wire hybrid_search into the search_documentation tool in src/agent/tools.py.

Include a CLI for testing: python -m src.serving.rag_retriever "what metrics does the merchant health mart contain?"
```

---

### Prompt P6-4 — Query API and Caching

```
Create src/serving/query_api.py — a FastAPI application for direct data access with Redis caching.

Endpoints:

GET /metrics/trend?metric={name}&days={n}
- Query gold_daily_transactions or gold_user_sessions based on metric name
- Cache results in Redis with TTL 5 minutes (key: metric_trend:{metric}:{days})
- Return: {metric, data: [{date, value, change_pct}], trend_direction: up/down/flat}

GET /metrics/summary
- Return current snapshot of all key metrics:
  - signups_7d, transactions_7d, active_users_7d, revenue_7d
  - flagged_rate_7d, avg_session_depth_7d
- Cache TTL: 2 minutes

GET /tables
- List all available tables with row counts and last updated timestamp

POST /query
- Accept a SQL SELECT query (validate with sqlparse — SELECT only)
- Check Redis cache first (key: query:{md5(sql)})
- Execute against PostgreSQL
- Cache result for 10 minutes
- Return: {columns, rows, row_count, cached, query_time_ms}

Add request logging middleware that records: endpoint, query_time_ms, cache_hit, row_count.
```

---

## 🔍 Verification

```bash
# Sync gold data to PostgreSQL
python -m src.serving.sync_gold_to_pg --tables all

# Ingest documents for RAG
python -m src.serving.rag_ingestor
# Should print: "✓ Ingested 47 chunks from 12 documents"

# Test semantic search
python -m src.serving.rag_retriever "what columns are in the user sessions table?"
# Should return relevant dbt model descriptions

# Start query API
uvicorn src.serving.query_api:app --reload --port 8200

# Test metrics endpoint
curl "http://localhost:8200/metrics/trend?metric=signups&days=7"
# Should return 7 rows of data
```

---

## 📝 Commit Checkpoint

```bash
git add src/serving/ 
git commit -m "phase-6: serving layer — gold sync, RAG pipeline, query API with caching"
git push origin main
```

---

**← [Phase 5](./phase-5-langgraph-agent.md)** | **[Phase 7 →](./phase-7-chat-ui.md)**
