# Phase 5 — LangGraph Orchestration Agent

> **Goal:** Build the AI brain of the platform — a LangGraph agent that orchestrates the entire data pipeline, calls tools to query data, runs dbt, triggers alerts, and answers analytical questions.
> **Duration:** Weeks 5–7 (longest and most complex phase)

---

## ✅ Checklist

- [ ] Understand LangGraph state graphs conceptually before writing code
- [ ] Tool library: 8+ tools covering all platform capabilities
- [ ] Agent state schema defined with TypedDict
- [ ] Graph defined: router → tool nodes → synthesizer → END
- [ ] Agent can answer "what caused the drop in signups last week?"
- [ ] Agent can trigger a dbt run and report results
- [ ] Agent can run GX checkpoints on demand
- [ ] Agent can query the RAG vector store for documentation context
- [ ] FastAPI wrapper exposing the agent as a REST endpoint
- [ ] Conversation memory across multi-turn sessions
- [ ] Streaming response support (agent thinks out loud)
- [ ] Unit tests for each tool

---

## 📖 Read First

- **Read the LangGraph "Concepts" docs fully before writing any code** — the state graph mental model is non-obvious and writing code before understanding it leads to hours of debugging
- Watch: "LangGraph Crash Course" — LangChain official YouTube
- Watch: "LangGraph multi-agent tutorial" — Patrick Loeber
- **LLM Engineer's Handbook** — Agents chapter

---

## 🧠 Concepts to Understand Before Coding

**What is LangGraph?**  
LangGraph models your agent as a directed graph. Nodes are functions (tools or the LLM). Edges are transitions between them. State flows through the graph and accumulates results.

**Key mental model:**
```
State = TypedDict with everything the agent knows so far
Node  = a function that receives State and returns updated State
Edge  = a condition that decides which node runs next
```

**Why LangGraph over LangChain agents?**  
LangChain's older AgentExecutor is a black box — you cannot inspect intermediate steps, add custom routing, or build multi-agent systems. LangGraph gives you full control over the execution graph.

**Tool-calling loop:**
```
User question
    ↓
Router: which tool(s) does this require?
    ↓
Tool execution (parallel where possible)
    ↓
Synthesizer: build final answer from tool results
    ↓
Response
```

---

## 🤖 Claude Code Prompts — Phase 5

### Prompt P5-1 — State and Tool Definitions

```
Create the LangGraph agent foundation in src/agent/.

File: src/agent/state.py
Define AgentState as a TypedDict with:
- messages: list[BaseMessage] (conversation history)
- question: str (current user question)
- tool_calls_planned: list[str] (which tools the router decided to call)
- tool_results: dict[str, Any] (results keyed by tool name)
- data_context: dict (any retrieved data: query results, pipeline status, etc.)
- final_answer: str | None
- error: str | None
- session_id: str
- created_at: datetime

File: src/agent/tools.py
Define 8 tools as Python functions decorated with @tool (LangChain):

1. query_data(sql: str) → str
   Execute a read-only SQL SELECT against PostgreSQL. 
   Enforce: only SELECT statements allowed (check with sqlparse).
   Return results as a formatted markdown table (max 50 rows).
   Include column names and row count.

2. get_pipeline_status() → str
   Check status of: Kafka consumer lag (via Kafka AdminClient), 
   last Spark job run time (from a status table in PG), 
   last dbt run result (from dbt artifacts), 
   last GX checkpoint result.
   Return a formatted status report.

3. run_dbt_models(models: str = "", full_refresh: bool = False) → str
   Execute dbt run --select {models} via subprocess.
   Capture stdout/stderr. Return success/failure + model counts.

4. run_quality_checks(suite_name: str = "all") → str
   Run GX checkpoints. Return: suite name, passed count, failed count, 
   list of failed expectations, report URL.

5. search_documentation(query: str) → str
   Semantic search over project documentation stored in pgvector.
   Return top 3 most relevant chunks with source file and relevance score.

6. get_table_schema(table_name: str) → str
   Return column names, types, and sample values for a given table.

7. get_metric_trend(metric: str, days: int = 7) → str
   Query the mart tables for a named metric over the last N days.
   Supported metrics: signups, transactions, active_users, revenue, flagged_rate.
   Return as a text table with day-over-day % change.

8. trigger_alert(severity: str, message: str, channel: str = "data-alerts") → str
   Post a formatted alert to Slack. Return confirmation.

For each tool, add: clear docstring (the LLM reads this to decide when to use it), 
input validation, error handling that returns an error string (never raises).
```

---

### Prompt P5-2 — LangGraph Graph Definition

```
Create the LangGraph agent graph in src/agent/graph.py.

Build a StateGraph[AgentState] with this structure:

Nodes:
1. router_node: 
   - Calls Claude API with the question + conversation history
   - System prompt tells it: "You are a data platform assistant. You have access to these tools: [tool descriptions]. Decide which tools to call to answer the question. You may call multiple tools."
   - Uses Claude's tool_use feature to select tools
   - Returns updated state with tool_calls_planned

2. tool_executor_node:
   - Executes all planned tool calls (use asyncio.gather for parallel execution)
   - Stores each result in state.tool_results
   - Handles individual tool failures gracefully (store error string in results)

3. synthesizer_node:
   - Calls Claude API with: original question + all tool results + conversation history
   - System prompt: "You are a data analyst. Answer the question using the data provided. Be specific with numbers. If data is missing, say so clearly. Format your answer in Markdown."
   - Stores final answer in state.final_answer

4. error_handler_node:
   - If any node raised an exception, formats a user-friendly error message

Edges:
- START → router_node
- router_node → tool_executor_node (if tools planned)
- router_node → synthesizer_node (if no tools needed — simple question)
- tool_executor_node → synthesizer_node
- synthesizer_node → END
- Any node → error_handler_node → END (on exception)

Use conditional edges based on state.tool_calls_planned.

Include a run_agent(question: str, session_id: str) async function.
Include a stream_agent(question: str, session_id: str) async generator that yields partial responses.
```

---

### Prompt P5-3 — FastAPI Agent Endpoint

```
Create src/agent/api.py — a FastAPI application wrapping the LangGraph agent.

Endpoints:

POST /agent/chat
Request body: { "question": str, "session_id": str (optional, UUID) }
Response: { "answer": str, "tools_used": list[str], "session_id": str, "processing_time_ms": int }
- If session_id provided, load conversation history from Redis
- Run the agent
- Save updated conversation history to Redis (TTL 1 hour)
- Return the final answer

POST /agent/stream  
Same input as /agent/chat but returns a StreamingResponse.
Yields server-sent events (SSE) in the format:
data: {"type": "thinking", "content": "Querying transaction data..."}
data: {"type": "tool_result", "tool": "query_data", "preview": "Found 1,204 rows..."}
data: {"type": "answer", "content": "The drop in signups was caused by..."}
data: {"type": "done"}

GET /agent/tools
Returns: list of available tools with name, description, parameters

GET /agent/history/{session_id}
Returns conversation history for a session

DELETE /agent/history/{session_id}
Clears conversation history

Add middleware: request logging, CORS, rate limiting (10 requests/minute per IP).
Include a health check at GET /health.
```

---

### Prompt P5-4 — Agent System Prompt and Persona

```
Create src/agent/prompts.py with the system prompts for the data lakehouse agent.

ROUTER_SYSTEM_PROMPT:
Write a detailed system prompt for the routing step. It should:
- Describe the agent's role: "You are the AI orchestration layer of a production data lakehouse..."
- List each tool with its use case in plain English
- Instruct the agent to prefer query_data + get_metric_trend for analytical questions
- Instruct it to run run_quality_checks before answering questions about data accuracy
- Tell it to always call get_table_schema before writing SQL queries
- Include examples of question → tool mapping:
  - "What caused the drop in signups last week?" → [get_metric_trend(signups, 14), query_data(signup breakdown SQL)]
  - "Is the pipeline healthy?" → [get_pipeline_status()]
  - "Run the daily models" → [run_dbt_models(models="mart")]

SYNTHESIZER_SYSTEM_PROMPT:
Write the synthesis prompt. It should instruct the agent to:
- Lead with the direct answer (no preamble)
- Use specific numbers from the data
- Show trend direction with ↑ ↓ → symbols
- Format tables in Markdown
- End with: "Data as of [timestamp from tool results]"
- If data is insufficient to answer: say exactly what data is missing and suggest next steps

Also write EXAMPLE_QUESTIONS: list of 20 example questions the agent can answer, 
organized by category (pipeline health, analytics, data quality, business metrics).
```

---

### Prompt P5-5 — Agent Tests

```
Write tests in tests/test_agent.py for the LangGraph agent.

Use pytest-asyncio. Mock the Claude API responses using unittest.mock.

Test cases:
1. router correctly selects get_metric_trend tool for "show me signup trends"
2. router selects query_data for "how many transactions yesterday?"
3. router selects run_quality_checks for "is the data quality good?"
4. tool_executor runs multiple tools in parallel (verify with timing — should be faster than sequential)
5. synthesizer produces a Markdown-formatted answer with a number from the mocked tool result
6. SQL injection blocked: query_data("DROP TABLE users") returns error string, does not execute
7. Conversation history is preserved across two turns in the same session_id
8. Streaming endpoint yields events in correct order: thinking → tool_result → answer → done

Mock the Claude API to return deterministic tool_use responses.
```

---

## 🔍 Verification

```bash
# Start the agent API
uvicorn src.agent.api:app --reload --port 8100

# Test with curl
curl -X POST http://localhost:8100/agent/chat \
  -H "Content-Type: application/json" \
  -d '{"question": "What caused the drop in signups last week?", "session_id": "test-001"}'

# Test the streaming endpoint
curl -N http://localhost:8100/agent/stream \
  -X POST -H "Content-Type: application/json" \
  -d '{"question": "Is the pipeline healthy?", "session_id": "test-002"}'

# Run tests
pytest tests/test_agent.py -v
```

---

## 📝 Commit Checkpoint

```bash
git add src/agent/ tests/test_agent.py
git commit -m "phase-5: LangGraph orchestration agent — tool-calling, streaming, FastAPI"
git push origin main
```

---

**← [Phase 4](./phase-4-data-quality.md)** | **[Phase 6 →](./phase-6-serving.md)**
