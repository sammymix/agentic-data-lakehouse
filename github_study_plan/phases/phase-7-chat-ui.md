# Phase 7 — Natural Language Chat UI

> **Goal:** A Streamlit chat interface that lets anyone query the data platform in plain English, with streaming responses, tool-use transparency, and chart rendering.
> **Duration:** Week 9

---

## ✅ Checklist

- [ ] Streamlit app with chat interface
- [ ] Streaming responses from the agent (shows "thinking" state)
- [ ] Tool-use transparency panel (shows which tools were called)
- [ ] Inline chart rendering for trend data
- [ ] Session persistence (conversation history shown)
- [ ] Example questions sidebar
- [ ] Pipeline status dashboard on the home screen
- [ ] Dark mode styling

---

## 🤖 Claude Code Prompts — Phase 7

### Prompt P7-1 — Streamlit Chat App

```
Create src/chat_ui/app.py — a Streamlit application as the natural-language interface for the data lakehouse.

Layout:
- Left sidebar: 
  - App title "Data Lakehouse Assistant"
  - Pipeline status widget (calls GET /agent/health — shows green/red dots for Kafka, Spark, dbt)
  - "Example Questions" section with 8 clickable buttons that auto-populate the chat input
  - "Clear conversation" button

- Main area:
  - Chat message history (st.chat_message for user and assistant)
  - Assistant messages should render Markdown including tables
  - If the agent response contains a trend data JSON block (format: ```trend-data {...}```), render it as a st.line_chart
  - A collapsed "🔧 Tools Used" expander showing which tools were called and their execution times
  - st.chat_input at the bottom

Behavior:
- On submit: call POST http://localhost:8100/agent/stream via httpx AsyncClient
- Show a "Thinking..." spinner while streaming
- Stream the response token by token using st.write_stream
- After response: show tool names in the expander

Session state: store conversation_history list, session_id (generate UUID once per browser session)

Styling: use a custom CSS block for a clean dark UI. Make the tool expander subtle — collapsed by default.
```

---

### Prompt P7-2 — Example Questions and Pipeline Dashboard

```
Add to src/chat_ui/app.py:

EXAMPLE_QUESTIONS list with 12 questions in 3 categories:
- Analytics: "What caused the drop in signups last week?", "Which merchants have the highest transaction volume this month?", "Show me the user retention trend for the last 30 days"
- Pipeline Health: "Is the data pipeline healthy?", "When did the last dbt run complete?", "Are there any data quality failures today?"
- Data Exploration: "What tables are available?", "Describe the mart_merchant_health model", "What columns does the user_sessions table have?"

Pipeline Status Widget:
- Calls GET http://localhost:8100/agent/tools to verify agent is running
- Calls GET http://localhost:8200/metrics/summary for latest metrics
- Shows 4 metric cards: Signups (7d), Active Users (7d), Transactions (7d), Revenue (7d)
- Each card shows value + trend arrow (↑ green if positive change, ↓ red if negative)
- Refresh button that calls st.rerun()

Add a second page "Pipeline Monitor" (using st.sidebar.radio):
- Shows a full-screen status table: service name, status, last_updated, message
- Auto-refreshes every 30 seconds using st.rerun() with time.sleep(30)
```

---

## 🔍 Verification

```bash
# Start all backend services
uvicorn src.agent.api:app --port 8100 &
uvicorn src.serving.query_api:app --port 8200 &

# Start the chat UI
streamlit run src/chat_ui/app.py --server.port 8501

# Open http://localhost:8501
# Click "What caused the drop in signups last week?"
# Should see streaming response with tool usage visible
```

---

## 📝 Commit Checkpoint

```bash
git add src/chat_ui/
git commit -m "phase-7: Streamlit chat UI — streaming, tool transparency, pipeline dashboard"
git push origin main
```

---

**← [Phase 6](./phase-6-serving.md)** | **[Phase 8 →](./phase-8-monitoring.md)**
