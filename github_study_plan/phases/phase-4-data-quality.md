# Phase 4 — Great Expectations Data Quality

> **Goal:** Automated data quality gates that run after every Spark job and dbt run, with HTML reports saved to MinIO and Slack alerts on failure.
> **Duration:** Week 4

---

## ✅ Checklist

- [ ] Great Expectations (GX) project initialized
- [ ] Data context configured for PostgreSQL + MinIO
- [ ] Expectation Suite for silver/user_events
- [ ] Expectation Suite for silver/transactions
- [ ] Expectation Suite for gold/user_sessions
- [ ] Checkpoint configured for each suite
- [ ] HTML validation reports saving to MinIO
- [ ] Slack webhook alert when any expectation fails
- [ ] GX integrated into Makefile as `make ge-checkpoint`

---

## 📖 Read First

- Great Expectations docs: "Core Concepts" section — understand Expectation Suites, Checkpoints, and Data Docs
- Watch: "Great Expectations in 10 minutes" on YouTube
- Study the `great_expectations/` examples folder in the GX GitHub repo

---

## 🧠 Concepts to Understand Before Coding

**Great Expectations vs dbt tests:**
- dbt tests: run in SQL inside the warehouse — fast, good for schema-level checks
- Great Expectations: run in Python — better for statistical checks, distribution checks, and cross-dataset comparisons

Use both. dbt catches structural issues; GX catches distribution drift and business rule violations.

**Three key objects:**
- **Expectation Suite**: a collection of assertions about your data ("column X is never null", "values are between 0 and 1")
- **Checkpoint**: runs a suite against a batch of data and saves the result
- **Data Docs**: auto-generated HTML reports showing pass/fail for every expectation

---

## 🤖 Claude Code Prompts — Phase 4

### Prompt P4-1 — GX Project Setup

```
Initialize a Great Expectations v0.18+ project in src/expectations/.

Configure the Data Context for:
1. A PostgreSQL datasource named 'lakehouse_pg' connecting to localhost:5432
2. A MinIO datasource named 'lakehouse_s3' connecting to local MinIO
3. Data Docs site saving HTML reports to MinIO bucket 'data-docs' at s3a://data-docs/

Create the file structure:
src/expectations/
  great_expectations.yml
  expectations/          ← where suites are stored
  checkpoints/           ← checkpoint configs
  plugins/               ← custom expectations
  uncommitted/
    config_variables.yml ← sensitive config (gitignored)

Write a context_factory.py that returns a configured DataContext from environment variables (no hardcoded credentials).
```

---

### Prompt P4-2 — Expectation Suites

```
Create three Great Expectations Expectation Suites in src/expectations/.

Suite 1: silver_user_events_suite
Expectations:
- user_id: never null, matches UUID regex pattern
- event_type: values in set (click, view, search, purchase, signup, logout)
- timestamp: never null, between 2020-01-01 and tomorrow
- event_date: never null, equals date portion of timestamp
- conversion_rate: between 0.0 and 1.0 (on the gold table)
- Row count: between 1000 and 10,000,000 (sanity check)
- Completeness: user_id null rate < 0.001

Suite 2: silver_transactions_suite  
Expectations:
- transaction_id: unique, never null
- amount_usd: between 0.01 and 100000
- amount_bucket: values in set (micro, small, medium, large)
- flagged_rate aggregate: < 0.05 (business rule — alert if fraud rate spikes)
- velocity_flag: null rate < 1.0 (column always populated)

Suite 3: gold_user_sessions_suite
Expectations:
- conversion_rate: between 0.0 and 1.0
- total_sessions: > 0 for every row
- No duplicate (user_id, session_date) pairs
- avg_session_depth: between 1.0 and 500.0

Write each suite as a Python file that creates and saves the suite programmatically using the GX fluent API.
```

---

### Prompt P4-3 — Checkpoints and Alerting

```
Create GX Checkpoints and a Slack alerting integration in src/expectations/.

checkpoints/run_silver_checks.py:
- Load the silver_user_events_suite and silver_transactions_suite
- Run both against the latest data in PostgreSQL
- Save HTML Data Docs to MinIO s3a://data-docs/
- Return a CheckpointResult

alerting/slack_notifier.py:
- Takes a CheckpointResult
- If any expectation FAILED: post a Slack message via webhook with:
  - Suite name
  - Number of failed expectations
  - List of failed expectation types and column names  
  - Link to the HTML Data Docs report
  - A red ❌ emoji header
- If all passed: optionally post a green ✅ summary (configurable via env var GE_SLACK_ON_SUCCESS)

scripts/run_quality_checks.py:
- Main script that:
  1. Runs all three checkpoints
  2. Prints a colored summary table: Suite | Status | Passed | Failed | Report URL
  3. Calls Slack notifier
  4. Exits with code 1 if any suite failed (so CI/CD pipelines can detect failure)

Environment variables: SLACK_WEBHOOK_URL, GE_SLACK_ON_SUCCESS, MINIO_ENDPOINT, etc.
```

---

## 🔍 Verification

```bash
# Run all quality checks
python scripts/run_quality_checks.py

# Expected output:
# Suite                      | Status | Passed | Failed | Report URL
# silver_user_events_suite   | ✓ PASS | 8      | 0      | http://...
# silver_transactions_suite  | ✓ PASS | 6      | 0      | http://...
# gold_user_sessions_suite   | ✓ PASS | 5      | 0      | http://...

# Open the HTML report in MinIO Console
# s3://data-docs/index.html

# Test alert by forcing a failure
python -c "
# Temporarily insert a row with null user_id
import psycopg2
conn = psycopg2.connect('postgresql://postgres:password@localhost/lakehouse')
cur = conn.cursor()
cur.execute(\"INSERT INTO silver_user_events (user_id, event_type, timestamp) VALUES (NULL, 'click', NOW())\")
conn.commit()
"
python scripts/run_quality_checks.py
# Should see ❌ FAIL and receive a Slack alert
```

---

## 📝 Commit Checkpoint

```bash
git add src/expectations/ scripts/run_quality_checks.py
git commit -m "phase-4: data quality — GX expectation suites + checkpoints + Slack alerting"
git push origin main
```

---

**← [Phase 3](./phase-3-dbt.md)** | **[Phase 5 →](./phase-5-langgraph-agent.md)**
