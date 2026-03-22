# Phase 3 — dbt Transformations

> **Goal:** Build a dbt project on top of the gold Delta Lake tables that creates analytics-ready models, adds business logic, and generates documentation automatically.
> **Duration:** Weeks 3–4

---

## ✅ Checklist

- [ ] dbt project initialized and connected to PostgreSQL (or BigQuery)
- [ ] Source definitions pointing to gold Delta tables
- [ ] Staging models (1-to-1 with sources, light renaming)
- [ ] Intermediate models (business logic joins)
- [ ] Mart models (final analytics-ready tables)
- [ ] dbt tests: not_null, unique, accepted_values, relationships
- [ ] dbt docs generated and served
- [ ] Makefile targets for dbt run, dbt test, dbt docs
- [ ] Seeds for reference data (merchant categories, currency codes)
- [ ] Snapshots for slowly changing dimensions

---

## 📖 Read First

- **Analytics Engineering with dbt** — Chapters 1–5 (free at docs.getdbt.com)
- Watch: dbt Labs "What is dbt?" and "dbt Fundamentals" on YouTube
- Study: [jaffle_shop](https://github.com/dbt-labs/jaffle_shop) GitHub repo — the reference dbt project

---

## 🧠 Concepts to Understand Before Coding

**dbt's job:** dbt only does the T in ELT. It does not move data — it transforms data that is already in your warehouse using SQL SELECT statements. You write a SELECT; dbt handles the CREATE TABLE/VIEW.

**Model layers:**
```
sources  →  staging  →  intermediate  →  marts
(raw)       (renamed)    (joined)         (analytics-ready)
```

**Why dbt over raw SQL scripts?**  
dbt gives you: version control for SQL, auto-generated documentation with data lineage, built-in testing, macros for reusable logic, and environment management (dev vs prod). It turns SQL into software engineering.

---

## 🤖 Claude Code Prompts — Phase 3

### Prompt P3-1 — dbt Project Setup

```
Initialize a dbt Core project in src/dbt_project/ connected to a PostgreSQL database.

Run: dbt init lakehouse inside src/

Configure profiles.yml to connect to:
- dev: local PostgreSQL (localhost:5432, database=lakehouse, schema=dbt_dev)
- prod: same DB but schema=dbt_prod

Create the dbt_project.yml with:
- project name: lakehouse
- models path: models/
- seeds path: seeds/
- snapshots path: snapshots/
- Model materializations: staging=view, intermediate=view, marts=table
- Tags: staging models tagged 'staging', mart models tagged 'mart'

Create models/ with subdirectories: staging/, intermediate/, marts/
Create a sources.yml in staging/ that defines two sources:
- source name 'gold', tables: user_sessions, daily_transactions (these are the gold Delta Lake tables loaded into PostgreSQL via an external table or JDBC sync)

Write a README for the dbt project explaining the layer structure and how to run it.
```

---

### Prompt P3-2 — Staging Models

```
Create dbt staging models in src/dbt_project/models/staging/.

stg_user_sessions.sql:
SELECT
  user_id,
  session_date,
  total_sessions,
  total_events,
  conversion_events,
  conversion_rate,
  avg_session_depth,
  top_event_type,
  first_event_ts,
  last_event_ts,
  is_active_user,
  -- Rename for clarity
  total_events AS event_count,
  -- Derived
  CASE WHEN conversion_rate > 0.1 THEN 'high' WHEN conversion_rate > 0.02 THEN 'medium' ELSE 'low' END AS engagement_tier
FROM {{ source('gold', 'user_sessions') }}

stg_daily_transactions.sql:
SELECT
  merchant_id,
  transaction_date,
  transaction_count,
  unique_users,
  total_volume_usd,
  avg_transaction_usd,
  p95_transaction_usd,
  flagged_count,
  flagged_rate,
  velocity_flagged_count,
  -- Derived
  total_volume_usd / NULLIF(transaction_count, 0) AS revenue_per_transaction
FROM {{ source('gold', 'daily_transactions') }}

Add schema.yml with not_null, unique, and accepted_values tests for both models.
```

---

### Prompt P3-3 — Intermediate and Mart Models

```
Create intermediate and mart dbt models.

models/intermediate/int_user_merchant_interactions.sql:
Join stg_user_sessions with stg_daily_transactions on the date. 
Produce one row per user_id per day per merchant_id with:
- All user session metrics for that day
- The merchant's daily volume for context
- A user_value_score: (conversion_rate * 100) + (avg_session_depth * 2)

models/marts/mart_user_cohorts.sql:
From stg_user_sessions, build weekly cohorts:
- cohort_week: DATE_TRUNC('week', session_date)
- user_id
- weeks_since_first_seen: DATEDIFF(weeks, MIN(session_date) OVER (PARTITION BY user_id), session_date)
- is_retained: true if user was active this week
- cumulative_conversions: running sum of conversion_events
This is a retention analysis model.

models/marts/mart_merchant_health.sql:
From stg_daily_transactions, one row per merchant with 30-day rolling metrics:
- merchant_id
- avg_daily_volume_30d, volume_trend (last 7d vs prior 7d, as percentage change)
- avg_flagged_rate_30d
- risk_tier: 'high' if avg_flagged_rate > 0.05, 'medium' if > 0.02, else 'low'
- days_active_30d: count of days with at least one transaction

Add full schema.yml with tests and descriptions for all models.
Generate dbt docs with: dbt docs generate && dbt docs serve --port 8085
```

---

### Prompt P3-4 — Seeds and Snapshots

```
Create dbt seeds and snapshots for the lakehouse project.

Seeds:
1. seeds/merchant_categories.csv — a CSV with merchant_id, category_name, category_code, risk_weight (float). Create 20 sample rows with realistic merchant category codes (5411=grocery, 5812=restaurants, etc.)
2. seeds/currency_codes.csv — currency_code, currency_name, region, is_major_currency (boolean). Include 15 currencies.

Update stg_daily_transactions.sql to join with the merchant_categories seed.

Snapshots:
Create snapshots/snap_merchant_health.sql — a Type 2 SCD snapshot of mart_merchant_health.
Use the 'timestamp' strategy with updated_at column.
This captures the history of each merchant's risk_tier over time.

Add a dbt macro in macros/cents_to_dollars.sql:
{% macro cents_to_dollars(column_name) %}
  {{ column_name }} / 100.0
{% endmacro %}
(We won't use it now but it shows how macros work)
```

---

## 🔍 Verification

```bash
cd src/dbt_project

# Run all models
dbt run

# Run all tests
dbt test

# Check test output — should be all PASS
dbt test --select staging

# Generate and serve docs
dbt docs generate
dbt docs serve --port 8085
# Open http://localhost:8085 — explore the lineage graph
```

The lineage graph in dbt docs should show:
```
sources → stg_user_sessions ─────────────────────────────→ mart_user_cohorts
sources → stg_daily_transactions → int_user_merchant_interactions
                                 → mart_merchant_health
```

---

## 📝 Commit Checkpoint

```bash
git add src/dbt_project/
git commit -m "phase-3: dbt models — staging, intermediate, mart layers with full tests"
git push origin main
```

---

**← [Phase 2](./phase-2-delta-lake.md)** | **[Phase 4 →](./phase-4-data-quality.md)**
