# Phase 2 — Delta Lake (Bronze / Silver / Gold)

> **Goal:** Build PySpark jobs that transform raw bronze data into cleaned silver and business-ready gold Delta Lake tables using the medallion architecture.
> **Duration:** Weeks 2–3

---

## ✅ Checklist

- [ ] Understand the medallion architecture (bronze/silver/gold) conceptually
- [ ] Spark session factory with Delta Lake configured
- [ ] Bronze reader that consumes from MinIO bronze bucket
- [ ] Silver job: UserEvents — dedup, clean, parse, enrich
- [ ] Silver job: Transactions — clean, currency normalize, compute risk flags
- [ ] Gold job: User session aggregates (business-ready analytics table)
- [ ] Gold job: Daily transaction summary
- [ ] Schema enforcement on all Delta tables
- [ ] Z-ordering and OPTIMIZE for query performance
- [ ] Unit tests for all transformations
- [ ] Jobs run as Spark submit on the local Spark cluster

---

## 📖 Read First

- **Delta Lake: The Definitive Guide** — Chapters on ACID transactions and the medallion architecture
- Watch: Databricks "Medallion Architecture" video on YouTube
- **Designing Data-Intensive Applications** Chapter 3 (storage engines — understand why Delta Lake's approach works)

---

## 🧠 Concepts to Understand Before Coding

**The Medallion Architecture:**

```
Bronze (raw)        → exact copy of source data, never modified
Silver (cleaned)    → deduplicated, validated, type-cast, enriched
Gold (business)     → aggregated, joined, analytics-ready
```

**Why Delta Lake?**  
Delta adds ACID transactions to Parquet files on S3. This means no partial writes, schema enforcement, time travel (query data as it was yesterday), and MERGE operations for upserts. Without Delta, your S3 data lake is just files with no guarantees.

**Why keep bronze exactly as received?**  
Bronze is your audit log. If a downstream model produces bad results, you can trace it all the way back to the original raw message. Never transform bronze — always read from it and write to silver.

---

## 🤖 Claude Code Prompts — Phase 2

### Prompt P2-1 — Spark Session Factory

```
Create src/spark_jobs/spark_session.py — a reusable SparkSession factory for a Delta Lake lakehouse on MinIO (S3-compatible).

Requirements:
- Configure Delta Lake packages: io.delta:delta-core_2.12:2.4.0
- Configure Hadoop AWS: org.apache.hadoop:hadoop-aws:3.3.4
- Set MinIO endpoint, access key, secret from environment variables
- Enable adaptive query execution
- Set checkpoint directory to s3a://checkpoints/
- Set Delta Lake as the catalog
- Configure event log to s3a://spark-logs/
- Return a function create_spark_session(app_name: str) -> SparkSession

Also create a delta_utils.py with helpers:
- create_delta_table_if_not_exists(spark, path, schema, partition_cols)  
- optimize_table(spark, path)  
- vacuum_table(spark, path, retention_hours=168)
- get_table_stats(spark, path) → dict with row count, file count, size_bytes
```

---

### Prompt P2-2 — Bronze to Silver: UserEvents

```
Create src/spark_jobs/silver_user_events.py — a PySpark batch job that reads raw UserEvent JSON from MinIO bronze layer and writes a cleaned Delta table to s3a://silver/user_events/.

Transformations to apply:
1. Parse timestamp strings to proper TimestampType
2. Remove exact duplicates (same user_id + session_id + event_type + timestamp)
3. Cast all columns to correct types from the schema
4. Add derived columns:
   - event_date: DateType extracted from timestamp
   - hour_of_day: IntegerType (0-23)
   - is_conversion: BooleanType (true if event_type IN (purchase, signup))
5. Filter out records where user_id is null or timestamp is before 2020-01-01
6. Add ingestion_ts: current_timestamp() as the processing time

Write mode: MERGE on user_id + session_id + timestamp (upsert pattern — safe to re-run)
Partition by: event_date
Z-order by: user_id (for efficient per-user queries)

Include a run() function and a __main__ block for spark-submit.
Log: records_read, records_written, duplicates_removed, nulls_dropped.
```

---

### Prompt P2-3 — Bronze to Silver: Transactions

```
Create src/spark_jobs/silver_transactions.py — PySpark job that cleans raw Transaction JSON from bronze and writes to s3a://silver/transactions/.

Transformations:
1. Parse and validate timestamps
2. Normalize currency: convert all amounts to USD using a static exchange rate dict (hardcode EUR=1.08, GBP=1.27, CAD=0.74, default others to 1.0)
3. Add columns:
   - amount_usd: Decimal(12,2)
   - amount_bucket: StringType — 'micro' (<$10), 'small' ($10-$100), 'medium' ($100-$1000), 'large' (>$1000)
   - day_of_week: IntegerType (0=Monday)
   - is_weekend: BooleanType
4. Compute merchant_transaction_count: count of transactions per merchant_id in the batch (window function)
5. Flag velocity_flag: true if same user_id has >5 transactions in any 1-hour window (window function)

Write mode: MERGE on transaction_id
Partition by: year(timestamp), month(timestamp)
Z-order by: user_id, merchant_id
```

---

### Prompt P2-4 — Silver to Gold: Business Tables

```
Create src/spark_jobs/gold_user_sessions.py and gold_daily_transactions.py.

gold_user_sessions.py:
Reads from silver/user_events and produces s3a://gold/user_sessions/ — one row per user per day with:
- user_id, session_date
- total_sessions: count distinct session_ids
- total_events: count all events
- conversion_events: count where is_conversion=true
- conversion_rate: conversion_events / total_events
- avg_session_depth: avg events per session
- top_event_type: mode of event_type
- first_event_ts, last_event_ts
- is_active_user: true if conversion_events > 0

gold_daily_transactions.py:
Reads from silver/transactions and produces s3a://gold/daily_transactions/ — one row per merchant per day with:
- merchant_id, transaction_date
- transaction_count, unique_users
- total_volume_usd, avg_transaction_usd, p95_transaction_usd
- flagged_count, flagged_rate
- velocity_flagged_count

Both jobs:
- Write mode: OVERWRITE partition (idempotent daily re-runs)
- Partition by: year, month, day
- Include data quality checks: assert row count > 0, assert no nulls in key columns
- Log job stats on completion
```

---

### Prompt P2-5 — Tests for Spark Jobs

```
Write pytest tests in tests/test_spark_jobs.py for the Delta Lake transformation jobs.

Use pytest with a session-scoped SparkSession fixture pointing to local mode (no MinIO needed).
Use delta-spark in local mode with a temp directory.

Test cases:
1. silver_user_events: given 100 raw events including 5 exact duplicates and 3 null user_ids, output has 92 rows with correct types and derived columns
2. silver_user_events: timestamp in the future is filtered out
3. silver_transactions: amount_bucket correctly assigns 'micro' for $5, 'large' for $1500
4. silver_transactions: velocity_flag correctly fires when same user_id has 6 transactions within 1 hour
5. gold_user_sessions: conversion_rate is 0.0 for a user with no purchase/signup events
6. gold_user_sessions: MERGE mode produces correct row count when re-run with same data (idempotent)

Use pytest parametrize for the amount_bucket test.
```

---

## 🔍 Verification

```bash
# Submit silver jobs to local Spark cluster
docker exec spark-master spark-submit \
  --packages io.delta:delta-core_2.12:2.4.0 \
  /app/src/spark_jobs/silver_user_events.py

# Check output in MinIO Console: silver/ bucket should have Parquet files
# Run Delta table stats
python -c "
from src.spark_jobs.spark_session import create_spark_session
from src.spark_jobs.delta_utils import get_table_stats
spark = create_spark_session('verify')
print(get_table_stats(spark, 's3a://silver/user_events'))
"

# Run tests
pytest tests/test_spark_jobs.py -v
```

---

## 📝 Commit Checkpoint

```bash
git add src/spark_jobs/ tests/test_spark_jobs.py
git commit -m "phase-2: Delta Lake medallion architecture — bronze→silver→gold jobs"
git push origin main
```

---

**← [Phase 1](./phase-1-ingestion.md)** | **[Phase 3 →](./phase-3-dbt.md)**
