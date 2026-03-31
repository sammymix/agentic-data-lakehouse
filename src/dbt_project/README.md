# lakehouse dbt project

dbt Core transformation layer sitting on top of the Gold Delta Lake tables
that have been synced into PostgreSQL.

## Architecture

```
Kafka → MinIO (bronze) → Spark (silver) → Spark (gold) → PostgreSQL → dbt → marts
```

The dbt project reads from the `gold` PostgreSQL schema (tables populated via
JDBC sync or an external-table mechanism like `pg_lakehouse`) and produces
analytical marts in `dbt_dev` (local) or `dbt_prod`.

## Layer structure

| Layer | Materialization | Tag | Purpose |
|-------|----------------|-----|---------|
| `staging` | view | `staging` | 1-to-1 rename/cast from source tables. No business logic. |
| `intermediate` | view | — | Reusable join and aggregation building blocks consumed by multiple marts. |
| `marts` | table | `mart` | Final, wide, business-facing tables. Persisted for query performance. |

### Staging (`models/staging/`)
Thin views over the two gold sources defined in `sources.yml`:

- `stg_user_sessions` — one row per `(user_id, event_date)`, sourced from `gold.user_sessions`
- `stg_daily_transactions` — one row per `(merchant_id, txn_date)`, sourced from `gold.daily_transactions`

No joins, no aggregations — only column renames and type documentation.

### Intermediate (`models/intermediate/`)
Place join-heavy or multi-source sub-queries here when they are referenced by
more than one mart.  Example: enriching user sessions with transaction data.

### Marts (`models/marts/`)
Wide, denormalised tables built for BI tools or ad-hoc analytics. Each mart
is materialized as a **table** so queries are fast without further tuning.

## Sources

Defined in `models/staging/sources.yml`.  Both tables are expected to exist
in the `gold` PostgreSQL schema:

| Source table | Spark job that populates it |
|---|---|
| `gold.user_sessions` | `src/spark_jobs/gold_user_sessions.py` |
| `gold.daily_transactions` | `src/spark_jobs/gold_daily_transactions.py` |

The tables are loaded into PostgreSQL from Delta Lake via a JDBC sink or an
external-table extension.  The dbt project does not manage that sync.

## Setup

### 1. Install dependencies

```bash
pip install dbt-core dbt-postgres
```

### 2. Configure credentials

Copy or symlink `profiles.yml` into `~/.dbt/` **or** pass `--profiles-dir .`
on every dbt command.  Override credentials via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `DBT_USER` | `postgres` | PostgreSQL user |
| `DBT_PASSWORD` | `postgres` | PostgreSQL password |

### 3. Verify the connection

```bash
# from src/dbt_project/
dbt debug --profiles-dir .
```

## Running dbt

```bash
cd src/dbt_project

# compile + run all models (dev target)
dbt run --profiles-dir .

# run only staging models
dbt run --profiles-dir . --select tag:staging

# run only mart models
dbt run --profiles-dir . --select tag:mart

# run tests
dbt test --profiles-dir .

# generate and serve docs
dbt docs generate --profiles-dir .
dbt docs serve

# target prod
dbt run --profiles-dir . --target prod
```

## Incremental / full-refresh

Mart models are plain `table` materializations by default.  For large tables
switch to `incremental` and add an `is_incremental()` filter in the model SQL.
Run a full-refresh when the schema changes:

```bash
dbt run --profiles-dir . --full-refresh --select marts
```
