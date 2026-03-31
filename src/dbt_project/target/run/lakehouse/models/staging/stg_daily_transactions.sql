
  create view "lakehouse"."dbt_dev"."stg_daily_transactions__dbt_tmp"
    
    
  as (
    SELECT
  t.merchant_id,
  t.txn_date AS transaction_date,
  t.transaction_count,
  t.unique_users,
  t.total_volume_usd,
  t.avg_transaction_usd,
  t.p95_transaction_usd,
  t.flagged_rate,
  -- Enriched from seed
  mc.category_name,
  mc.category_code,
  mc.risk_weight,
  -- Derived
  t.total_volume_usd / NULLIF(t.transaction_count, 0) AS revenue_per_transaction
FROM "lakehouse"."gold"."daily_transactions"  t
LEFT JOIN "lakehouse"."dbt_dev"."merchant_categories"        mc
    ON t.merchant_id = mc.merchant_id
  );