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
FROM {{ source('gold', 'daily_transactions') }}  t
LEFT JOIN {{ ref('merchant_categories') }}        mc
    ON t.merchant_id = mc.merchant_id
