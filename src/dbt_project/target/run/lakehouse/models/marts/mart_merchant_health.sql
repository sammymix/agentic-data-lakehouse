
  
    

  create  table "lakehouse"."dbt_dev"."mart_merchant_health__dbt_tmp"
  
  
    as
  
  (
    WITH base AS (
    SELECT
        merchant_id,
        transaction_date,
        total_volume_usd,
        flagged_rate,
        transaction_count,

        -- 30-day rolling average daily volume
        AVG(total_volume_usd) OVER (
            PARTITION BY merchant_id
            ORDER BY transaction_date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                                          AS avg_daily_volume_30d,

        -- Last 7 days average volume
        AVG(total_volume_usd) OVER (
            PARTITION BY merchant_id
            ORDER BY transaction_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )                                                          AS avg_volume_last_7d,

        -- Prior 7 days average volume (days 8–14 back)
        AVG(total_volume_usd) OVER (
            PARTITION BY merchant_id
            ORDER BY transaction_date
            ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING
        )                                                          AS avg_volume_prior_7d,

        -- 30-day rolling average flagged rate
        AVG(flagged_rate) OVER (
            PARTITION BY merchant_id
            ORDER BY transaction_date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                                          AS avg_flagged_rate_30d,

        -- Days active in the trailing 30-day window
        COUNT(*) OVER (
            PARTITION BY merchant_id
            ORDER BY transaction_date
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        )                                                          AS days_active_30d

    FROM "lakehouse"."dbt_dev"."stg_daily_transactions"
),

latest AS (
    -- One row per merchant: the most recent date's snapshot
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY merchant_id ORDER BY transaction_date DESC
        ) AS rn
    FROM base
)

SELECT
    merchant_id,
    transaction_date                                               AS snapshot_date,
    NOW()::TIMESTAMP                                               AS updated_at,
    avg_daily_volume_30d,

    -- Volume trend: percentage change from prior 7d to last 7d
    CASE
        WHEN avg_volume_prior_7d IS NULL OR avg_volume_prior_7d = 0 THEN NULL
        ELSE ROUND(
            ((avg_volume_last_7d - avg_volume_prior_7d) / avg_volume_prior_7d * 100)::NUMERIC,
            2
        )
    END                                                            AS volume_trend,

    avg_flagged_rate_30d,

    CASE
        WHEN avg_flagged_rate_30d > 0.05 THEN 'high'
        WHEN avg_flagged_rate_30d > 0.02 THEN 'medium'
        ELSE 'low'
    END                                                            AS risk_tier,

    days_active_30d

FROM latest
WHERE rn = 1
  );
  