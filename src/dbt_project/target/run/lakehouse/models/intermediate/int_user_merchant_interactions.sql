
  create view "lakehouse"."dbt_dev"."int_user_merchant_interactions__dbt_tmp"
    
    
  as (
    SELECT
    u.user_id,
    u.session_date,
    d.merchant_id,

    -- User session metrics
    u.total_sessions,
    u.total_events,
    u.conversion_events,
    u.conversion_rate,
    u.avg_session_depth,
    u.top_event_type,
    u.is_active_user,
    u.engagement_tier,

    -- Merchant daily context
    d.transaction_count      AS merchant_daily_txn_count,
    d.total_volume_usd       AS merchant_daily_volume_usd,
    d.avg_transaction_usd    AS merchant_avg_txn_usd,
    d.flagged_rate           AS merchant_flagged_rate,

    -- Derived score
    (u.conversion_rate * 100) + (u.avg_session_depth * 2) AS user_value_score

FROM "lakehouse"."dbt_dev"."stg_user_sessions"       u
JOIN "lakehouse"."dbt_dev"."stg_daily_transactions"  d
    ON u.session_date = d.transaction_date
  );