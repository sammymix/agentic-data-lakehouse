
  
    

  create  table "lakehouse"."dbt_dev"."mart_user_cohorts__dbt_tmp"
  
  
    as
  
  (
    SELECT
    user_id,
    session_date,
    DATE_TRUNC('week', session_date)::DATE                        AS cohort_week,

    -- Weeks elapsed since the user's earliest observed session
    -- DATE - DATE returns INTEGER days in PostgreSQL
    (session_date - MIN(session_date) OVER (PARTITION BY user_id)) / 7
                                                                  AS weeks_since_first_seen,

    -- A user is retained if they were active (is_active_user) this week
    is_active_user                                                AS is_retained,

    -- Running total of conversion events per user, ordered by date
    SUM(conversion_events) OVER (
        PARTITION BY user_id
        ORDER BY session_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    )                                                             AS cumulative_conversions

FROM "lakehouse"."dbt_dev"."stg_user_sessions"
  );
  