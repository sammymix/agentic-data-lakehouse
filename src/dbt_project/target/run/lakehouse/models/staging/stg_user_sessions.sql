
  create view "lakehouse"."dbt_dev"."stg_user_sessions__dbt_tmp"
    
    
  as (
    SELECT
  user_id,
  event_date AS session_date,
  total_sessions,
  total_events,
  conversion_events,
  conversion_rate,
  avg_session_depth,
  top_event_type,
  is_active_user,
  -- Rename for clarity
  total_events AS event_count,
  -- Derived
  CASE WHEN conversion_rate > 0.1 THEN 'high' WHEN conversion_rate > 0.02 THEN 'medium' ELSE 'low' END AS engagement_tier
FROM "lakehouse"."gold"."user_sessions"
  );