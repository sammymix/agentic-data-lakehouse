
      
  
    

  create  table "lakehouse"."snapshots"."snap_merchant_health"
  
  
    as
  
  (
    
    

    select *,
        md5(coalesce(cast(merchant_id as varchar ), '')
         || '|' || coalesce(cast(updated_at as varchar ), '')
        ) as dbt_scd_id,
        updated_at as dbt_updated_at,
        updated_at as dbt_valid_from,
        
  
  coalesce(nullif(updated_at, updated_at), null)
  as dbt_valid_to
from (
        



/*
  Type 2 SCD snapshot of mart_merchant_health.

  Each time mart_merchant_health is rebuilt (updated_at advances), dbt compares
  the new updated_at value to the stored one.  When the timestamp changes dbt
  closes the previous row (dbt_valid_to = new updated_at) and inserts a fresh
  row, preserving the full history of each merchant's risk_tier over time.

  Standard dbt snapshot columns added automatically:
    dbt_scd_id       — surrogate key for each historical record
    dbt_updated_at   — timestamp when dbt last touched this row
    dbt_valid_from   — when this version became active
    dbt_valid_to     — when this version was superseded (NULL = current)
*/

SELECT
    merchant_id,
    snapshot_date,
    updated_at,
    avg_daily_volume_30d,
    volume_trend,
    avg_flagged_rate_30d,
    risk_tier,
    days_active_30d

FROM "lakehouse"."dbt_dev"."mart_merchant_health"

    ) sbq



  );
  
  