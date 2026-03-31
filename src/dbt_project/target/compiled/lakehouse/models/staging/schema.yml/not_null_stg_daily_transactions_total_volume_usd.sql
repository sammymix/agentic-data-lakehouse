
    
    



select total_volume_usd
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where total_volume_usd is null


