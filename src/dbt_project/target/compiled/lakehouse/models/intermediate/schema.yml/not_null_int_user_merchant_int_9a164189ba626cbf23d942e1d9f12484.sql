
    
    



select merchant_daily_volume_usd
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_daily_volume_usd is null


