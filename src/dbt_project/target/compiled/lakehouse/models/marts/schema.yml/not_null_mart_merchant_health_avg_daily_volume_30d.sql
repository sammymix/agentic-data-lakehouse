
    
    



select avg_daily_volume_30d
from "lakehouse"."dbt_dev"."mart_merchant_health"
where avg_daily_volume_30d is null


