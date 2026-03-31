
    
    



select avg_flagged_rate_30d
from "lakehouse"."dbt_dev"."mart_merchant_health"
where avg_flagged_rate_30d is null


