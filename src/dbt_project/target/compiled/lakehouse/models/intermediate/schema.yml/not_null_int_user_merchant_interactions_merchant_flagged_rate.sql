
    
    



select merchant_flagged_rate
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_flagged_rate is null


