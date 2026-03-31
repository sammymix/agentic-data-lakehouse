
    
    



select merchant_daily_txn_count
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_daily_txn_count is null


