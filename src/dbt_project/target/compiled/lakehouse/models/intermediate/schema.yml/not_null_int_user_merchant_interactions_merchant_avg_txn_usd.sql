
    
    



select merchant_avg_txn_usd
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_avg_txn_usd is null


