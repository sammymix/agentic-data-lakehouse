
    
    



select p95_transaction_usd
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where p95_transaction_usd is null


