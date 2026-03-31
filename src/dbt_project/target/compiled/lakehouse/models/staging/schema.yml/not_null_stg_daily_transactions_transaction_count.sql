
    
    



select transaction_count
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where transaction_count is null


