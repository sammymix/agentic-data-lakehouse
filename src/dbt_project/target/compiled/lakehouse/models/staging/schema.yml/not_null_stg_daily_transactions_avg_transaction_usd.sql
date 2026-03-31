
    
    



select avg_transaction_usd
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where avg_transaction_usd is null


