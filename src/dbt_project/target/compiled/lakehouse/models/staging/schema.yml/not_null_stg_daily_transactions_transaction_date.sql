
    
    



select transaction_date
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where transaction_date is null


