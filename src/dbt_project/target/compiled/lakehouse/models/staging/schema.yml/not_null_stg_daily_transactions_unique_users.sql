
    
    



select unique_users
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where unique_users is null


