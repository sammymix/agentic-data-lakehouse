
    
    



select flagged_rate
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where flagged_rate is null


