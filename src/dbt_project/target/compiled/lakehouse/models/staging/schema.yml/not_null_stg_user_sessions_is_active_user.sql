
    
    



select is_active_user
from "lakehouse"."dbt_dev"."stg_user_sessions"
where is_active_user is null


