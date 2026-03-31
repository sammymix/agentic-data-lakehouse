
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select event_count
from "lakehouse"."dbt_dev"."stg_user_sessions"
where event_count is null



  
  
      
    ) dbt_internal_test