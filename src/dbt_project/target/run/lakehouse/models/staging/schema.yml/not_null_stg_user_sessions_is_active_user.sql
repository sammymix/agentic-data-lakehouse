
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select is_active_user
from "lakehouse"."dbt_dev"."stg_user_sessions"
where is_active_user is null



  
  
      
    ) dbt_internal_test