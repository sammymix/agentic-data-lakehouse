
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select engagement_tier
from "lakehouse"."dbt_dev"."stg_user_sessions"
where engagement_tier is null



  
  
      
    ) dbt_internal_test