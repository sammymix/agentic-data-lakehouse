
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select conversion_rate
from "lakehouse"."dbt_dev"."stg_user_sessions"
where conversion_rate is null



  
  
      
    ) dbt_internal_test