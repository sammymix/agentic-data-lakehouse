
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_sessions
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where total_sessions is null



  
  
      
    ) dbt_internal_test