
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select avg_session_depth
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where avg_session_depth is null



  
  
      
    ) dbt_internal_test