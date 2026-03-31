
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_events
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where total_events is null



  
  
      
    ) dbt_internal_test