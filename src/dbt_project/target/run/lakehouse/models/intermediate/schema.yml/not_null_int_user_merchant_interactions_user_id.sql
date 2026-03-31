
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select user_id
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where user_id is null



  
  
      
    ) dbt_internal_test