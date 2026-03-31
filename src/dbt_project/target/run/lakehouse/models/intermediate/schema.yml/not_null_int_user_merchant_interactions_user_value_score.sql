
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select user_value_score
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where user_value_score is null



  
  
      
    ) dbt_internal_test