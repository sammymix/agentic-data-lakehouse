
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select session_date
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where session_date is null



  
  
      
    ) dbt_internal_test