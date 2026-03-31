
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select merchant_id
from "lakehouse"."dbt_dev"."mart_merchant_health"
where merchant_id is null



  
  
      
    ) dbt_internal_test