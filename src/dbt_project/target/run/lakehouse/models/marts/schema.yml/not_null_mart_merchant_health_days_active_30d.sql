
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select days_active_30d
from "lakehouse"."dbt_dev"."mart_merchant_health"
where days_active_30d is null



  
  
      
    ) dbt_internal_test