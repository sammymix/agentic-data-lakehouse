
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select avg_daily_volume_30d
from "lakehouse"."dbt_dev"."mart_merchant_health"
where avg_daily_volume_30d is null



  
  
      
    ) dbt_internal_test