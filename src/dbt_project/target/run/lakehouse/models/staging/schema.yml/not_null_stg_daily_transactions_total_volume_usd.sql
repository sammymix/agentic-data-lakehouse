
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_volume_usd
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where total_volume_usd is null



  
  
      
    ) dbt_internal_test