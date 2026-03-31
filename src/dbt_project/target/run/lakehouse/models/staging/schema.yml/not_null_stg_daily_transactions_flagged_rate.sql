
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select flagged_rate
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where flagged_rate is null



  
  
      
    ) dbt_internal_test