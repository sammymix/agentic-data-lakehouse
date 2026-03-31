
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select cumulative_conversions
from "lakehouse"."dbt_dev"."mart_user_cohorts"
where cumulative_conversions is null



  
  
      
    ) dbt_internal_test