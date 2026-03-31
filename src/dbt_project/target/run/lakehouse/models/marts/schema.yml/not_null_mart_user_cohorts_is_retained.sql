
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select is_retained
from "lakehouse"."dbt_dev"."mart_user_cohorts"
where is_retained is null



  
  
      
    ) dbt_internal_test