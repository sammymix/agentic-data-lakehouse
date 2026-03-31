
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select cohort_week
from "lakehouse"."dbt_dev"."mart_user_cohorts"
where cohort_week is null



  
  
      
    ) dbt_internal_test