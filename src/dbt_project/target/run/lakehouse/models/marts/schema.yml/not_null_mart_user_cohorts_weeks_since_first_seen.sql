
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select weeks_since_first_seen
from "lakehouse"."dbt_dev"."mart_user_cohorts"
where weeks_since_first_seen is null



  
  
      
    ) dbt_internal_test