
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select unique_users
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where unique_users is null



  
  
      
    ) dbt_internal_test