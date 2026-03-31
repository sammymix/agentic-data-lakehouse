
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select avg_transaction_usd
from "lakehouse"."dbt_dev"."stg_daily_transactions"
where avg_transaction_usd is null



  
  
      
    ) dbt_internal_test