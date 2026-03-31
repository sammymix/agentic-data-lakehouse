
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select merchant_daily_txn_count
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_daily_txn_count is null



  
  
      
    ) dbt_internal_test