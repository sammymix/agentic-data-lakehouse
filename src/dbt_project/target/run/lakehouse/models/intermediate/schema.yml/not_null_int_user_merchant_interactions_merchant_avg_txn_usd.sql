
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select merchant_avg_txn_usd
from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
where merchant_avg_txn_usd is null



  
  
      
    ) dbt_internal_test