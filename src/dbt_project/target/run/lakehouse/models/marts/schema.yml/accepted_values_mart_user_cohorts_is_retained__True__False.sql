
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        is_retained as value_field,
        count(*) as n_records

    from "lakehouse"."dbt_dev"."mart_user_cohorts"
    group by is_retained

)

select *
from all_values
where value_field not in (
    'True','False'
)



  
  
      
    ) dbt_internal_test